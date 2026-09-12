#!/usr/bin/env python3
"""Reconstruct log records from the object archive produced by Logzip.

The public Logzip repository implements the forward transformation only.  This
module implements the inverse transformation described in the Logzip paper:
merge split header fields, decode EventIds and parameter ids, substitute the
parameters into their templates, and emit records in EventId order.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import tarfile
from collections import Counter, defaultdict
from pathlib import Path


PLACEHOLDER_RE = re.compile(r"<([^<>]+)>")
DRAIN_PARAMETER_PLACEHOLDER_RE = re.compile(r"<.{1,5}>")


class LogzipFormatError(RuntimeError):
    """Raised when a Logzip archive cannot be inverted unambiguously."""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--logformat", default="<Content>")
    return parser.parse_args()


def load_members(archive: Path) -> dict[str, bytes]:
    if not archive.is_file():
        raise FileNotFoundError(archive)
    members: dict[str, bytes] = {}
    with tarfile.open(archive, mode="r:*") as stream:
        for member in stream.getmembers():
            if not member.isfile():
                continue
            name = Path(member.name).name
            if name in members:
                raise LogzipFormatError(f"duplicate archive member basename: {name}")
            source = stream.extractfile(member)
            if source is None:
                raise LogzipFormatError(f"cannot read archive member: {member.name}")
            members[name] = source.read()
    if not members:
        raise LogzipFormatError(f"archive contains no regular files: {archive}")
    return members


def decode_text(members: dict[str, bytes], name: str) -> str:
    try:
        payload = members[name]
    except KeyError as exc:
        raise LogzipFormatError(f"missing archive member: {name}") from exc
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise LogzipFormatError(f"archive member is not UTF-8: {name}") from exc


def read_rows(members: dict[str, bytes], name: str, expected: int | None = None) -> list[str]:
    # Logzip's *.csv objects are newline-joined scalar columns without CSV
    # quoting.  split("\n") preserves a final empty scalar, which is important
    # because padding and empty parameters are represented by empty strings.
    # The public compressor opens these objects in text mode, so archives made
    # on Windows contain CRLF while Linux archives contain LF.
    rows = decode_text(members, name).replace("\r\n", "\n").split("\n")
    if expected is not None and len(rows) != expected:
        raise LogzipFormatError(
            f"{name} has {len(rows)} rows; expected {expected}"
        )
    return rows


def read_json_object(members: dict[str, bytes], name: str) -> dict[str, str]:
    try:
        value = json.loads(decode_text(members, name))
    except json.JSONDecodeError as exc:
        raise LogzipFormatError(f"invalid JSON object: {name}") from exc
    if not isinstance(value, dict) or not all(
        isinstance(key, str) and isinstance(item, str) for key, item in value.items()
    ):
        raise LogzipFormatError(f"{name} is not a string-to-string JSON object")
    return value


def reconstruction_endings(
    members: dict[str, bytes], record_count: int
) -> tuple[list[bytes], str | None]:
    """Return exact per-record line endings when the adapter stored them."""
    name = "logzip_reconstruction.json"
    if name not in members:
        # Backward-compatible default for archives made by the public code.
        return [b"\n"] * record_count, None
    try:
        metadata = json.loads(decode_text(members, name))
    except json.JSONDecodeError as exc:
        raise LogzipFormatError(f"invalid JSON object: {name}") from exc
    if not isinstance(metadata, dict):
        raise LogzipFormatError(f"{name} is not a JSON object")
    if metadata.get("record_count") != record_count:
        raise LogzipFormatError(
            f"{name} describes {metadata.get('record_count')} records; reconstructed {record_count}"
        )
    codes = {"LF": b"\n", "CRLF": b"\r\n", "CR": b"\r", "NONE": b""}
    endings: list[bytes] = []
    runs = metadata.get("line_endings_rle")
    if not isinstance(runs, list):
        raise LogzipFormatError(f"{name} has no line_endings_rle list")
    for run in runs:
        if (
            not isinstance(run, list)
            or len(run) != 2
            or run[0] not in codes
            or not isinstance(run[1], int)
            or run[1] <= 0
        ):
            raise LogzipFormatError(f"invalid line-ending run in {name}: {run!r}")
        endings.extend([codes[run[0]]] * run[1])
    if len(endings) != record_count:
        raise LogzipFormatError(
            f"{name} expands to {len(endings)} line endings; expected {record_count}"
        )
    expected_sha256 = metadata.get("input_sha256")
    if not isinstance(expected_sha256, str) or not re.fullmatch(
        r"[0-9a-f]{64}", expected_sha256
    ):
        raise LogzipFormatError(f"{name} has an invalid input_sha256")
    return endings, expected_sha256


def numbered_columns(members: dict[str, bytes], prefix: str) -> list[tuple[int, str]]:
    pattern = re.compile(rf"^{re.escape(prefix)}_(\d+)\.csv$")
    columns = sorted(
        (int(match.group(1)), name)
        for name in members
        if (match := pattern.match(name)) is not None
    )
    if columns and [index for index, _ in columns] != list(range(len(columns))):
        raise LogzipFormatError(f"non-contiguous sub-field columns for {prefix}")
    return columns


def parameter_indices(members: dict[str, bytes], event_id: str) -> list[int]:
    """Return the parameter indices that Logzip actually stored for an event."""
    pattern = re.compile(rf"^{re.escape(event_id)}_(\d+)_(\d+)\.csv$")
    indices = sorted(
        {
            int(match.group(1))
            for name in members
            if (match := pattern.match(name)) is not None
        }
    )
    if indices and indices != list(range(indices[-1] + 1)):
        raise LogzipFormatError(
            f"non-contiguous parameter columns for EventId {event_id}: {indices}"
        )
    return indices


def index_parameter_columns(
    members: dict[str, bytes],
) -> dict[str, dict[int, list[tuple[int, str]]]]:
    """Index all EventId parameter members in one archive-name scan.

    HealthApp can contain tens of thousands of distinct EventIds and hundreds
    of thousands of archive members.  Rescanning every member once per
    EventId makes decompression quadratic in practice, so build the complete
    lookup once and reuse it below.
    """
    pattern = re.compile(r"^(.+)_(\d+)_(\d+)\.csv$")
    indexed: defaultdict[str, defaultdict[int, list[tuple[int, str]]]] = (
        defaultdict(lambda: defaultdict(list))
    )
    for name in members:
        match = pattern.match(name)
        if match is None:
            continue
        event_id, parameter_index, column_index = match.groups()
        indexed[event_id][int(parameter_index)].append((int(column_index), name))

    result: dict[str, dict[int, list[tuple[int, str]]]] = {}
    for event_id, parameters in indexed.items():
        parameter_indices = sorted(parameters)
        if parameter_indices != list(range(parameter_indices[-1] + 1)):
            raise LogzipFormatError(
                f"non-contiguous parameter columns for EventId {event_id}: "
                f"{parameter_indices}"
            )
        result[event_id] = {}
        for parameter_index, columns in parameters.items():
            ordered_columns = sorted(columns)
            column_indices = [column_index for column_index, _ in ordered_columns]
            if column_indices != list(range(len(column_indices))):
                raise LogzipFormatError(
                    f"non-contiguous sub-field columns for "
                    f"{event_id}_{parameter_index}"
                )
            result[event_id][parameter_index] = ordered_columns
    return result


def parameterized_template(template: str, archived_parameter_count: int) -> str:
    """Choose the template shape used to create the archived ParameterList.

    Older LogPAI Drain releases normalize placeholders with ``<.{1,5}>``.
    That expression can consume two adjacent ``<*>`` tokens separated by a
    space.  The resulting ParameterList has fewer entries, but each entry still
    contains all consumed text.  Repeating the same normalization recovers the
    lossless template shape for archives already produced with that bug.
    """
    if template.count("<*>") == archived_parameter_count:
        return template
    drain_template = DRAIN_PARAMETER_PLACEHOLDER_RE.sub("<*>", template)
    if drain_template.count("<*>") == archived_parameter_count:
        return drain_template
    raise LogzipFormatError(
        f"template has {template.count('<*>')} placeholders but archive stores "
        f"{archived_parameter_count} parameters: {template!r}"
    )


def merge_columns(
    members: dict[str, bytes], columns: list[tuple[int, str]], row_count: int
) -> list[str]:
    if not columns:
        raise LogzipFormatError("cannot merge an empty column set")
    values = [read_rows(members, name, row_count) for _, name in columns]
    return ["".join(column[row] for column in values) for row in range(row_count)]


def substitute_template(template: str, parameters: list[str]) -> str:
    expected = template.count("<*>")
    if expected != len(parameters):
        raise LogzipFormatError(
            f"template expects {expected} parameters but archive provides {len(parameters)}: {template!r}"
        )
    result = template
    for parameter in parameters:
        result = result.replace("<*>", parameter, 1)
    return result


def reconstruct_level_one(
    members: dict[str, bytes], logformat: str, headers: list[str]
) -> list[str]:
    if not headers:
        raise LogzipFormatError("logformat contains no fields")
    field_columns = {header: numbered_columns(members, header) for header in headers}
    missing = [header for header, columns in field_columns.items() if not columns]
    if missing:
        raise LogzipFormatError("missing level-1 fields: " + ", ".join(missing))
    first_name = field_columns[headers[0]][0][1]
    row_count = len(read_rows(members, first_name))
    fields = {
        header: merge_columns(members, columns, row_count)
        for header, columns in field_columns.items()
    }
    return render_records(logformat, headers, fields, row_count)


def reconstruct_parameters(
    members: dict[str, bytes], event_ids: list[str], templates: dict[str, str]
) -> tuple[dict[str, list[list[str]]], dict[str, str]]:
    occurrence_counts = Counter(event_ids)
    parameter_columns = index_parameter_columns(members)
    parameter_mapping = (
        read_json_object(members, "parameter_mapping.json")
        if "parameter_mapping.json" in members
        else None
    )
    all_parameters: dict[str, list[list[str]]] = {}
    reconstruction_templates: dict[str, str] = {}
    for event_id, occurrence_count in occurrence_counts.items():
        try:
            template = templates[event_id]
        except KeyError as exc:
            raise LogzipFormatError(f"missing template for EventId {event_id}") from exc
        archived_parameters = parameter_columns.get(event_id, {})
        archived_indices = sorted(archived_parameters)
        parameter_count = len(archived_indices)
        reconstruction_templates[event_id] = parameterized_template(
            template, parameter_count
        )
        per_parameter: list[list[str]] = []
        for parameter_index in archived_indices:
            columns = archived_parameters[parameter_index]
            if not columns:
                raise LogzipFormatError(
                    f"missing parameter {parameter_index} columns for EventId {event_id}"
                )
            encoded = [
                read_rows(members, name, occurrence_count) for _, name in columns
            ]
            decoded_columns: list[list[str]] = []
            for column_index, name in columns:
                column = encoded[column_index]
                if parameter_mapping is None:
                    decoded_columns.append(column)
                    continue
                decoded: list[str] = []
                for code in column:
                    try:
                        decoded.append(parameter_mapping[code])
                    except KeyError as exc:
                        raise LogzipFormatError(
                            f"{name} references unknown parameter id {code!r}; "
                            "the archive may have been created by the public level-3 mapping bug"
                        ) from exc
                decoded_columns.append(decoded)
            per_parameter.append(
                [
                    "".join(column[row] for column in decoded_columns)
                    for row in range(occurrence_count)
                ]
            )
        all_parameters[event_id] = [
            [per_parameter[index][row] for index in range(parameter_count)]
            for row in range(occurrence_count)
        ]
    return all_parameters, reconstruction_templates


def render_records(
    logformat: str,
    headers: list[str],
    fields: dict[str, list[str]],
    row_count: int,
) -> list[str]:
    records: list[str] = []
    for row in range(row_count):
        def replace(match: re.Match[str]) -> str:
            header = match.group(1)
            try:
                return fields[header][row]
            except KeyError as exc:
                raise LogzipFormatError(f"missing reconstructed field: {header}") from exc

        records.append(PLACEHOLDER_RE.sub(replace, logformat))
    return records


def reconstruct_structured(
    members: dict[str, bytes], logformat: str, headers: list[str]
) -> list[str]:
    event_ids = read_rows(members, "EventId_0.csv")
    row_count = len(event_ids)
    templates = read_json_object(members, "template_mapping.json")
    parameters, reconstruction_templates = reconstruct_parameters(
        members, event_ids, templates
    )

    event_offsets: defaultdict[str, int] = defaultdict(int)
    contents: list[str] = []
    for event_id in event_ids:
        try:
            template = templates[event_id]
        except KeyError as exc:
            raise LogzipFormatError(f"missing template for EventId {event_id}") from exc
        offset = event_offsets[event_id]
        event_offsets[event_id] += 1
        event_parameters = parameters[event_id]
        if offset >= len(event_parameters):
            raise LogzipFormatError(f"too many occurrences of EventId {event_id}")
        contents.append(
            substitute_template(
                reconstruction_templates[event_id], event_parameters[offset]
            )
        )

    fields: dict[str, list[str]] = {"Content": contents}
    for header in headers:
        if header == "Content":
            continue
        columns = numbered_columns(members, header)
        if not columns:
            raise LogzipFormatError(f"missing normal field columns for {header}")
        fields[header] = merge_columns(members, columns, row_count)
    return render_records(logformat, headers, fields, row_count)


def reconstruct(archive: Path, output: Path, logformat: str) -> int:
    members = load_members(archive)
    headers = PLACEHOLDER_RE.findall(logformat)
    if "EventId_0.csv" in members:
        records = reconstruct_structured(members, logformat, headers)
    else:
        records = reconstruct_level_one(members, logformat, headers)
    endings, expected_sha256 = reconstruction_endings(members, len(records))
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("wb") as stream:
        for record, ending in zip(records, endings, strict=True):
            stream.write(record.encode("utf-8"))
            stream.write(ending)
    if expected_sha256 is not None:
        actual_sha256 = hashlib.sha256(output.read_bytes()).hexdigest()
        if actual_sha256 != expected_sha256:
            raise LogzipFormatError(
                "reconstructed output SHA-256 does not match the input recorded during compression: "
                f"expected {expected_sha256}, got {actual_sha256}"
            )
    return len(records)


def main() -> None:
    args = parse_args()
    count = reconstruct(args.archive.resolve(), args.output.resolve(), args.logformat)
    print(f"Reconstructed {count} log records into {args.output}")


if __name__ == "__main__":
    main()
