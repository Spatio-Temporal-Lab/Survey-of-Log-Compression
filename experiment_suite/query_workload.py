#!/usr/bin/env python3
"""Deterministic, one-instance-per-dataset query workload generation/evaluation."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, BinaryIO, Iterable


QUERY_IDS = tuple(f"Q{index}" for index in range(1, 9))
NATURAL_BUCKET_SECONDS = (1, 60, 300, 3600, 86400)
TOKEN_RE = re.compile(r"[A-Za-z][A-Za-z0-9_.:/@-]{2,}")
ANY_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:/@-]{2,}")
IP_RE = re.compile(r"^\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?$")
UUID_RE = re.compile(
    r"^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-"
    r"[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$"
)
STOPWORDS = {
    "the", "and", "for", "from", "with", "this", "that", "true", "false",
    "null", "none", "http", "https", "localhost",
}

TEXT_TIMESTAMP_PATTERNS: tuple[tuple[str, str | None], ...] = (
    (r"\[(?P<s>\w{3} \w{3} {1,2}\d{1,2} \d{2}:\d{2}:\d{2} \d{4})\]", "%a %b %d %H:%M:%S %Y"),
    (r"(?P<s>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+)", "%Y-%m-%d %H:%M:%S.%f"),
    (r"(?P<s>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", "%Y-%m-%d %H:%M:%S"),
    (r"(?P<s>\d{4}-\d{2}-\d{2}-\d{2}\.\d{2}\.\d{2}\.\d+)", "%Y-%m-%d-%H.%M.%S.%f"),
    (r"(?P<s>\d{4}-\d{2}-\d{2}-\d{2}\.\d{2}\.\d{2})", "%Y-%m-%d-%H.%M.%S"),
    (r"(?P<s>\d{8}-\d{2}:\d{2}:\d{1,2}:\d{1,6})", "%Y%m%d-%H:%M:%S:%f"),
    (r"(?P<s>\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3})", "%m-%d %H:%M:%S.%f"),
    (r"\[(?P<s>\d{2}\.\d{2} \d{2}:\d{2}:\d{2})\]", "%m.%d %H:%M:%S"),
    (r"(?P<s>\d{2}/\d{2}/\d{2} \d{2}:\d{2}:\d{2})", "%y/%m/%d %H:%M:%S"),
    (r"(?P<s>\d{6} \d{6})", "%y%m%d %H%M%S"),
    (r"(?P<s>\b\w{3} {1,2}\d{1,2} \d{2}:\d{2}:\d{2})", "%b %d %H:%M:%S"),
    (r"^\d{5,6}\s+(?:\S+\s+){3,4}(?P<s>\d{10})(?!\d)", None),
    (r"^\S+\s+(?P<s>\d{10})\s+\d{4}\.\d{2}\.\d{2}\b", None),
)
BGL_NATIVE_TIMESTAMP_RE = re.compile(
    r"^\S+\s+\d{10}\s+\d{4}\.\d{2}\.\d{2}\s+\S+\s+"
    r"(?P<s>\d{4}-\d{2}-\d{2}-\d{2}\.\d{2}\.\d{2}\.\d+)"
)

JSON_POINT_ID_FIELDS: dict[str, tuple[list[str], ...]] = {
    "spark-event-logs": (["App ID"], ["Properties", "spark.app.id"]),
    "elasticsearch": (),
    "cockroachdb": (["entry_counter"],),
}
JSON_NUMERIC_FIELDS: dict[str, list[str]] = {
    "spark-event-logs": ["Task Info", "Task ID"],
    "cockroachdb": ["entry_counter"],
}
JSON_GROUP_FIELDS: dict[str, list[str]] = {
    "spark-event-logs": ["Event"],
    "elasticsearch": ["log.level"],
    "cockroachdb": ["severity"],
}
JSON_TIME_FIELDS: dict[str, tuple[list[str], ...]] = {
    "spark-event-logs": (
        ["Timestamp"],
        ["Task Info", "Launch Time"],
        ["Task Info", "Finish Time"],
        ["Submission Time"],
        ["Completion Time"],
    ),
    "elasticsearch": (["@timestamp"],),
    "cockroachdb": (["timestamp"], ["event", "Timestamp"]),
}

TEXT_KEYED_IDENTIFIER_RE = re.compile(
    r"""(?ix)
    (?<![A-Za-z0-9])
    (?P<field>[A-Za-z][A-Za-z0-9_.-]*(?:_?id|uuid|guid))
    \s*(?:=|:)\s*["'\[]?
    (?P<value>[A-Za-z0-9][A-Za-z0-9_.:/@+\-]{4,})
    """
)
TEXT_KNOWN_IDENTIFIER_RE = re.compile(
    r"""(?ix)
    (?<![A-Za-z0-9])
    (?P<field>ecid|wwid|gid|aid|baiduid|zxid|cxid)
    \s*(?:=|:|\s)\s*["'\[]?
    (?P<value>[A-Za-z0-9][A-Za-z0-9_.:/@+\-]{4,})
    """
)
TEXT_THUMBPRINT_RE = re.compile(
    r"""(?ix)\bthumbprint\b[^"\r\n]{0,96}"(?P<value>[0-9a-f]{20,})"""
)
TEXT_STANDALONE_IDENTIFIER_RE = re.compile(
    r"""(?ix)
    (?<![A-Za-z0-9_.-])
    (?P<value>
        blk_-?\d+
        |
        (?:application|container|attempt|task|job|request|req|trace|session|
           event|txn|span)[_-][A-Za-z0-9][A-Za-z0-9_.-]{4,}
        |
        [0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-
        [89ab][0-9a-f]{3}-[0-9a-f]{12}
    )
    (?![A-Za-z0-9_.-])
    """
)


def normalize_template(line: str) -> str:
    line = re.sub(r"\b\d{1,3}(?:\.\d{1,3}){3}\b", "<*>", line)
    line = re.sub(r"\b0x[0-9A-Fa-f]+\b", "<*>", line)
    line = re.sub(r"\b[0-9A-Fa-f]{12,}\b", "<*>", line)
    line = re.sub(r"[-+]?\d+(?:\.\d+)?", "<*>", line)
    return re.sub(r"\s+", " ", line).strip()


def text_timestamp_match(line: str) -> tuple[float, tuple[int, int]] | None:
    # BGL carries both an epoch field and a calendar timestamp. CLP indexes the
    # latter, so use that same field for the raw correctness baseline.
    bgl_match = BGL_NATIVE_TIMESTAMP_RE.search(line)
    if bgl_match:
        raw = bgl_match.group("s")
        try:
            timestamp = (
                datetime.strptime(raw, "%Y-%m-%d-%H.%M.%S.%f")
                .replace(tzinfo=timezone.utc)
                .timestamp()
            )
            return timestamp, (bgl_match.start("s"), bgl_match.end("s"))
        except ValueError:
            pass

    candidates: list[tuple[int, int, str, str | None]] = []
    for pattern, fmt in TEXT_TIMESTAMP_PATTERNS:
        match = re.search(pattern, line)
        if match:
            candidates.append(
                (match.start("s"), match.end("s"), match.group("s"), fmt)
            )
    for start, end, raw, fmt in sorted(candidates, key=lambda item: item[0]):
        if fmt is None:
            epoch = int(raw)
            if 946684800 <= epoch <= 4102444800:
                return float(epoch), (start, end)
        else:
            try:
                timestamp = (
                    datetime.strptime(raw, fmt)
                    .replace(tzinfo=timezone.utc)
                    .timestamp()
                )
                return timestamp, (start, end)
            except ValueError:
                pass
    return None


def parse_text_timestamp(line: str) -> float | None:
    matched = text_timestamp_match(line)
    return matched[0] if matched is not None else None


def text_without_timestamp(line: str) -> str:
    """Remove the parsed timestamp value before choosing a content keyword."""
    matched = text_timestamp_match(line)
    if matched is None:
        return line
    _, (start, end) = matched
    return line[:start] + line[end:]


def get_path(obj: Any, path: list[str]) -> Any:
    current = obj
    for key in path:
        if not isinstance(current, dict) or key not in current:
            return None
        current = current[key]
    return current


def iter_scalar_strings(value: Any) -> Iterable[str]:
    if isinstance(value, dict):
        for child in value.values():
            yield from iter_scalar_strings(child)
    elif isinstance(value, list):
        for child in value:
            yield from iter_scalar_strings(child)
    elif isinstance(value, str):
        yield value


def scalar_key(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def parse_timestamp_value(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        numeric = float(value)
    elif isinstance(value, str):
        try:
            numeric = float(value)
        except ValueError:
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                return parsed.timestamp()
            except ValueError:
                return None
    else:
        return None
    magnitude = abs(numeric)
    if magnitude >= 1e17:
        numeric /= 1e9
    elif magnitude >= 1e14:
        numeric /= 1e6
    elif magnitude >= 1e11:
        numeric /= 1e3
    return numeric if math.isfinite(numeric) else None


def json_timestamp(obj: Any, dataset: str) -> tuple[float | None, list[str] | None]:
    for path in JSON_TIME_FIELDS.get(dataset, ()):
        parsed = parse_timestamp_value(get_path(obj, path))
        if parsed is not None:
            return parsed, path
    return None, None


def informative_token(token: str) -> bool:
    lowered = token.lower()
    return (
        len(token) >= 3
        and lowered not in STOPWORDS
        and not token.isdigit()
        and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", token)
    )


def variable_token(token: str) -> bool:
    if not informative_token(token):
        return False
    has_alpha = any(char.isalpha() for char in token)
    has_digit = any(char.isdigit() for char in token)
    return (
        (has_alpha and has_digit)
        or IP_RE.fullmatch(token) is not None
        or UUID_RE.fullmatch(token) is not None
        or (has_alpha and ("_" in token or "-" in token))
    )


def text_identifier_candidates(line: str) -> set[tuple[str, str]]:
    """Extract only values that have explicit identifier syntax."""
    candidates: set[tuple[str, str]] = set()
    exact_tokens = set(ANY_TOKEN_RE.findall(line))
    for match in TEXT_KEYED_IDENTIFIER_RE.finditer(line):
        field = match.group("field").lower()
        if field in {"pid", "tid"}:
            continue
        candidates.add(
            (match.group("value"), f"field:{field}")
        )
    for match in TEXT_KNOWN_IDENTIFIER_RE.finditer(line):
        candidates.add(
            (match.group("value"), f"field:{match.group('field').lower()}")
        )
    for match in TEXT_THUMBPRINT_RE.finditer(line):
        candidates.add((match.group("value"), "field:thumbprint"))
    for match in TEXT_STANDALONE_IDENTIFIER_RE.finditer(line):
        value = match.group("value")
        identifier_type = (
            "uuid" if UUID_RE.fullmatch(value) else f"prefix:{value.split('_', 1)[0].split('-', 1)[0].lower()}"
        )
        candidates.add((value, identifier_type))
    return {
        (value, identifier_type)
        for value, identifier_type in candidates
        if value in exact_tokens
        and len(value) >= 4
        and any(char.isdigit() for char in value)
        and IP_RE.fullmatch(value) is None
    }


def record_digest(line: str, dataset_format: str) -> str:
    """Stable complete-record digest across raw and reconstructed JSON output."""
    if dataset_format == "json":
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            value = line
        encoded = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8", errors="replace")
    else:
        encoded = line.encode("utf-8", errors="replace")
    digest = hashlib.sha256()
    digest.update(len(encoded).to_bytes(8, "little"))
    digest.update(encoded)
    return digest.hexdigest()


def records_digest(records: Iterable[str], dataset_format: str) -> str:
    digest = hashlib.sha256()
    for record in records:
        if dataset_format == "json":
            try:
                value = json.loads(record)
            except json.JSONDecodeError:
                value = record
            encoded = json.dumps(
                value,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8", errors="replace")
        else:
            encoded = record.rstrip("\r\n").encode("utf-8", errors="replace")
        digest.update(len(encoded).to_bytes(8, "little"))
        digest.update(encoded)
    return digest.hexdigest()


def select_counter(counter: Counter[str], minimum_count: int = 1) -> tuple[str, int] | None:
    candidates = [(value, count) for value, count in counter.items() if count >= minimum_count]
    if not candidates:
        return None
    return min(candidates, key=lambda item: (-item[1], item[0]))


def select_variable_counter(
    counter: Counter[str], minimum_count: int = 2
) -> tuple[str, int] | None:
    strong = Counter(
        {
            token: count
            for token, count in counter.items()
            if any(char.isdigit() for char in token)
            or IP_RE.fullmatch(token)
            or UUID_RE.fullmatch(token)
        }
    )
    return select_counter(strong, minimum_count) or select_counter(
        counter, minimum_count
    )


def select_boundary_safe_variable(
    input_path: Path,
    counter: Counter[str],
    token_universe: set[str],
    minimum_count: int = 2,
    maximum_candidates: int = 512,
    batch_size: int = 64,
) -> tuple[str, int] | None:
    """Choose a repeated token that is never only a substring of another token."""
    strong = [
        (token, count)
        for token, count in counter.items()
        if count >= minimum_count
        and (
            any(char.isdigit() for char in token)
            or IP_RE.fullmatch(token)
            or UUID_RE.fullmatch(token)
        )
    ]
    weak = [
        (token, count)
        for token, count in counter.items()
        if count >= minimum_count
    ]
    ordered = sorted(strong, key=lambda item: (-item[1], item[0]))
    seen = {token for token, _ in ordered}
    ordered.extend(
        item
        for item in sorted(weak, key=lambda item: (-item[1], item[0]))
        if item[0] not in seen
    )
    candidates: list[str] = []
    for token, _ in ordered[:maximum_candidates]:
        if any(token != other and token in other for other in token_universe):
            continue
        candidates.append(token)
    if not candidates:
        return None

    for offset in range(0, len(candidates), batch_size):
        batch = candidates[offset : offset + batch_size]
        substring_rows: Counter[str] = Counter()
        exact_rows: Counter[str] = Counter()
        with input_path.open("rb") as stream:
            for _, _, line in iter_binary_lines(stream):
                exact_tokens = set(ANY_TOKEN_RE.findall(line))
                for token in batch:
                    if token in line:
                        substring_rows[token] += 1
                    if token in exact_tokens:
                        exact_rows[token] += 1
        for token in batch:
            if (
                exact_rows[token] >= minimum_count
                and substring_rows[token] == exact_rows[token]
            ):
                return token, exact_rows[token]
    return None


def quantile_bounds(values: list[float]) -> tuple[float, float] | None:
    finite = sorted(value for value in values if math.isfinite(value))
    if len(finite) < 2:
        return None
    lo = finite[math.floor(0.25 * (len(finite) - 1))]
    hi = finite[math.ceil(0.75 * (len(finite) - 1))]
    if hi <= lo:
        hi = next((value for value in finite if value > lo), lo)
    return (lo, hi) if hi > lo else None


def choose_time_window(timestamps: list[float]) -> tuple[float, float] | None:
    if not timestamps:
        return None
    ordered = sorted(timestamps)
    minimum, maximum = ordered[0], ordered[-1]
    center = ordered[len(ordered) // 2]
    width = max((maximum - minimum) * 0.10, 0.001)
    start, end = center - width / 2, center + width / 2
    if not any(start <= value < end for value in ordered):
        start, end = center, center + 0.001
    return start, end


def choose_bucket_width(timestamps: list[float]) -> tuple[int, float] | None:
    if not timestamps:
        return None
    minimum = min(timestamps)
    scored: list[tuple[int, int, int, float]] = []
    for width in NATURAL_BUCKET_SECONDS:
        origin = math.floor(minimum / width) * width
        buckets = {math.floor((value - origin) / width) for value in timestamps}
        count = len(buckets)
        in_target = 0 if 50 <= count <= 200 else 1
        scored.append((in_target, abs(count - 125), width, origin))
    _, _, width, origin = min(scored)
    return width, origin


def iso_utc(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat().replace("+00:00", "Z")


def canonical_result(payload: dict[str, Any]) -> tuple[int, str]:
    encoded = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    count = int(payload.get("count", len(payload.get("groups", []))))
    return count, hashlib.sha256(encoded).hexdigest()


def iter_binary_lines(stream: BinaryIO) -> Iterable[tuple[int, bytes, str]]:
    for row_id, raw in enumerate(stream):
        yield row_id, raw, raw.rstrip(b"\r\n").decode("utf-8", errors="replace")


def file_contains(path: Path, needle: bytes) -> bool:
    overlap = max(0, len(needle) - 1)
    tail = b""
    with path.open("rb") as stream:
        while block := stream.read(8 * 1024 * 1024):
            combined = tail + block
            if needle in combined:
                return True
            tail = combined[-overlap:] if overlap else b""
    return False


def _record_values(
    line: str, dataset_format: str, dataset: str
) -> tuple[Any, float | None, list[str] | None]:
    if dataset_format != "json":
        return None, parse_text_timestamp(line), None
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        return None, None, None
    timestamp, path = json_timestamp(obj, dataset)
    return obj, timestamp, path


def generate_dataset_instances(
    input_path: Path, dataset: str, dataset_format: str
) -> dict[str, Any]:
    digest = hashlib.sha256()
    keyword_counts: Counter[str] = Counter()
    text_identifier_counts: Counter[str] = Counter()
    text_token_record_counts: Counter[str] = Counter()
    text_identifier_rows: dict[str, int] = {}
    text_identifier_types: dict[str, str] = {}
    text_identifier_records: dict[str, str] = {}
    json_point_counts: Counter[tuple[str, str]] = Counter()
    json_point_values: dict[tuple[str, str], Any] = {}
    json_point_rows: dict[tuple[str, str], int] = {}
    json_point_records: dict[tuple[str, str], str] = {}
    text_timestamps: list[float] = []
    timestamps_by_path: dict[str, list[float]] = {}
    numeric_values: list[float] = []
    record_count = 0

    point_paths = JSON_POINT_ID_FIELDS.get(dataset, ())
    numeric_path = JSON_NUMERIC_FIELDS.get(dataset)
    with input_path.open("rb") as stream:
        for row_id, raw, line in iter_binary_lines(stream):
            digest.update(raw)
            record_count += 1
            if dataset_format != "json":
                content = text_without_timestamp(line)
                text_token_record_counts.update(set(ANY_TOKEN_RE.findall(content)))
                for token in TOKEN_RE.findall(content):
                    if informative_token(token):
                        keyword_counts[token] += 1
                for identifier, identifier_type in text_identifier_candidates(content):
                    text_identifier_counts[identifier] += 1
                    text_identifier_rows.setdefault(identifier, row_id)
                    text_identifier_types.setdefault(identifier, identifier_type)
                    text_identifier_records.setdefault(identifier, line)
            obj, timestamp, timestamp_path = _record_values(line, dataset_format, dataset)
            if dataset_format == "json" and obj is not None:
                for scalar in iter_scalar_strings(obj):
                    for token in TOKEN_RE.findall(scalar):
                        if informative_token(token):
                            keyword_counts[token] += 1
                for candidate_path in JSON_TIME_FIELDS.get(dataset, ()):
                    candidate = parse_timestamp_value(get_path(obj, candidate_path))
                    if candidate is not None:
                        timestamps_by_path.setdefault(
                            scalar_key(candidate_path), []
                        ).append(candidate)
            elif timestamp is not None:
                text_timestamps.append(timestamp)
            if dataset_format == "json" and obj is not None:
                for path_priority, point_path in enumerate(point_paths):
                    value = get_path(obj, point_path)
                    if isinstance(value, (str, int, float)) and not isinstance(value, bool):
                        key = (f"{path_priority}:{scalar_key(point_path)}", scalar_key(value))
                        json_point_counts[key] += 1
                        json_point_values[key] = value
                        json_point_rows.setdefault(key, row_id)
                        json_point_records.setdefault(key, line)
            if dataset_format == "json" and obj is not None and numeric_path:
                value = get_path(obj, numeric_path)
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    numeric_values.append(float(value))

    input_sha256 = digest.hexdigest()
    queries: dict[str, dict[str, Any]] = {}

    selected_keyword = select_counter(keyword_counts)
    if selected_keyword:
        keyword, _ = selected_keyword
        queries["Q1"] = {
            "kind": "keyword_contains", "supported": True, "keyword": keyword,
            "case_sensitive": True,
        }
    else:
        queries["Q1"] = {"kind": "keyword_contains", "supported": False, "reason": "no informative keyword"}

    if dataset_format == "json":
        unique_points = [
            key for key, count in json_point_counts.items() if count == 1
        ]
        if unique_points:
            selected_key = min(
                unique_points,
                key=lambda key: (
                    int(key[0].split(":", 1)[0]),
                    abs(json_point_rows[key] - record_count / 2),
                    key,
                ),
            )
            path_key = selected_key[0].split(":", 1)[1]
            point_path = json.loads(path_key)
            queries["Q2"] = {
                "kind": "point_lookup",
                "supported": True,
                "field_path": point_path,
                "value": json_point_values[selected_key],
                "identifier_type": ".".join(point_path),
                "expected_row_id": json_point_rows[selected_key],
                "expected_record_digest": record_digest(
                    json_point_records[selected_key], dataset_format
                ),
                "return_limit": 1,
            }
        else:
            queries["Q2"] = {
                "kind": "point_lookup",
                "supported": False,
                "reason": "no configured unique identifier value occurs in exactly one record",
            }
    elif dataset == "Windows":
        queries["Q2"] = {
            "kind": "point_lookup",
            "supported": False,
            "reason": (
                "Windows contains multiline events whose record boundaries differ "
                "between CLP event parsing and line-oriented query backends"
            ),
        }
    else:
        unique_identifiers = [
            token
            for token, count in text_identifier_counts.items()
            if count == 1 and text_token_record_counts[token] == 1
        ]
        if unique_identifiers:
            ordered_identifiers = sorted(
                unique_identifiers,
                key=lambda value: (
                    0 if text_identifier_types[value].startswith("field:") else 1,
                    -len(value),
                    abs(text_identifier_rows[value] - record_count / 2),
                    text_identifier_types[value],
                    value,
                ),
            )
            token = ordered_identifiers[0]
            queries["Q2"] = {
                "kind": "point_lookup",
                "supported": True,
                "token": token,
                "token_regex": ANY_TOKEN_RE.pattern,
                "identifier_type": text_identifier_types[token],
                "expected_row_id": text_identifier_rows[token],
                "expected_record_digest": record_digest(
                    text_identifier_records[token], dataset_format
                ),
                "return_limit": 1,
            }
        else:
            queries["Q2"] = {
                "kind": "point_lookup",
                "supported": False,
                "reason": "no explicit identifier value occurs in exactly one record",
            }

    suffix = 0
    while True:
        needle = f"__NOT_EXIST_{input_sha256[:16]}_{suffix}__"
        if not file_contains(input_path, needle.encode("utf-8")):
            break
        suffix += 1
    queries["Q3"] = {
        "kind": "no_match", "supported": True, "needle": needle, "case_sensitive": True,
    }

    timestamp_path = None
    timestamps = text_timestamps
    if timestamps_by_path:
        selected_time_path = min(
            timestamps_by_path,
            key=lambda key: (-len(timestamps_by_path[key]), key),
        )
        timestamp_path = json.loads(selected_time_path)
        timestamps = timestamps_by_path[selected_time_path]
    window = choose_time_window(timestamps)
    if window:
        start, end = window
        queries["Q4"] = {
            "kind": "time_range", "supported": True, "start_epoch_s": start,
            "end_epoch_s": end, "start_utc": iso_utc(start), "end_utc": iso_utc(end),
            "timestamp_path": timestamp_path,
        }
    else:
        queries["Q4"] = {"kind": "time_range", "supported": False, "reason": "no parseable timestamp"}

    bounds = quantile_bounds(numeric_values)
    if dataset_format != "json":
        queries["Q5"] = {"kind": "numeric_range", "supported": False, "reason": "numeric field query is JSON-only"}
    elif dataset == "elasticsearch":
        queries["Q5"] = {"kind": "numeric_range", "supported": False, "reason": "elasticsearch input has no typed numeric JSON field"}
    elif numeric_path and bounds:
        lo, hi = bounds
        queries["Q5"] = {
            "kind": "numeric_range", "supported": True, "field_path": numeric_path,
            "lo": lo, "hi": hi, "interval": "[lo,hi)",
        }
    else:
        queries["Q5"] = {"kind": "numeric_range", "supported": False, "reason": "configured numeric field lacks two distinct values"}

    if queries["Q1"]["supported"]:
        queries["Q6"] = {
            "kind": "condition_count", "supported": True, "source_query_id": "Q1",
            "keyword": queries["Q1"]["keyword"], "case_sensitive": True,
        }
    else:
        queries["Q6"] = {"kind": "condition_count", "supported": False, "reason": "Q1 is unsupported"}

    bucket = choose_bucket_width(timestamps)
    if bucket:
        width, origin = bucket
        queries["Q7"] = {
            "kind": "time_bucket", "supported": True, "bucket_seconds": width,
            "origin_epoch_s": origin, "origin_utc": iso_utc(origin),
            "timestamp_path": timestamp_path, "empty_buckets": "omit",
        }
    else:
        queries["Q7"] = {"kind": "time_bucket", "supported": False, "reason": "no parseable timestamp"}

    if dataset_format == "json":
        group_path = JSON_GROUP_FIELDS.get(dataset)
        if group_path:
            queries["Q8"] = {
                "kind": "group_by", "supported": True, "field_path": group_path,
                "null_bucket": "__NULL__", "sort": "canonical-json-key",
            }
        else:
            queries["Q8"] = {"kind": "group_by", "supported": False, "reason": "no configured categorical field"}
    else:
        queries["Q8"] = {
            "kind": "group_by", "supported": True, "field": "normalized_template",
            "normalizer": "query_workload.normalize_template.v1", "sort": "utf-8-lexical",
        }

    base = {
        "version": 2,
        "dataset": dataset,
        "dataset_format": dataset_format,
        "input_path": str(input_path.resolve()),
        "input_sha256": input_sha256,
        "record_count": record_count,
        "queries": queries,
    }
    results = evaluate_all(input_path, base)
    for query_id, query in queries.items():
        query["query_instance_id"] = (
            f"{dataset}_{query_id}_POINT_V2"
            if query_id == "Q2"
            else f"{dataset}_{query_id}_FIXED"
        )
        if query.get("supported"):
            result = results[query_id]
            if query_id == "Q2" and result["count"] != 1:
                raise RuntimeError(
                    f"{dataset}/Q2 point lookup must match exactly one record, "
                    f"observed {result['count']}"
                )
            query["baseline_count"] = result["count"]
            query["baseline_digest"] = result["result_digest"]
            query["actual_selectivity"] = (
                result["count"] / record_count if query_id in {"Q1", "Q2", "Q3", "Q4", "Q5"} and record_count else None
            )
    return base


def _query_match(
    query_id: str,
    query: dict[str, Any],
    line: str,
    obj: Any,
    timestamp: float | None,
) -> bool:
    if query_id in {"Q1", "Q6"}:
        keyword = str(query["keyword"])
        if obj is not None:
            return any(keyword in value for value in iter_scalar_strings(obj))
        return keyword in line
    if query_id == "Q2":
        if "field_path" in query:
            return obj is not None and get_path(obj, query["field_path"]) == query["value"]
        return str(query["token"]) in ANY_TOKEN_RE.findall(line)
    if query_id == "Q3":
        return str(query["needle"]) in line
    if query_id == "Q4":
        if obj is not None and query.get("timestamp_path"):
            timestamp = parse_timestamp_value(get_path(obj, query["timestamp_path"]))
        return timestamp is not None and float(query["start_epoch_s"]) <= timestamp < float(query["end_epoch_s"])
    if query_id == "Q5":
        if obj is None:
            return False
        value = get_path(obj, query["field_path"])
        return (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and float(query["lo"]) <= float(value) < float(query["hi"])
        )
    return False


def _finish_result(
    query_id: str,
    row_ids: list[int],
    groups: Counter[str] | None = None,
) -> dict[str, Any]:
    if groups is not None:
        entries = [{"key": key, "count": groups[key]} for key in sorted(groups)]
        payload = {"groups": entries, "count": sum(groups.values())}
    elif query_id == "Q6":
        payload = {"count": len(row_ids)}
    else:
        payload = {"count": len(row_ids), "row_ids": row_ids}
    count, result_digest = canonical_result(payload)
    return {"query_id": query_id, "count": count, "result_digest": result_digest, "result": payload}


def evaluate_all(input_path: Path, dataset_spec: dict[str, Any]) -> dict[str, dict[str, Any]]:
    queries = dataset_spec["queries"]
    supported = {query_id: query for query_id, query in queries.items() if query.get("supported")}
    row_ids = {query_id: [] for query_id in supported if query_id not in {"Q7", "Q8"}}
    groups = {query_id: Counter() for query_id in supported if query_id in {"Q7", "Q8"}}
    dataset = dataset_spec["dataset"]
    dataset_format = dataset_spec["dataset_format"]
    with input_path.open("rb") as stream:
        for row_id, _, line in iter_binary_lines(stream):
            obj, timestamp, _ = _record_values(line, dataset_format, dataset)
            for query_id, query in supported.items():
                if query_id == "Q7":
                    if obj is not None and query.get("timestamp_path"):
                        timestamp = parse_timestamp_value(
                            get_path(obj, query["timestamp_path"])
                        )
                    if timestamp is not None:
                        width = int(query["bucket_seconds"])
                        origin = float(query["origin_epoch_s"])
                        bucket = math.floor((timestamp - origin) / width)
                        key = iso_utc(origin + bucket * width)
                        groups[query_id][key] += 1
                elif query_id == "Q8":
                    if dataset_format == "json":
                        value = get_path(obj, query["field_path"]) if obj is not None else None
                        key = scalar_key(value if value is not None else query["null_bucket"])
                    else:
                        key = normalize_template(line)
                    groups[query_id][key] += 1
                elif _query_match(query_id, query, line, obj, timestamp):
                    row_ids[query_id].append(row_id)
    results: dict[str, dict[str, Any]] = {}
    for query_id in supported:
        results[query_id] = _finish_result(
            query_id, row_ids.get(query_id, []), groups.get(query_id)
        )
    return results


def evaluate_rows(
    rows: Iterable[tuple[int, str]], instance: dict[str, Any]
) -> dict[str, Any]:
    query_id = instance["query_id"]
    query = instance["query"]
    dataset = instance["dataset"]
    dataset_format = instance["dataset_format"]
    if not query.get("supported"):
        raise ValueError(query.get("reason", f"{query_id} is unsupported"))
    row_ids: list[int] = []
    groups: Counter[str] | None = Counter() if query_id in {"Q7", "Q8"} else None
    for row_id, line in rows:
        obj, timestamp, _ = _record_values(line, dataset_format, dataset)
        if query_id == "Q7":
            if obj is not None and query.get("timestamp_path"):
                timestamp = parse_timestamp_value(get_path(obj, query["timestamp_path"]))
            if timestamp is not None:
                width = int(query["bucket_seconds"])
                origin = float(query["origin_epoch_s"])
                bucket = math.floor((timestamp - origin) / width)
                groups[iso_utc(origin + bucket * width)] += 1
        elif query_id == "Q8":
            if dataset_format == "json":
                value = get_path(obj, query["field_path"]) if obj is not None else None
                key = scalar_key(value if value is not None else query["null_bucket"])
            else:
                key = normalize_template(line)
            groups[key] += 1
        elif _query_match(query_id, query, line, obj, timestamp):
            row_ids.append(row_id)
    return _finish_result(query_id, row_ids, groups)


def evaluate_stream(
    stream: BinaryIO, instance: dict[str, Any]
) -> dict[str, Any]:
    rows = (
        (row_id, line)
        for row_id, _, line in iter_binary_lines(stream)
    )
    return evaluate_rows(rows, instance)


def instance_payload(dataset_spec: dict[str, Any], query_id: str) -> dict[str, Any]:
    return {
        "version": dataset_spec["version"],
        "dataset": dataset_spec["dataset"],
        "dataset_format": dataset_spec["dataset_format"],
        "input_sha256": dataset_spec["input_sha256"],
        "record_count": dataset_spec["record_count"],
        "query_id": query_id,
        "query": dataset_spec["queries"][query_id],
    }
