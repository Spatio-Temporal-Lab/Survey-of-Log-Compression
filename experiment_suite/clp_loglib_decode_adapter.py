#!/usr/bin/env python3
"""Sequentially decode a CLP logging-library IR archive into its source records."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

from clp_ffi_py.ir import ClpIrFileReader


class ClpLoglibDecodeError(RuntimeError):
    pass


def load_metadata(path: Path) -> tuple[int, list[bytes], str]:
    try:
        metadata = json.loads(path.read_text("utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ClpLoglibDecodeError(f"Cannot read reconstruction metadata: {path}") from exc
    if not isinstance(metadata, dict) or metadata.get("version") != 1:
        raise ClpLoglibDecodeError("Unsupported reconstruction metadata")
    record_count = metadata.get("record_count")
    if not isinstance(record_count, int) or record_count < 0:
        raise ClpLoglibDecodeError("Invalid record_count")
    expected_sha256 = metadata.get("input_sha256")
    if not isinstance(expected_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
        raise ClpLoglibDecodeError("Invalid input_sha256")
    codes = {"LF": b"\n", "CRLF": b"\r\n", "CR": b"\r", "NONE": b""}
    endings: list[bytes] = []
    runs = metadata.get("line_endings_rle")
    if not isinstance(runs, list):
        raise ClpLoglibDecodeError("Invalid line_endings_rle")
    for run in runs:
        if (
            not isinstance(run, list)
            or len(run) != 2
            or run[0] not in codes
            or not isinstance(run[1], int)
            or run[1] <= 0
        ):
            raise ClpLoglibDecodeError(f"Invalid line-ending run: {run!r}")
        endings.extend([codes[run[0]]] * run[1])
    if len(endings) != record_count:
        raise ClpLoglibDecodeError(
            f"Metadata expands to {len(endings)} endings; expected {record_count}"
        )
    return record_count, endings, expected_sha256


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--metadata", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    record_count, endings, expected_sha256 = load_metadata(args.metadata)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    output_hash = hashlib.sha256()
    decoded_count = 0
    with args.output.open("wb") as output, ClpIrFileReader(args.archive) as reader:
        for event in reader:
            if decoded_count >= record_count:
                raise ClpLoglibDecodeError(
                    f"Archive contains more than {record_count} events"
                )
            message = str(event.get_log_message())
            # ClpIrFileReader exposes each logging event with one library-added
            # terminal LF.  The source line ending is restored separately from
            # metadata, so remove exactly that one LF (not arbitrary whitespace).
            if not message.endswith("\n"):
                raise ClpLoglibDecodeError(
                    f"Decoded event {decoded_count} has no CLP terminal LF"
                )
            record = message[:-1].encode("utf-8")
            payload = record + endings[decoded_count]
            output.write(payload)
            output_hash.update(payload)
            decoded_count += 1
    if decoded_count != record_count:
        raise ClpLoglibDecodeError(
            f"Archive contains {decoded_count} events; expected {record_count}"
        )
    actual_sha256 = output_hash.hexdigest()
    if actual_sha256 != expected_sha256:
        raise ClpLoglibDecodeError(
            "Decoded output SHA-256 does not match the ingested input: "
            f"expected {expected_sha256}, got {actual_sha256}"
        )
    print(f"Decoded {decoded_count} CLP-IR events into {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
