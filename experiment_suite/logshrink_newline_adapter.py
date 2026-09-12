#!/usr/bin/env python3
"""Capture and restore lossless record framing for LogShrink.

The codec operates on LF-delimited records and always emits an LF. This
adapter stores only the original line-ending sequence (run-length encoded)
and hashes inside the measured archive; decompression never reads the source.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path


def _append_run(runs: list[list[object]], style: str) -> None:
    if runs and runs[-1][0] == style:
        runs[-1][1] = int(runs[-1][1]) + 1
    else:
        runs.append([style, 1])


def capture(reference: Path, target: Path, metadata: Path) -> None:
    runs: list[list[object]] = []
    source_hash = hashlib.sha256()
    normalized_hash = hashlib.sha256()
    records = 0
    target.parent.mkdir(parents=True, exist_ok=True)
    metadata.parent.mkdir(parents=True, exist_ok=True)
    with reference.open("rb") as source, target.open("wb") as destination:
        for record in source:
            source_hash.update(record)
            if record.endswith(b"\r\n"):
                payload, ending, style = record[:-2], b"\n", "crlf"
            elif record.endswith(b"\n"):
                payload, ending, style = record[:-1], b"\n", "lf"
            else:
                payload, ending, style = record, b"", "none"
            normalized = payload + ending
            destination.write(normalized)
            normalized_hash.update(normalized)
            _append_run(runs, style)
            records += 1
    metadata.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "records": records,
                "ending_runs": runs,
                "source_sha256": source_hash.hexdigest(),
                "normalized_sha256": normalized_hash.hexdigest(),
            },
            ensure_ascii=True,
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )


def restore(target: Path, metadata: Path) -> None:
    info = json.loads(metadata.read_text(encoding="utf-8"))
    styles = (
        style
        for style, count in info["ending_runs"]
        for _ in range(int(count))
    )
    temporary = target.with_suffix(target.suffix + ".framing-tmp")
    digest = hashlib.sha256()
    seen = 0
    with target.open("rb") as source, temporary.open("wb") as destination:
        for record, style in zip(source, styles, strict=True):
            if not record.endswith(b"\n"):
                raise RuntimeError(f"LogShrink record {seen} has no decoder LF")
            payload = record[:-1]
            ending = {"lf": b"\n", "crlf": b"\r\n", "none": b""}[style]
            restored = payload + ending
            destination.write(restored)
            digest.update(restored)
            seen += 1
    if seen != int(info["records"]):
        raise RuntimeError(
            f"LogShrink record count mismatch: decoded={seen}, expected={info['records']}"
        )
    if digest.hexdigest() != info["source_sha256"]:
        raise RuntimeError("LogShrink lossless restoration SHA-256 mismatch")
    temporary.replace(target)


def main() -> None:
    parser = argparse.ArgumentParser()
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--capture", action="store_true")
    action.add_argument("--restore", action="store_true")
    parser.add_argument("--reference", type=Path)
    parser.add_argument("--target", type=Path, required=True)
    parser.add_argument("--metadata", type=Path, required=True)
    args = parser.parse_args()
    if args.capture:
        if args.reference is None:
            parser.error("--capture requires --reference")
        capture(args.reference, args.target, args.metadata)
    else:
        restore(args.target, args.metadata)


if __name__ == "__main__":
    main()
