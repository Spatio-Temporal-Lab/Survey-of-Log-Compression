#!/usr/bin/env python3
"""Lossless Android timestamp/framing sidecar for Denum."""

from __future__ import annotations

import argparse
import hashlib
import json
import lzma
import re
from pathlib import Path


TIMESTAMP = re.compile(rb"(\d+)-(\d+) (\d+):(\d+):(\d+)(?:\.(\d+))?")
DOT_QUAD = re.compile(rb"[A-Za-z]*\d+(?:\.\d+){3,}")


def _needs_numeric_override(record: bytes) -> bool:
    for match in DOT_QUAD.finditer(record):
        parts = match.group(0).split(b".")
        parts[0] = re.sub(rb"^[A-Za-z]+", b"", parts[0])
        if any(
            len(part) > 3 or (len(part) > 1 and part.startswith(b"0"))
            for part in parts
        ):
            return True
    return False


def _append_run(runs: list[list[object]], style: str) -> None:
    if runs and runs[-1][0] == style:
        runs[-1][1] = int(runs[-1][1]) + 1
    else:
        runs.append([style, 1])


def capture(source_path: Path, sidecar: Path) -> None:
    timestamps: list[list[str]] = []
    endings: list[list[object]] = []
    record_overrides: list[list[object]] = []
    digest = hashlib.sha256()
    records = 0
    with source_path.open("rb") as source:
        for record in source:
            digest.update(record)
            timestamps.append([
                match.group(0).decode("latin-1")
                for match in TIMESTAMP.finditer(record)
            ])
            if record.endswith(b"\r\n"):
                style, payload = "crlf", record[:-2]
            elif record.endswith(b"\n"):
                style, payload = "lf", record[:-1]
            else:
                style, payload = "none", record
            if _needs_numeric_override(payload):
                record_overrides.append([records, payload.decode("latin-1")])
            _append_run(endings, style)
            records += 1
    payload = {
        "schema_version": 1,
        "dataset": "Android",
        "records": records,
        "source_sha256": digest.hexdigest(),
        "structured_replacements": {"<T>": timestamps},
        "ending_runs": endings,
        "record_overrides": record_overrides,
    }
    sidecar.parent.mkdir(parents=True, exist_ok=True)
    with lzma.open(sidecar, "wt", encoding="utf-8", preset=6) as stream:
        json.dump(payload, stream, ensure_ascii=True, separators=(",", ":"))


def restore_framing(target: Path, sidecar: Path) -> None:
    with lzma.open(sidecar, "rt", encoding="utf-8") as stream:
        payload = json.load(stream)
    styles = (
        style
        for style, count in payload["ending_runs"]
        for _ in range(int(count))
    )
    overrides = {
        int(index): value.encode("latin-1")
        for index, value in payload.get("record_overrides", [])
    }
    temporary = target.with_suffix(target.suffix + ".framing-tmp")
    digest = hashlib.sha256()
    seen = 0
    with target.open("rb") as source, temporary.open("wb") as destination:
        for record, style in zip(source, styles, strict=True):
            if not record.endswith(b"\n"):
                raise RuntimeError(f"Denum Android record {seen} has no decoder LF")
            content = overrides.get(seen, record[:-1])
            restored = content + {"lf": b"\n", "crlf": b"\r\n", "none": b""}[style]
            destination.write(restored)
            digest.update(restored)
            seen += 1
    if seen != int(payload["records"]):
        raise RuntimeError(
            f"Denum Android record count mismatch: decoded={seen}, expected={payload['records']}"
        )
    if digest.hexdigest() != payload["source_sha256"]:
        raise RuntimeError("Denum Android lossless restoration SHA-256 mismatch")
    temporary.replace(target)


def main() -> None:
    parser = argparse.ArgumentParser()
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--capture", action="store_true")
    action.add_argument("--restore-framing", action="store_true")
    parser.add_argument("--input", type=Path)
    parser.add_argument("--target", type=Path)
    parser.add_argument("--sidecar", type=Path, required=True)
    args = parser.parse_args()
    if args.capture:
        if args.input is None:
            parser.error("--capture requires --input")
        capture(args.input, args.sidecar)
    else:
        if args.target is None:
            parser.error("--restore-framing requires --target")
        restore_framing(args.target, args.sidecar)


if __name__ == "__main__":
    main()
