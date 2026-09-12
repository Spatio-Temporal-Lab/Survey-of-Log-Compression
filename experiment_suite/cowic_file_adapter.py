#!/usr/bin/env python3
"""Reverse the runner's byte-safe Cowic percent transform."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path


ESCAPE = re.compile(br"%([0-9A-F]{2})")


def decode(record: bytes) -> bytes:
    return ESCAPE.sub(lambda match: bytes([int(match.group(1), 16)]), record)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    args = parser.parse_args()
    metadata = json.loads(args.manifest.read_text("utf-8"))
    with args.input.open("rb") as source, args.output.open("wb") as destination:
        for line in source:
            ending = b"\n" if line.endswith(b"\n") else b""
            destination.write(decode(line[:-1] if ending else line) + ending)
    if not metadata.get("source_ends_with_newline", True) and args.output.stat().st_size:
        with args.output.open("rb+") as destination:
            destination.seek(-1, 2)
            if destination.read(1) == b"\n":
                destination.truncate(args.output.stat().st_size - 1)


if __name__ == "__main__":
    main()
