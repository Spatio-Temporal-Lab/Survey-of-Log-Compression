#!/usr/bin/env python3
"""Bridge a plain log file into the CLP Python logging library."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
from pathlib import Path
from typing import BinaryIO, Iterator

from clp_logging.handlers import CLPFileHandler


def iter_records(stream: BinaryIO, chunk_size: int = 1024 * 1024) -> Iterator[tuple[bytes, str]]:
    """Yield records and exact line-ending codes without loading the file at once."""
    buffer = bytearray()
    eof = False
    while not eof:
        chunk = stream.read(chunk_size)
        eof = not chunk
        buffer.extend(chunk)
        start = 0
        index = 0
        while index < len(buffer):
            byte = buffer[index]
            if byte == 10:
                yield bytes(buffer[start:index]), "LF"
                start = index + 1
                index += 1
                continue
            if byte == 13:
                if index + 1 == len(buffer) and not eof:
                    break
                if index + 1 < len(buffer) and buffer[index + 1] == 10:
                    yield bytes(buffer[start:index]), "CRLF"
                    start = index + 2
                    index += 2
                else:
                    yield bytes(buffer[start:index]), "CR"
                    start = index + 1
                    index += 1
                continue
            index += 1
        if start:
            del buffer[:start]
        if eof and buffer:
            yield bytes(buffer), "NONE"
            buffer.clear()


def append_ending_run(runs: list[list[object]], ending: str) -> None:
    if runs and runs[-1][0] == ending:
        runs[-1][1] = int(runs[-1][1]) + 1
    else:
        runs.append([ending, 1])


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--metadata")
    args = parser.parse_args()

    input_path = Path(args.input)
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("clp_loglib_file_adapter")
    logger.handlers.clear()
    logger.propagate = False
    logger.setLevel(logging.INFO)

    handler = CLPFileHandler(output_path)
    # CLPBaseHandler.setFormatter rewrites message-only formatters and injects
    # a synthetic WARN event.  Assigning the standard Formatter directly keeps
    # one CLP event per source line and preserves stable, zero-based row ids.
    handler.formatter = logging.Formatter("%(message)s")
    logger.addHandler(handler)

    input_hash = hashlib.sha256()
    line_endings_rle: list[list[object]] = []
    record_count = 0
    with input_path.open("rb") as stream:
        for raw_record, ending in iter_records(stream):
            input_hash.update(raw_record)
            input_hash.update({"LF": b"\n", "CRLF": b"\r\n", "CR": b"\r", "NONE": b""}[ending])
            try:
                message = raw_record.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise RuntimeError(
                    f"Input record {record_count + 1} is not UTF-8 and cannot be represented by CLP-logging Library"
                ) from exc
            logger.info(message)
            append_ending_run(line_endings_rle, ending)
            record_count += 1

    logger.removeHandler(handler)
    handler.close()
    logging.shutdown()
    if args.metadata:
        metadata_path = Path(args.metadata)
        metadata_path.parent.mkdir(parents=True, exist_ok=True)
        metadata_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "record_count": record_count,
                    "line_endings_rle": line_endings_rle,
                    "input_sha256": input_hash.hexdigest(),
                    "encoding": "utf-8",
                },
                ensure_ascii=True,
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
