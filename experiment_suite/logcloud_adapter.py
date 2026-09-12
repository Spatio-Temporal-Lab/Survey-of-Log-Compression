#!/usr/bin/env python3
"""Adapt plain-text log files to Rottnest's Parquet-based LogCloud indexer."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from rottnest.indices.logcloud_index import index_files_logcloud


LOG_COLUMN = "log"
ROW_ID_COLUMN = "__row_id__"


def text_to_parquet_shards(
    source: Path, destination_dir: Path, batch_lines: int
) -> tuple[list[Path], int]:
    schema = pa.schema(
        [
            (LOG_COLUMN, pa.large_string()),
            (ROW_ID_COLUMN, pa.uint64()),
        ]
    )
    destination_dir.mkdir(parents=True, exist_ok=True)
    shards: list[Path] = []
    rows: list[str] = []
    row_ids: list[int] = []
    line_count = 0

    def flush() -> None:
        if not rows:
            return
        shard = destination_dir / f"input-{len(shards):06d}.parquet"
        pq.write_table(
            pa.table(
                {
                    LOG_COLUMN: rows,
                    ROW_ID_COLUMN: row_ids,
                },
                schema=schema,
            ),
            shard,
            compression="zstd",
        )
        shards.append(shard)
        rows.clear()
        row_ids.clear()

    with source.open("r", encoding="utf-8", errors="strict") as stream:
        for line in stream:
            rows.append(line.rstrip("\r\n"))
            row_ids.append(line_count)
            line_count += 1
            if len(rows) >= batch_lines:
                flush()
        flush()

    if line_count == 0:
        raise RuntimeError(f"LogCloud input is empty: {source}")
    return shards, line_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--name", default="archive")
    parser.add_argument("--batch-lines", type=int, default=65_536)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    source = args.input.resolve()
    output_dir = args.output_dir.resolve()
    if not source.is_file():
        raise FileNotFoundError(source)
    if args.batch_lines <= 0:
        raise ValueError("--batch-lines must be positive")
    output_dir.mkdir(parents=True, exist_ok=True)

    parquet_dir = output_dir / "input_parts"
    parquet_paths, line_count = text_to_parquet_shards(
        source, parquet_dir, args.batch_lines
    )
    print(
        f"Converted {line_count:,} UTF-8 log lines to "
        f"{len(parquet_paths):,} Parquet shards in {parquet_dir}"
    )

    previous_cwd = Path.cwd()
    try:
        os.chdir(output_dir)
        # Each shard is a separate LogCloud group.  The native compressor has
        # fixed-size internal buffers and crashes on some large/high-cardinality
        # Android inputs when all Parquet row groups are combined into one
        # physical group.  LogCloud natively supports multiple groups, so this
        # keeps the data and algorithm unchanged while bounding each invocation.
        index_files_logcloud(
            [str(path) for path in parquet_paths],
            LOG_COLUMN,
            name=args.name,
            batch_files=1,
        )
    finally:
        os.chdir(previous_cwd)

    expected = [
        *parquet_paths,
        *(output_dir / f"{args.name}.{suffix}" for suffix in ("maui", "kauai", "oahu", "hawaii")),
    ]
    missing = [str(path) for path in expected if not path.is_file() or path.stat().st_size == 0]
    if missing:
        raise RuntimeError("LogCloud did not create non-empty artifacts: " + ", ".join(missing))
    if (output_dir / "compressed").exists():
        raise RuntimeError("LogCloud left its intermediate compressed directory behind")


if __name__ == "__main__":
    main()
