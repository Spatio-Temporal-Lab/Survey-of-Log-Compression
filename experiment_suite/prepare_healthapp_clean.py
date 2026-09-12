#!/usr/bin/env python3
"""Create the canonical HealthApp input without NUL-corrupted records."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
from typing import BinaryIO


def copy_without_nul_records(
    source: BinaryIO, destination: BinaryIO
) -> tuple[int, int, str, str]:
    source_digest = hashlib.sha256()
    effective_digest = hashlib.sha256()
    removed = 0
    removed_records = 0
    for record in source:
        source_digest.update(record)
        if b"\0" in record:
            removed += len(record)
            removed_records += 1
            continue
        effective_digest.update(record)
        destination.write(record)
    return removed, removed_records, source_digest.hexdigest(), effective_digest.hexdigest()


def update_manifest(
    manifest_path: Path,
    source: Path,
    output: Path,
    removed: int,
    removed_records: int,
    source_sha256: str,
    effective_sha256: str,
    root: Path,
) -> None:
    records = json.loads(manifest_path.read_text("utf-8")) if manifest_path.exists() else []
    if not isinstance(records, list):
        raise ValueError(f"Manifest must contain a JSON list: {manifest_path}")
    record = next(
        (item for item in records if isinstance(item, dict) and item.get("dataset") == "HealthApp"),
        None,
    )
    if record is None:
        record = {"dataset": "HealthApp"}
        records.append(record)
    record.update(
        {
            "target": output.relative_to(root).as_posix(),
            "original_target": source.relative_to(root).as_posix(),
            "original_size_bytes": source.stat().st_size,
            "exported_size_bytes": output.stat().st_size,
            "sampled": False,
            "sample_seed": "",
            "sample_chunks": "",
            "sanitized": True,
            "sanitization": "drop_records_containing_nul",
            "removed_bytes": removed,
            "removed_records": removed_records,
            "source_sha256": source_sha256,
            "effective_sha256": effective_sha256,
        }
    )
    temporary = manifest_path.with_name(f".{manifest_path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n", "utf-8")
    temporary.replace(manifest_path)


def update_config(config_path: Path, root: Path, output: Path) -> None:
    config = json.loads(config_path.read_text("utf-8"))
    datasets = config.get("datasets", [])
    healthapp = next(
        (item for item in datasets if isinstance(item, dict) and item.get("name") == "HealthApp"),
        None,
    )
    if healthapp is None:
        raise ValueError(f"HealthApp is missing from {config_path}")
    healthapp["file"] = output.relative_to(root).as_posix()
    healthapp["input_transform"] = "drop_records_containing_nul"
    logcloud = next(
        (
            item
            for item in config.get("methods", [])
            if isinstance(item, dict) and item.get("adapter") == "logcloud"
        ),
        None,
    )
    if logcloud is not None:
        logcloud.setdefault("defaults", {})["batch_lines"] = 262_144
    temporary = config_path.with_name(f".{config_path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(config, ensure_ascii=False, indent=2) + "\n", "utf-8")
    temporary.replace(config_path)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=str(Path(__file__).resolve().parent.parent))
    parser.add_argument("--input", default="datasets/HealthApp/HealthApp_full.log")
    parser.add_argument("--output", default="datasets/HealthApp/HealthApp_clean.log")
    parser.add_argument("--manifest", default="sampled_datasets_manifest.json")
    parser.add_argument("--config", default="experiment_suite/experiment_config.json")
    args = parser.parse_args()

    root = Path(args.root).resolve()
    source = (root / args.input).resolve()
    output = (root / args.output).resolve()
    manifest = (root / args.manifest).resolve()
    config = (root / args.config).resolve()
    if source == output:
        raise ValueError("Input and output must be different; the original dataset is immutable")
    if not source.is_file():
        raise FileNotFoundError(source)
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(f".{output.name}.{os.getpid()}.tmp")
    with source.open("rb") as input_stream, temporary.open("wb") as output_stream:
        removed, removed_records, source_sha256, effective_sha256 = copy_without_nul_records(
            input_stream, output_stream
        )
    temporary.replace(output)

    if b"\0" in output.read_bytes():
        raise RuntimeError("Sanitized output still contains NUL bytes")
    source_lines = source.read_bytes().count(b"\n")
    output_lines = output.read_bytes().count(b"\n")
    if source_lines - output_lines != removed_records:
        raise RuntimeError(
            f"Unexpected line count change: {source_lines} -> {output_lines}; "
            f"removed records={removed_records}"
        )

    update_manifest(
        manifest,
        source,
        output,
        removed,
        removed_records,
        source_sha256,
        effective_sha256,
        root,
    )
    update_config(config, root, output)
    print(
        json.dumps(
            {
                "source": str(source),
                "output": str(output),
                "source_size_bytes": source.stat().st_size,
                "output_size_bytes": output.stat().st_size,
                "line_count": output_lines,
                "removed_bytes": removed,
                "removed_records": removed_records,
                "source_sha256": source_sha256,
                "effective_sha256": effective_sha256,
                "manifest": str(manifest),
                "config": str(config),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
