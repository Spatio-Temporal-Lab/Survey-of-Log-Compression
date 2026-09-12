#!/usr/bin/env python3
"""Export a small dataset tree that preserves the runner's sampling policy."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

from run_experiments import ExperimentRunner, slug


def copy_file(source: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        destination.unlink()
    shutil.copy2(source, destination)


def dataset_destination(spec: dict, dataset_name: str, destination_root: Path) -> Path:
    if "file" in spec:
        return destination_root / spec["file"]
    # For glob datasets, one sampled file is enough as long as it matches the
    # configured glob in experiment_config.json.
    glob_text = spec["glob"]
    prefix = glob_text.split("*", 1)[0]
    suffix = ".log" if ".log" in glob_text else ""
    if prefix and not prefix.endswith(("/", "\\")):
        prefix_path = Path(prefix)
        return destination_root / prefix_path.parent / f"{prefix_path.name}sampled{suffix}"
    return destination_root / prefix.rstrip("/\\") / f"{slug(dataset_name)}_sampled{suffix}"


def make_runner(root: Path, limit: int, chunks: int, seed: int) -> ExperimentRunner:
    args = SimpleNamespace(
        root=str(root),
        resume="",
        timeout_seconds=0,
        max_input_bytes=limit,
        sample_chunks=chunks,
        sample_seed=seed,
        experiments="main,sensitivity,query",
        methods="",
        datasets="",
        smoke_test=False,
        dry_run=False,
        allow_warm_cache=True,
        include_unavailable=False,
        include_unsupported=False,
        build=False,
        no_build=True,
    )
    return ExperimentRunner(args)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True, help="Original experiment root")
    parser.add_argument("--dest", required=True, help="Destination root to create")
    parser.add_argument("--max-input-bytes", type=int, default=100 * 1024 * 1024)
    parser.add_argument("--sample-chunks", type=int, default=16)
    parser.add_argument("--sample-seed", type=int, default=20260707)
    args = parser.parse_args()

    root = Path(args.root).resolve()
    dest = Path(args.dest).resolve()
    runner = make_runner(root, args.max_input_bytes, args.sample_chunks, args.sample_seed)

    manifest: list[dict] = []
    for name, spec in runner.datasets.items():
        try:
            source = runner.dataset_file(name, runner.max_input_bytes)
            effective = runner.sampled_input_file(source, name)
            target = dataset_destination(spec, name, dest)
            copy_file(effective, target)
            upstream = runner.exported_dataset_meta.get(name, {})
            runtime_sampled = effective.resolve() != source.resolve()
            sampled = bool(upstream.get("sampled")) or runtime_sampled
            original_size = upstream.get(
                "original_size_bytes",
                runner.sample_sources_size.get(effective.resolve(), source.stat().st_size),
            )
            record = {
                "dataset": name,
                "target": str(target.relative_to(dest)).replace("\\", "/"),
                "original_size_bytes": original_size,
                "exported_size_bytes": target.stat().st_size,
                "sampled": sampled,
                "sample_seed": (
                    upstream.get("sample_seed", args.sample_seed) if sampled else ""
                ),
                "sample_chunks": (
                    upstream.get("sample_chunks", args.sample_chunks) if sampled else ""
                ),
            }
            for key in (
                "original_target",
                "sanitized",
                "sanitization",
                "removed_bytes",
                "removed_records",
                "source_sha256",
                "effective_sha256",
            ):
                if key in upstream:
                    record[key] = upstream[key]
            manifest.append(record)
            print(f"{name}: {target.stat().st_size / 1024 / 1024:.2f} MiB -> {target}")
        except FileNotFoundError as exc:
            manifest.append({"dataset": name, "missing": str(exc)})
            print(f"{name}: missing ({exc})", file=sys.stderr)

    manifest_path = dest / "sampled_datasets_manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Wrote manifest: {manifest_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
