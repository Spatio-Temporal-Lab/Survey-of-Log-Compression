#!/usr/bin/env python3
"""Migrate an existing server config to the workbook parameter design."""

from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path


QUERY_METHODS = {"CLP-Text", "LogGrep", "μSlope（CLP-JSON）", "LogCloud"}


BATCH_METHODS = [
    "logzip",
    "LogReducer",
    "LogBlock",
    "LogShrink",
    "Denum",
    "PBC-LZMA-9-external",
    "PBC-Z",
    "Cowic",
    "CLP-Text",
    "LogGrep",
    "LogCrisp",
    "μSlope（CLP-JSON）",
    "PBC",
    "PBC-F",
    "LogLite-BZ",
    "LogLite-BL",
    "LogCloud",
]

STREAMING_METHODS = [
    "LogArchive",
    "LogLite-b",
    "CLP-logging Library",
]

LOGLITE_JSON_METHODS = {"LogLite-b", "LogLite-BZ", "LogLite-BL"}

SENSITIVITY_DESIGN = {
    "designs": [
        {
            "name": "batch_external_input_blocks",
            "mode": "batch",
            "parameter": "input_block_size",
            "values": [20 * 1024**2, 40 * 1024**2, 60 * 1024**2, 80 * 1024**2],
            "datasets": [
                {"name": "HDFS", "condition_prefix": "BT"},
                {"name": "cockroachdb", "condition_prefix": "BJ"},
            ],
            "methods": BATCH_METHODS,
            "note": (
                "Runner-external whole-record input blocks at 20/40/60/80 MiB. Every "
                "enabled batch method is included. Offline templates/models for PBC, "
                "LogZip, LogReducer and LogShrink are trained once on the complete "
                "effective input and reused across all parameter values and partitions; "
                "training time is reported separately and excluded from compression "
                "throughput. ELISE is absent because its CPU-compatible implementation "
                "was removed from the validated experiment configuration."
            ),
        },
        {
            "name": "streaming_external_flush_segments",
            "mode": "streaming",
            "parameter": "segment_flush_size",
            "values": [1 * 1024**2, 4 * 1024**2, 16 * 1024**2, 64 * 1024**2],
            "datasets": [
                {"name": "HDFS", "condition_prefix": "ST"},
                {"name": "cockroachdb", "condition_prefix": "SJ"},
            ],
            "methods": STREAMING_METHODS,
            "note": (
                "Runner-external whole-record accumulation followed by per-segment archive "
                "finalization/flush. LogArchive is evaluated as one independently finalized "
                "archive per segment; LogLite-b is the only LogLite variant in this group."
            ),
        },
    ],
    "excluded": [
        "模板/相似度阈值、字典规模、训练比例、schema、window、backend 等方法私有参数固定为当前稳定值或原论文/仓库默认值。",
        "disable-step、移除模块、替换模块属于消融实验，不进入本轮统一主实验。",
    ],
}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--root",
        default=str(Path(__file__).resolve().parent.parent),
        help="Repository/data root (defaults to the repository containing this script)",
    )
    args = parser.parse_args()

    root = Path(args.root).resolve()
    path = root / "experiment_suite" / "experiment_config.json"
    if not path.is_file():
        raise FileNotFoundError(path)
    config = json.loads(path.read_text("utf-8"))

    methods = {method["name"] for method in config.get("methods", [])}
    datasets = {dataset["name"] for dataset in config.get("datasets", [])}
    missing_methods = set(BATCH_METHODS + STREAMING_METHODS) - methods
    required_datasets = {"HDFS", "cockroachdb"}
    missing_datasets = required_datasets - datasets
    if missing_methods or missing_datasets:
        raise RuntimeError(
            "Cannot install parameter design; "
            f"missing methods={sorted(missing_methods)}, missing datasets={sorted(missing_datasets)}"
        )

    backup = path.with_name("experiment_config.json.before-parameter-design-v4")
    if not backup.exists():
        shutil.copy2(path, backup)

    config["schema_version"] = 4
    config.setdefault("defaults", {}).pop("sensitivity_dataset", None)
    config.setdefault("defaults", {}).pop("scale_dataset", None)
    for method in config["methods"]:
        method["parameter_sweeps"] = []
        method["query_capable"] = method["name"] in QUERY_METHODS
        if method["name"] not in QUERY_METHODS:
            method.pop("query_ids", None)
        if method["name"] in BATCH_METHODS:
            method["mode"] = "batch"
        elif method["name"] in STREAMING_METHODS:
            method["mode"] = "streaming"
        if method["name"] in LOGLITE_JSON_METHODS:
            method["input_groups"] = ["Text/半结构化", "JSON"]
        if method["name"] == "LogArchive":
            method["note"] = (
                "Classified as streaming for the unified experiment. The runner accumulates "
                "whole records up to segment_flush_size, finalizes one independent LogArchive "
                "archive per segment, and includes per-segment archive finalization in latency "
                "and throughput. Correctness mismatches are recorded instead of pre-skipping "
                "inputs with embedded NUL bytes."
            )
        if method["name"] == "LogCloud":
            method["query_capable"] = True
            method["query_ids"] = ["Q1", "Q2", "Q3", "Q6"]
            # Keep the Ubuntu 22.04-compatible wheel from the isolated server
            # environment authoritative.  The source tree may contain a local
            # rottnest.abi3.so built against a newer glibc.
            method.pop("pythonpath", None)
            method["note"] = (
                "Includes UTF-8 text-to-Parquet conversion and all Maui/Kauai/Oahu/Hawaii "
                "index files. Native queries return __row_id__ alongside matched logs, "
                "eliminating the adapter's former second full-Parquet scan. LogCloud's own "
                "single brute-force branch remains available for template/dictionary hits. "
                "Unsupported adapter scan fallbacks are excluded from the formal query plan. "
                "The public code has no complete log reconstruction API, so decompression "
                "correctness is not reported."
            )
    config["sensitivity"] = SENSITIVITY_DESIGN

    temporary = path.with_name(f".{path.name}.parameter-v4.tmp")
    temporary.write_text(
        json.dumps(config, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    temporary.replace(path)

    batch_cases = len(BATCH_METHODS) * 2 * 4
    streaming_cases = len(STREAMING_METHODS) * 2 * 4
    print("PARAMETER_DESIGN_INSTALLED")
    print(f"batch_cases={batch_cases}")
    print(f"streaming_cases={streaming_cases}")
    print(f"total_parameter_cases={batch_cases + streaming_cases}")
    print(f"config={path}")
    print(f"backup={backup}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
