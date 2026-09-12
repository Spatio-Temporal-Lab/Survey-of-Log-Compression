#!/usr/bin/env python3
"""Run the log-compression experiment matrix and keep going after failures."""

from __future__ import annotations

import argparse
import csv
import fcntl
import hashlib
import json
import math
import os
import random
import re
import select
import shlex
import shutil
import signal
import statistics
import struct
import subprocess
import sys
import time
import traceback
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from query_workload import (
    ANY_TOKEN_RE,
    generate_dataset_instances,
    instance_payload,
    records_digest,
)


RESULT_FIELDS = [
    "case_id",
    "experiment",
    "method",
    "dataset",
    "query_id",
    "parameter",
    "parameter_value",
    "parameter_condition",
    "status",
    "stage",
    "input_path",
    "source_size_bytes",
    "sampled",
    "sample_method",
    "sample_seed",
    "input_transform",
    "input_transform_removed_bytes",
    "input_transform_removed_records",
    "source_sha256",
    "effective_input_sha256",
    "raw_size_bytes",
    "line_count",
    "compressed_size_bytes",
    "compression_ratio_raw_over_compressed",
    "compression_time_s",
    "compression_wall_time_s",
    "compression_time_std_s",
    "compression_time_median_s",
    "decompression_time_s",
    "decompression_time_std_s",
    "decompression_time_median_s",
    "loglite_structural_time_s",
    "loglite_structural_time_std_s",
    "loglite_structural_time_median_s",
    "loglite_secondary_time_s",
    "loglite_secondary_time_std_s",
    "loglite_secondary_time_median_s",
    "compression_throughput_mib_s",
    "decompression_throughput_mib_s",
    "ingest_events_s",
    "end_to_end_latency_ms",
    "training_time_s",
    "training_peak_rss_kib",
    "model_size_bytes",
    "model_reused",
    "logblock_block_bytes",
    "logblock_candidate_blocks",
    "logblock_processed_blocks",
    "logblock_sampled_blocks",
    "logblock_oversize_blocks",
    "logblock_backend",
    "logblock_container_bytes",
    "logcrisp_sample_method",
    "logcrisp_sample_lines",
    "logcrisp_match_failure_rate",
    "logcrisp_zst_bytes",
    "logcrisp_eid_bytes",
    "logcrisp_model_bytes",
    "logcrisp_excluded_outlier_bytes",
    "logcrisp_excluded_debug_meta_bytes",
    "logcrisp_outer_zstd_bytes",
    "logcrisp_outer_zstd_level",
    "query_n",
    "query_min_ms",
    "query_median_ms",
    "query_p50_ms",
    "query_p95_ms",
    "query_mean_ms",
    "query_max_ms",
    "query_std_ms",
    "peak_rss_kib",
    "peak_rss_std_kib",
    "peak_rss_median_kib",
    "compressed_size_min_bytes",
    "compressed_size_max_bytes",
    "warmup_repetitions",
    "timed_repetitions",
    "successful_repetitions",
    "repetition_seed",
    "correct",
    "cache_clear",
    "error_type",
    "error_message",
    "started_at",
    "finished_at",
    "work_dir",
    "stdout_log",
    "stderr_log",
    "notes",
]

REPETITION_FIELDS = [
    "original_case_id",
    "phase",
    "repetition",
    "order_index",
    "schedule_id",
    *RESULT_FIELDS,
]

PBC_TRAINING_CACHE_VERSION = 1
LOGZIP_TEMPLATE_CACHE_VERSION = 1
LOGCRISP_MODEL_CACHE_VERSION = 1
LOGREDUCER_TEMPLATE_CACHE_VERSION = 1
LOGSHRINK_TEMPLATE_CACHE_VERSION = 1


class Unsupported(RuntimeError):
    pass


class MissingDependency(RuntimeError):
    pass


class MissingDataset(FileNotFoundError):
    """Raised only when the configured input dataset cannot be resolved."""


@dataclass
class StageResult:
    name: str
    returncode: int
    elapsed_s: float
    peak_rss_kib: int | None
    stdout_path: Path
    stderr_path: Path
    timed_out: bool = False


def utc_now() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def slug(value: Any) -> str:
    text = str(value)
    clean = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in text)
    return clean[:160] or "none"


def build_main_execution_schedule(
    cases: list[dict[str, Any]],
    warmups: int,
    repetitions: int,
    seed: int,
    paired_loglite: bool = False,
) -> list[dict[str, Any]]:
    """Build a deterministic, dataset-local randomized main-experiment schedule."""
    if warmups < 0:
        raise ValueError("main warmups must be non-negative")
    if repetitions <= 0:
        raise ValueError("main repetitions must be positive")

    by_dataset: dict[str, list[dict[str, Any]]] = {}
    for case in cases:
        if case.get("experiment") != "main":
            raise ValueError("main schedule received a non-main case")
        by_dataset.setdefault(str(case["dataset"]), []).append(case)

    if paired_loglite:
        if repetitions % 2:
            raise ValueError("paired LogLite order requires an even repetition count")
        expected = {"LogLite-b", "LogLite-BZ"}
        for dataset, dataset_cases in by_dataset.items():
            observed = {str(case["method"]) for case in dataset_cases}
            if observed != expected or len(dataset_cases) != 2:
                raise ValueError(
                    "paired LogLite order requires exactly LogLite-b and LogLite-BZ "
                    f"for every dataset; {dataset} has {sorted(observed)}"
                )

    schedule: list[dict[str, Any]] = []
    for dataset, dataset_cases in by_dataset.items():
        for phase, count in (("warmup", warmups), ("timed", repetitions)):
            paired_first: str | None = None
            if paired_loglite and phase == "timed":
                chooser = random.Random(f"{seed}:{dataset}:paired-start")
                paired_first = chooser.choice(("LogLite-b", "LogLite-BZ"))
            for repetition in range(1, count + 1):
                ordered = [dict(case) for case in dataset_cases]
                if paired_first is not None:
                    first = (
                        paired_first
                        if repetition % 2 == 1
                        else ({"LogLite-b", "LogLite-BZ"} - {paired_first}).pop()
                    )
                    ordered.sort(key=lambda case: case["method"] != first)
                else:
                    rng = random.Random(f"{seed}:{dataset}:{phase}:{repetition}")
                    rng.shuffle(ordered)
                for order_index, case in enumerate(ordered, start=1):
                    original_case_id = str(case["case_id"])
                    schedule_id = (
                        f"{original_case_id}__{phase}_{repetition:02d}"
                    )
                    schedule.append(
                        {
                            **case,
                            "original_case_id": original_case_id,
                            "phase": phase,
                            "repetition": repetition,
                            "order_index": order_index,
                            "schedule_id": schedule_id,
                        }
                    )
    return schedule


def _numeric_values(rows: list[dict[str, Any]], field: str) -> list[float]:
    values: list[float] = []
    for row in rows:
        value = row.get(field)
        if value in (None, ""):
            continue
        values.append(float(value))
    return values


def aggregate_main_repetitions(
    case: dict[str, Any],
    rows: list[dict[str, Any]],
    warmups: int,
    seed: int,
) -> dict[str, Any]:
    """Aggregate timed repetitions without silently discarding failed runs."""
    if not rows:
        raise ValueError(f"No timed repetitions for {case['case_id']}")
    statuses = [str(row.get("status", "")) for row in rows]
    successful = [row for row in rows if row.get("status") == "OK"]
    result = {**rows[0], **case}
    result.update(
        {
            "case_id": case["case_id"],
            "warmup_repetitions": warmups,
            "timed_repetitions": len(rows),
            "successful_repetitions": len(successful),
            "repetition_seed": seed,
            "work_dir": "",
            "stdout_log": "",
            "stderr_log": "",
            "started_at": rows[0].get("started_at", ""),
            "finished_at": rows[-1].get("finished_at", ""),
        }
    )

    if len(successful) != len(rows):
        counts = {status: statuses.count(status) for status in sorted(set(statuses))}
        uniform_status = statuses[0] if len(set(statuses)) == 1 else ""
        preserved_non_run = uniform_status.startswith("SKIPPED_")
        result.update(
            {
                "status": uniform_status if preserved_non_run else "FAILED_REPETITION",
                "stage": rows[0].get("stage", "preflight") if preserved_non_run else "repeat",
                "error_type": rows[0].get("error_type", "") if preserved_non_run else "RepetitionFailure",
                "error_message": (
                    rows[0].get("error_message", "")
                    if preserved_non_run
                    else json.dumps(counts, ensure_ascii=False, sort_keys=True)
                ),
                "compression_time_s": "",
                "compression_wall_time_s": "",
                "compression_time_std_s": "",
                "compression_time_median_s": "",
                "decompression_time_s": "",
                "decompression_time_std_s": "",
                "decompression_time_median_s": "",
                "loglite_structural_time_s": "",
                "loglite_structural_time_std_s": "",
                "loglite_structural_time_median_s": "",
                "loglite_secondary_time_s": "",
                "loglite_secondary_time_std_s": "",
                "loglite_secondary_time_median_s": "",
                "compression_throughput_mib_s": "",
                "decompression_throughput_mib_s": "",
                "ingest_events_s": "",
                "peak_rss_kib": "",
                "peak_rss_std_kib": "",
                "peak_rss_median_kib": "",
            }
        )
        result["notes"] = (
            f"All repetitions produced the same non-runnable status; aggregate "
            f"performance metrics are blank. statuses={counts}"
            if preserved_non_run
            else f"At least one timed repetition failed; aggregate performance metrics "
            f"are intentionally blank. statuses={counts}"
        )
        return result

    def summarize(field: str) -> tuple[float | str, float | str, float | str]:
        values = _numeric_values(successful, field)
        if not values:
            return "", "", ""
        return (
            statistics.mean(values),
            statistics.stdev(values) if len(values) > 1 else 0.0,
            statistics.median(values),
        )

    compression_mean, compression_std, compression_median = summarize(
        "compression_time_s"
    )
    wall_mean, _, _ = summarize("compression_wall_time_s")
    decompression_mean, decompression_std, decompression_median = summarize(
        "decompression_time_s"
    )
    peak_mean, peak_std, peak_median = summarize("peak_rss_kib")
    structural_mean, structural_std, structural_median = summarize(
        "loglite_structural_time_s"
    )
    secondary_mean, secondary_std, secondary_median = summarize(
        "loglite_secondary_time_s"
    )
    sizes = _numeric_values(successful, "compressed_size_bytes")
    compressed_mean: float | str = statistics.mean(sizes) if sizes else ""
    if compressed_mean != "" and float(compressed_mean).is_integer():
        compressed_mean = int(compressed_mean)
    raw_size = int(float(result.get("raw_size_bytes") or 0))
    line_count = int(float(result.get("line_count") or 0))
    result.update(
        {
            "status": "OK",
            "stage": "complete",
            "compression_time_s": compression_mean,
            "compression_wall_time_s": wall_mean,
            "compression_time_std_s": compression_std,
            "compression_time_median_s": compression_median,
            "decompression_time_s": decompression_mean,
            "decompression_time_std_s": decompression_std,
            "decompression_time_median_s": decompression_median,
            "loglite_structural_time_s": structural_mean,
            "loglite_structural_time_std_s": structural_std,
            "loglite_structural_time_median_s": structural_median,
            "loglite_secondary_time_s": secondary_mean,
            "loglite_secondary_time_std_s": secondary_std,
            "loglite_secondary_time_median_s": secondary_median,
            "compression_throughput_mib_s": (
                mib_per_second(raw_size, float(compression_mean))
                if compression_mean != ""
                else ""
            ),
            "decompression_throughput_mib_s": (
                mib_per_second(raw_size, float(decompression_mean))
                if decompression_mean != ""
                else ""
            ),
            "ingest_events_s": (
                line_count / float(compression_mean)
                if compression_mean not in ("", 0.0)
                else ""
            ),
            "peak_rss_kib": peak_mean,
            "peak_rss_std_kib": peak_std,
            "peak_rss_median_kib": peak_median,
            "compressed_size_bytes": compressed_mean,
            "compressed_size_min_bytes": min(sizes) if sizes else "",
            "compressed_size_max_bytes": max(sizes) if sizes else "",
            "compression_ratio_raw_over_compressed": (
                compression_ratio(raw_size, float(compressed_mean))
                if compressed_mean not in ("", 0)
                else ""
            ),
            "correct": all(row.get("correct") is not False for row in successful),
            "error_type": "",
            "error_message": "",
        }
    )
    adapter_notes = [
        str(row.get("notes", "")).strip()
        for row in successful
        if str(row.get("notes", "")).strip()
    ]
    result["notes"] = (
        f"Aggregated from {len(successful)} timed repetitions after {warmups} "
        f"warm-up repetition(s); sample standard deviation (n-1); execution "
        f"order seed={seed}. Raw observations are in repetitions.csv."
    )
    if adapter_notes:
        result["notes"] += f" Adapter note from timed repetition 1: {adapter_notes[0]}"
    return result


def q(value: os.PathLike[str] | str) -> str:
    return shlex.quote(str(value))


def archive_has_undefined_symbol(
    archive: Path, symbol_prefix: str, compiler: os.PathLike[str] | str
) -> bool:
    """Return whether a static archive needs a library providing symbol_prefix."""
    compiler_path = Path(compiler)
    nm_candidates: list[Path] = []
    for compiler_suffix in ("clang++", "g++", "c++"):
        if compiler_path.name.endswith(compiler_suffix):
            nm_candidates.append(
                compiler_path.with_name(
                    compiler_path.name[: -len(compiler_suffix)] + "nm"
                )
            )
            break
    system_nm = shutil.which("nm")
    if system_nm:
        nm_candidates.append(Path(system_nm))

    checked: set[Path] = set()
    for nm in nm_candidates:
        if nm in checked or not nm.is_file():
            continue
        checked.add(nm)
        proc = subprocess.run(
            [str(nm), "-u", str(archive)],
            text=True,
            capture_output=True,
        )
        if proc.returncode == 0:
            undefined = re.findall(r"(?:^|\s)U\s+(\S+)", proc.stdout, re.MULTILINE)
            return any(symbol.startswith(symbol_prefix) for symbol in undefined)

    # GNU archives retain their symbol names as plain bytes. This fallback keeps
    # helper linking usable when the matching nm binary was not packaged.
    return symbol_prefix.encode("ascii") in archive.read_bytes()


def mib_per_second(size_bytes: int | None, seconds: float | None) -> float | None:
    if not size_bytes or not seconds or seconds <= 0:
        return None
    return size_bytes / 1024 / 1024 / seconds


LOGREDUCER_THREAD_ACCUM_RE = re.compile(
    r"finished,\s*total time cost:\s*[0-9.eE+-]+\s*,\s*"
    r"thread accum time:\s*([0-9.eE+-]+)"
)


def logreducer_paper_compression_seconds(stdout_path: Path) -> float:
    """Return LogReducer's paper-aligned sum of compression worker times.

    The FAST'21 evaluation states that four worker threads compress in
    parallel and their total times are summed.  The public implementation
    reports that quantity as ``thread accum time``.  Use the last report in
    the compression log because the program may emit progress before its
    final aggregate.
    """
    text = stdout_path.read_text("utf-8", errors="replace")
    matches = LOGREDUCER_THREAD_ACCUM_RE.findall(text)
    if not matches:
        raise RuntimeError(
            "LogReducer compression output does not contain 'thread accum time'; "
            "cannot compute the paper-aligned throughput"
        )
    seconds = float(matches[-1])
    if not math.isfinite(seconds) or seconds <= 0:
        raise RuntimeError(
            f"LogReducer reported invalid paper-aligned compression time: {seconds!r}"
        )
    return seconds


def compression_ratio(raw_size: int, compressed_size: int) -> float | str:
    if raw_size <= 0 or compressed_size <= 0:
        return ""
    return raw_size / compressed_size


def parse_json_object(stdout_path: Path, stage: str) -> dict[str, Any]:
    """Read the final JSON object emitted by a machine-oriented adapter."""
    try:
        lines = stdout_path.read_text("utf-8", errors="strict").splitlines()
    except (OSError, UnicodeError) as exc:
        raise RuntimeError(f"{stage} output cannot be read as UTF-8 JSON: {stdout_path}") from exc
    for line in reversed(lines):
        if not line.strip():
            continue
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
    raise RuntimeError(f"{stage} output contains no JSON object: {stdout_path}")


def percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * fraction
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def query_latency_metrics(values: list[float]) -> dict[str, float]:
    """Summarize the formal repetitions of one fixed query instance."""
    if not values:
        raise ValueError("Cannot summarize an empty query-latency sample")
    median = statistics.median(values)
    return {
        "query_min_ms": min(values),
        "query_median_ms": median,
        "query_p50_ms": median,
        "query_p95_ms": percentile(values, 0.95),
        "query_mean_ms": statistics.mean(values),
        "query_max_ms": max(values),
        "query_std_ms": statistics.pstdev(values),
    }


def query_result_limit(query_id: str, query_kind: str, top_k: int) -> int | None:
    """Return the formal materialized-result limit for one query.

    Q1 is a full-result keyword query. Point lookup Q2 returns one record,
    Q3 retains the bounded materialization used by the no-match workload, and
    Q6 is a full aggregation/count query.
    """
    if query_id in {"Q1", "Q6"}:
        return None
    if query_kind == "point_lookup":
        return 1
    if query_id in {"Q2", "Q3"}:
        return top_k
    return None


def query_result_semantics(query_id: str, query_kind: str, top_k: int) -> str:
    limit = query_result_limit(query_id, query_kind, top_k)
    if query_id == "Q1":
        return "full-result"
    if query_id == "Q6":
        return "full-count"
    if query_kind == "point_lookup":
        return "point-top-1"
    if limit is not None:
        return f"top-{limit}"
    return "full-result"


def clp_text_reported_latency_ms(
    query_id: str, search_elapsed_ms: float, validation_elapsed_ms: float
) -> float:
    """Keep Q1 Top-K timing at the Kth streamed result boundary.

    Q2 still requires an exact-token filter after CLP's native substring
    search, so that semantic filtering remains part of its measured latency.
    """
    if query_id == "Q2":
        return search_elapsed_ms + validation_elapsed_ms
    return search_elapsed_ms


def total_size(paths: Iterable[Path]) -> int:
    seen: set[Path] = set()
    size = 0
    for path in paths:
        if not path.exists():
            continue
        if path.is_dir():
            members = (member for member in path.rglob("*") if member.is_file())
        else:
            members = [path]
        for member in members:
            resolved = member.resolve()
            if resolved not in seen:
                seen.add(resolved)
                size += member.stat().st_size
    return size


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while block := stream.read(8 * 1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def loggrep_match_count(path: Path) -> int | None:
    """Read the final match count emitted by the LogGrep CLI."""
    matches = re.findall(
        r"SearchTotalEntriesNum:\s*(\d+)",
        path.read_text("utf-8", errors="replace"),
    )
    return int(matches[-1]) if matches else None


LOGGREP_RESULT_BEGIN = "__LOGGREP_RESULT_BEGIN__"
LOGGREP_RESULT_END = "__LOGGREP_RESULT_END__"

CLP_Q4_UNSUPPORTED: dict[str, str] = {
    "Hadoop": "merged source files are not globally timestamp-monotonic",
    "Spark": "merged source files are not globally timestamp-monotonic",
    "HPC": "the native CLP parser does not recognize this embedded epoch layout",
    "HealthApp": "the native CLP parser does not recognize this timestamp layout",
    "Linux": "the source timestamp omits the year",
    "Mac": "the source timestamp omits the year",
    "Android_v1": "the source timestamp omits the year",
    "OpenSSH": "the source timestamp omits the year",
    "Proxifier": "the source timestamp omits the year",
}


def loggrep_materialized_lines(path: Path) -> list[str]:
    """Extract complete log records emitted by the patched native materializer."""
    records: list[str] = []
    collecting = False
    saw_begin = False
    saw_end = False
    for line in path.read_text("utf-8", errors="replace").splitlines():
        if line == LOGGREP_RESULT_BEGIN:
            records = []
            collecting = True
            saw_begin = True
            saw_end = False
            continue
        if line == LOGGREP_RESULT_END and collecting:
            collecting = False
            saw_end = True
            continue
        if collecting:
            records.append(line)
    if not saw_begin or not saw_end:
        raise RuntimeError(f"LogGrep result markers were not found in {path}")
    return records


def frozen_text_line_matches(query_id: str, query: dict[str, Any], line: str) -> bool:
    if query_id in {"Q1", "Q6"}:
        return str(query["keyword"]) in line
    if query_id == "Q2":
        return str(query["token"]) in ANY_TOKEN_RE.findall(line)
    if query_id == "Q3":
        return str(query["needle"]) in line
    raise ValueError(f"Unsupported frozen text query {query_id}")


def text_records_digest(records: list[str]) -> str:
    digest = hashlib.sha256()
    for record in records:
        encoded = record.encode("utf-8", errors="replace")
        digest.update(len(encoded).to_bytes(8, "little"))
        digest.update(encoded)
    return digest.hexdigest()


def clp_binary_messages(path: Path) -> list[str]:
    """Parse CLP clg's native 64-bit binary result framing."""
    messages: list[str] = []
    with path.open("rb") as stream:
        while True:
            raw_length = stream.read(8)
            if not raw_length:
                break
            if len(raw_length) != 8:
                raise RuntimeError(f"Truncated CLP path length in {path}")
            path_length = struct.unpack("<Q", raw_length)[0]
            if path_length > 16 * 1024 * 1024:
                raise RuntimeError(f"Invalid CLP path length {path_length} in {path}")
            if len(stream.read(path_length)) != path_length:
                raise RuntimeError(f"Truncated CLP path in {path}")
            if len(stream.read(8)) != 8:
                raise RuntimeError(f"Truncated CLP timestamp in {path}")
            if len(stream.read(8)) != 8:
                raise RuntimeError(f"Truncated CLP logtype id in {path}")
            raw_message_length = stream.read(8)
            if len(raw_message_length) != 8:
                raise RuntimeError(f"Truncated CLP message length in {path}")
            message_length = struct.unpack("<Q", raw_message_length)[0]
            if message_length > 256 * 1024 * 1024:
                raise RuntimeError(
                    f"Invalid CLP message length {message_length} in {path}"
                )
            raw_message = stream.read(message_length)
            if len(raw_message) != message_length:
                raise RuntimeError(f"Truncated CLP message in {path}")
            messages.append(raw_message.decode("utf-8", errors="replace"))
    return messages


def equal_ignoring_one_final_newline(left: Path, right: Path) -> bool:
    left_size = left.stat().st_size
    right_size = right.stat().st_size
    if abs(left_size - right_size) != 1:
        return False
    shorter, longer = (left, right) if left_size < right_size else (right, left)
    with shorter.open("rb") as short_stream, longer.open("rb") as long_stream:
        while block := short_stream.read(8 * 1024 * 1024):
            if block != long_stream.read(len(block)):
                return False
        return long_stream.read(1) == b"\n" and long_stream.read(1) == b""


COWIC_ESCAPE_HEX = b"0123456789ABCDEF"


def cowic_escape_record(record: bytes) -> bytes:
    escaped = bytearray()
    for value in record:
        if value == ord("%") or value == ord("\\") or value < 0x20 or value >= 0x7F:
            escaped.append(ord("%"))
            escaped.append(COWIC_ESCAPE_HEX[value >> 4])
            escaped.append(COWIC_ESCAPE_HEX[value & 0x0F])
        else:
            escaped.append(value)
    return bytes(escaped)


def cowic_hex_value(value: int) -> int | None:
    if ord("0") <= value <= ord("9"):
        return value - ord("0")
    if ord("A") <= value <= ord("F"):
        return value - ord("A") + 10
    if ord("a") <= value <= ord("f"):
        return value - ord("a") + 10
    return None


def cowic_unescape_record(record: bytes) -> bytes:
    restored = bytearray()
    index = 0
    while index < len(record):
        value = record[index]
        if value == ord("%") and index + 2 < len(record):
            high = cowic_hex_value(record[index + 1])
            low = cowic_hex_value(record[index + 2])
            if high is not None and low is not None:
                restored.append((high << 4) | low)
                index += 3
                continue
        restored.append(value)
        index += 1
    return bytes(restored)


def file_ends_with_newline(path: Path) -> bool:
    if path.stat().st_size == 0:
        return True
    with path.open("rb") as stream:
        stream.seek(-1, os.SEEK_END)
        return stream.read(1) == b"\n"


def jsonl_semantic_equal(left: Path, right: Path) -> tuple[bool, str]:
    with left.open("rb") as left_stream, right.open("rb") as right_stream:
        line_number = 0
        while True:
            left_line = left_stream.readline()
            right_line = right_stream.readline()
            if not left_line and not right_line:
                return True, ""
            line_number += 1
            if not left_line or not right_line:
                return False, f"JSONL line count differs at line {line_number}"
            try:
                left_obj = json.loads(left_line)
                right_obj = json.loads(right_line)
            except json.JSONDecodeError as exc:
                return False, f"JSON decode failed at line {line_number}: {exc}"
            if left_obj != right_obj:
                return False, f"JSON object differs at line {line_number}"


class ExperimentRunner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.root = Path(args.root).resolve()
        self.code_root = Path(args.code_root).resolve() if args.code_root else self.root
        self.suite = Path(__file__).resolve().parent
        self.config = json.loads((self.suite / "experiment_config.json").read_text("utf-8"))
        self.datasets = {item["name"]: item for item in self.config["datasets"]}
        self.methods = {item["name"]: item for item in self.config["methods"]}
        self.defaults = self.config["defaults"]
        self.timeout = args.timeout_seconds or int(self.defaults["stage_timeout_seconds"])
        self.max_input_bytes = (
            int(args.max_input_bytes)
            if args.max_input_bytes is not None
            else int(self.defaults.get("max_input_bytes", 100 * 1024 * 1024))
        )
        self.sample_chunks = int(args.sample_chunks or self.defaults.get("sample_chunks", 16))
        self.sample_seed = int(args.sample_seed if args.sample_seed is not None else self.defaults.get("sample_seed", 20260707))
        stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
        self.run_dir = (
            Path(args.resume).resolve()
            if args.resume
            else self.root / "experiment_results" / f"run-{stamp}"
        )
        self.work_root = self.run_dir / "work"
        self.logs_root = self.run_dir / "logs"
        self.cache_root = self.root / "experiment_results" / "_input_cache"
        self.pbc_training_cache = (
            self.root / "experiment_results" / "_pbc_training_cache"
        )
        self.logzip_template_cache = (
            self.root / "experiment_results" / "_logzip_template_cache"
        )
        self.logreducer_template_cache = (
            self.root / "experiment_results" / "_logreducer_template_cache"
        )
        self.logshrink_template_cache = (
            self.root / "experiment_results" / "_logshrink_template_cache"
        )
        self.logcrisp_model_cache = (
            self.root / "experiment_results" / "_logcrisp_model_cache"
        )
        self.query_cache = self.run_dir / "_query_cache"
        self.results_path = self.run_dir / "results.csv"
        self.repetitions_path = self.run_dir / "repetitions.csv"
        self.events_path = self.run_dir / "events.jsonl"
        self.exceptions_path = self.run_dir / "exceptions.jsonl"
        self.plan_path = self.run_dir / "plan.json"
        self.summary_path = self.run_dir / "summary.json"
        self.query_instances_path = self.run_dir / "query_instances.json"
        self.pid = os.getpid()
        self.process_tag = f"pid-{self.pid}"
        self.lock_path = self.run_dir / ".runner.lock"
        self.lock_stream: Any | None = None
        self.completed: set[str] = set()
        self.completed_repetitions: dict[str, dict[str, Any]] = {}
        self.build_attempted: dict[str, tuple[bool, str]] = {}
        self.input_meta: dict[Path, tuple[int, int]] = {}
        self.max_line_lengths: dict[Path, int] = {}
        self.sample_sources_size: dict[Path, int] = {}
        self.file_sha256: dict[tuple[Path, int, int], str] = {}
        self.exported_dataset_meta: dict[str, dict[str, Any]] = {}
        self.artifact_policy = args.artifact_policy
        self.case_rules: list[dict[str, Any]] = []
        if args.case_file:
            case_payload = json.loads(Path(args.case_file).read_text("utf-8"))
            rules = case_payload.get("rules") if isinstance(case_payload, dict) else case_payload
            if not isinstance(rules, list) or not all(isinstance(rule, dict) for rule in rules):
                raise ValueError(
                    "--case-file must contain a JSON array of selector objects "
                    "or {\"rules\": [...]}"
                )
            self.case_rules = rules
        self.interrupted = False
        self.query_instances: dict[str, Any] = {"version": 1, "datasets": {}}
        if self.query_instances_path.is_file():
            loaded_instances = json.loads(self.query_instances_path.read_text("utf-8"))
            if (
                not isinstance(loaded_instances, dict)
                or loaded_instances.get("version") != 1
                or not isinstance(loaded_instances.get("datasets"), dict)
            ):
                raise ValueError(
                    f"Invalid frozen query manifest: {self.query_instances_path}"
                )
            self.query_instances = loaded_instances
        manifest_path = self.root / "sampled_datasets_manifest.json"
        self.using_preexported_datasets = manifest_path.exists()
        if manifest_path.exists():
            try:
                exported = json.loads(manifest_path.read_text("utf-8"))
                self.exported_dataset_meta = {
                    item["dataset"]: item
                    for item in exported
                    if isinstance(item, dict) and item.get("dataset") and "missing" not in item
                }
            except (OSError, json.JSONDecodeError):
                self.exported_dataset_meta = {}

    def emit(self, event: str, **payload: Any) -> None:
        record = {"time": utc_now(), "event": event, **payload}
        with self.events_path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
        print(f"[{record['time']}] {event}: {payload.get('case_id', payload.get('message', ''))}", flush=True)

    def record_exception(self, case: dict[str, Any], exc: BaseException, stage: str = "") -> None:
        record = {
            "time": utc_now(),
            "case": case,
            "stage": stage,
            "type": type(exc).__name__,
            "message": str(exc),
            "traceback": traceback.format_exc(),
        }
        with self.exceptions_path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")

    def record_issue(self, case: dict[str, Any], issue_type: str, message: str, stage: str) -> None:
        record = {
            "time": utc_now(),
            "case": case,
            "stage": stage,
            "type": issue_type,
            "message": message,
            "traceback": "",
        }
        with self.exceptions_path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")

    def append_result(self, row: dict[str, Any]) -> None:
        normalized = {field: row.get(field, "") for field in RESULT_FIELDS}
        for attempt in range(121):
            try:
                exists = self.results_path.exists() and self.results_path.stat().st_size > 0
                with self.results_path.open("a", newline="", encoding="utf-8-sig") as stream:
                    writer = csv.DictWriter(stream, fieldnames=RESULT_FIELDS)
                    if not exists:
                        writer.writeheader()
                    writer.writerow(normalized)
                return
            except PermissionError as exc:
                if attempt >= 120:
                    raise PermissionError(
                        f"无法写入 {self.results_path}；请关闭正在打开该 CSV 的 Excel/WPS 后恢复运行"
                    ) from exc
                if attempt == 0 or (attempt + 1) % 12 == 0:
                    print(
                        f"results.csv 正被 Excel/WPS 占用；等待关闭后重试 "
                        f"({attempt + 1}/120)...",
                        file=sys.stderr,
                        flush=True,
                    )
                time.sleep(5)

    def append_repetition(self, schedule: dict[str, Any], row: dict[str, Any]) -> None:
        payload = {
            "original_case_id": schedule["original_case_id"],
            "phase": schedule["phase"],
            "repetition": schedule["repetition"],
            "order_index": schedule["order_index"],
            "schedule_id": schedule["schedule_id"],
            **row,
        }
        normalized = {field: payload.get(field, "") for field in REPETITION_FIELDS}
        exists = self.repetitions_path.exists() and self.repetitions_path.stat().st_size > 0
        with self.repetitions_path.open("a", newline="", encoding="utf-8-sig") as stream:
            writer = csv.DictWriter(stream, fieldnames=REPETITION_FIELDS)
            if not exists:
                writer.writeheader()
            writer.writerow(normalized)
        self.completed_repetitions[str(schedule["schedule_id"])] = payload

    def load_completed(self) -> None:
        if self.results_path.exists():
            with self.results_path.open(
                "r", encoding="utf-8-sig", newline=""
            ) as stream:
                for row in csv.DictReader(stream):
                    if row.get("case_id"):
                        self.completed.add(row["case_id"])
        if self.repetitions_path.exists():
            with self.repetitions_path.open(
                "r", encoding="utf-8-sig", newline=""
            ) as stream:
                for row in csv.DictReader(stream):
                    if row.get("schedule_id"):
                        self.completed_repetitions[row["schedule_id"]] = row

    def make_case_id(self, case: dict[str, Any]) -> str:
        parts = [
            case["experiment"],
            case["method"],
            case["dataset"],
            case.get("query_id", ""),
            case.get("parameter", ""),
            case.get("parameter_value", ""),
        ]
        return "__".join(slug(part) for part in parts)

    def case_selected_by_rules(self, case: dict[str, Any]) -> bool:
        if not self.case_rules:
            return True
        aliases = {
            "experiment": ("experiment", "experiments"),
            "method": ("method", "methods"),
            "dataset": ("dataset", "datasets"),
            "query_id": ("query_id", "query_ids"),
            "parameter": ("parameter", "parameters"),
            "parameter_value": ("parameter_value", "parameter_values"),
        }
        for rule in self.case_rules:
            matches = True
            for field, keys in aliases.items():
                key = next((candidate for candidate in keys if candidate in rule), None)
                if key is None:
                    continue
                expected = rule[key]
                accepted = expected if isinstance(expected, list) else [expected]
                if case.get(field, "") not in accepted:
                    matches = False
                    break
            if matches:
                return True
        return False

    def plan(self) -> list[dict[str, Any]]:
        selected_experiments = {x.strip() for x in self.args.experiments.split(",") if x.strip()}
        selected_methods = (
            {x.strip() for x in self.args.methods.split(",") if x.strip()}
            if self.args.methods
            else set(self.methods)
        )
        selected_query_methods = (
            {x.strip() for x in self.args.query_methods.split(",") if x.strip()}
            if self.args.query_methods
            else set(selected_methods)
        )
        selected_datasets = (
            {x.strip() for x in self.args.datasets.split(",") if x.strip()}
            if self.args.datasets
            else set(self.datasets)
        )
        unknown_methods = (selected_methods | selected_query_methods) - set(self.methods)
        unknown_datasets = selected_datasets - set(self.datasets)
        configured_query_datasets = set(self.config.get("query_datasets", self.datasets))
        unknown_query_datasets = configured_query_datasets - set(self.datasets)
        if unknown_query_datasets:
            raise ValueError(
                "Query configuration references unknown datasets: "
                f"{sorted(unknown_query_datasets)}"
            )
        selected_query_datasets = selected_datasets & configured_query_datasets
        if unknown_methods:
            raise ValueError(f"未知方法: {sorted(unknown_methods)}")
        if unknown_datasets:
            raise ValueError(f"未知数据集: {sorted(unknown_datasets)}")
        if self.args.smoke_test:
            selected_experiments = {"main"}
            selected_datasets = {"Apache"}
            selected_methods &= {
                name for name, method in self.methods.items() if method["adapter"] != "unavailable"
            }

        cases: list[dict[str, Any]] = []
        if "main" in selected_experiments:
            for method in self.methods:
                if method not in selected_methods:
                    continue
                for dataset in self.datasets:
                    if dataset in selected_datasets:
                        case = {"experiment": "main", "method": method, "dataset": dataset}
                        cases.append(case)

        if "sensitivity" in selected_experiments:
            # The workbook defines one runner-controlled external parameter for
            # batch methods and one for streaming methods.  Keep every designed
            # cell in the plan; incompatible method/format pairs are recorded as
            # SKIPPED_UNSUPPORTED so the BT/BJ/ST/SJ result tables remain auditable.
            for design in self.config["sensitivity"]["designs"]:
                parameter = design["parameter"]
                values = design["values"]
                for method_name in design["methods"]:
                    if method_name not in self.methods:
                        raise ValueError(
                            f"Sensitivity design references unknown method: {method_name}"
                        )
                    if method_name not in selected_methods:
                        continue
                    for dataset_spec in design["datasets"]:
                        dataset = dataset_spec["name"]
                        if dataset not in selected_datasets:
                            continue
                        prefix = dataset_spec["condition_prefix"]
                        for index, value in enumerate(values, start=1):
                            cases.append(
                                {
                                    "experiment": "sensitivity",
                                    "method": method_name,
                                    "dataset": dataset,
                                    "parameter": parameter,
                                    "parameter_value": value,
                                    "parameter_condition": f"{prefix}{index}",
                                }
                            )

        if "query" in selected_experiments:
            for method_name, method in self.methods.items():
                if method_name not in selected_query_methods or not method.get("query_capable"):
                    continue
                for dataset in self.datasets:
                    if dataset not in selected_query_datasets:
                        continue
                    for query in self.config["queries"]:
                        case = {
                            "experiment": "query",
                            "method": method_name,
                            "dataset": dataset,
                            "query_id": query["id"],
                        }
                        if self.args.include_unsupported or self.static_case_supported(case):
                            cases.append(case)

        for case in cases:
            case["case_id"] = self.make_case_id(case)
        return [case for case in cases if self.case_selected_by_rules(case)]

    def static_case_supported(self, case: dict[str, Any]) -> bool:
        method = self.methods[case["method"]]
        if method.get("adapter") == "unavailable":
            return False
        dataset = case["dataset"]
        if dataset in method.get("unsupported_datasets", []):
            return False
        dataset_group = self.datasets[dataset].get("group", "")
        if method["adapter"] == "pbc" and dataset_group == "JSON":
            allowed = {"JSON"}
        elif "input_groups" in method:
            allowed = set(method["input_groups"])
        elif method["adapter"] in {
            "logarchive",
            "logzip",
            "logreducer",
            "logblock",
            "elise",
            "logshrink",
            "denum",
            "cowic",
            "clp",
            "clp_json",
            "clp_loglib",
            "loggrep",
            "logcrisp",
            "logcloud",
            "loglite",
            "pbc",
        }:
            allowed = {"Text/半结构化"}
        else:
            allowed = set()
        if allowed and dataset_group not in allowed:
            return False
        if case["experiment"] == "query":
            if case["query_id"] not in method.get(
                "query_ids", [item["id"] for item in self.config["queries"]]
            ):
                return False
        return True

    def acquire_run_lock(self) -> None:
        self.run_dir.mkdir(parents=True, exist_ok=True)
        stream = self.lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            stream.seek(0)
            owner = stream.read().strip() or "unknown owner"
            stream.close()
            raise RuntimeError(
                f"Run directory is already active: {self.run_dir}. Lock owner: {owner}"
            ) from exc

        owner = {
            "pid": self.pid,
            "started_at": utc_now(),
            "run_dir": str(self.run_dir),
            "command": sys.argv,
        }
        stream.seek(0)
        stream.truncate()
        stream.write(json.dumps(owner, ensure_ascii=False, default=str) + "\n")
        stream.flush()
        os.fsync(stream.fileno())
        self.lock_stream = stream

    def release_run_lock(self) -> None:
        if self.lock_stream is None:
            return
        try:
            fcntl.flock(self.lock_stream.fileno(), fcntl.LOCK_UN)
        finally:
            self.lock_stream.close()
            self.lock_stream = None

    def temporary_path(self, destination: Path) -> Path:
        return destination.with_name(f".{destination.name}.{self.process_tag}.tmp")

    def prepare_run(self, cases: list[dict[str, Any]]) -> None:
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.work_root.mkdir(exist_ok=True)
        self.logs_root.mkdir(exist_ok=True)
        self.cache_root.mkdir(parents=True, exist_ok=True)
        self.query_cache.mkdir(exist_ok=True)
        self.plan_path.write_text(
            json.dumps(
                {
                    "created_at": utc_now(),
                    "root": str(self.root),
                    "code_root": str(self.code_root),
                    "config": self.config,
                    "main_repetition_protocol": {
                        "warmups": int(getattr(self.args, "main_warmups", 1)),
                        "timed_repetitions": int(
                            getattr(self.args, "main_repetitions", 5)
                        ),
                        "order_seed": int(
                            getattr(self.args, "main_order_seed", 20260811)
                        ),
                        "paired_loglite_order": bool(
                            getattr(self.args, "paired_loglite_order", False)
                        ),
                    },
                    "cases": cases,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        self.load_completed()

    def frozen_query_instance(
        self, case: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        dataset = case["dataset"]
        dataset_instances = self.query_instances["datasets"].get(dataset)
        current_hash = sha256_file(input_file)
        if dataset_instances is None:
            dataset_instances = generate_dataset_instances(
                input_file,
                dataset,
                self.datasets[dataset]["format"],
            )
            self.query_instances["datasets"][dataset] = dataset_instances
            temporary = self.temporary_path(self.query_instances_path)
            temporary.write_text(
                json.dumps(self.query_instances, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            temporary.replace(self.query_instances_path)
        elif dataset_instances.get("input_sha256") != current_hash:
            raise RuntimeError(
                f"Frozen query instances for {dataset} were generated from a different "
                f"effective input; expected {dataset_instances.get('input_sha256')}, "
                f"observed {current_hash}"
            )

        query_id = case["query_id"]
        query = dataset_instances["queries"].get(query_id)
        if not isinstance(query, dict):
            raise Unsupported(f"No frozen query instance for {dataset}/{query_id}")
        if dataset == "Windows" and query_id == "Q2":
            raise Unsupported(
                "Windows/Q2 is excluded because CLP returns multiline events while "
                "the other text backends return physical lines; a common complete-"
                "record point-query baseline is unavailable"
            )
        if not query.get("supported"):
            raise Unsupported(
                f"{dataset}/{query_id} is unsupported: "
                f"{query.get('reason', 'unspecified reason')}"
            )
        payload = instance_payload(dataset_instances, query_id)
        spec_path = work / "query_instance.json"
        spec_path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        case["_query_instance"] = payload
        case["_query_spec_path"] = str(spec_path)
        return payload

    @staticmethod
    def query_instance(case: dict[str, Any]) -> dict[str, Any]:
        instance = case.get("_query_instance")
        if not isinstance(instance, dict):
            raise RuntimeError("Frozen query instance was not attached to the case")
        return instance

    @staticmethod
    def query_spec_path(case: dict[str, Any]) -> Path:
        path = case.get("_query_spec_path")
        if not path:
            raise RuntimeError("Frozen query instance path was not attached to the case")
        return Path(path)

    def dataset_file(self, dataset_name: str, sample_limit: int | None = None) -> Path:
        spec = self.datasets[dataset_name]
        if "file" in spec:
            path = self.root / spec["file"]
            if not path.is_file():
                raise MissingDataset(f"数据集文件不存在: {path}")
            return path

        matches = sorted(path for path in self.root.glob(spec["glob"]) if path.is_file())
        if not matches:
            raise MissingDataset(f"数据集 glob 无匹配: {spec['glob']}")
        total = sum(path.stat().st_size for path in matches)
        if sample_limit and sample_limit > 0 and total > sample_limit:
            return self.random_sample_paths(matches, sample_limit, dataset_name)
        cache = self.cache_root / f"{slug(dataset_name)}.log"
        manifest = self.cache_root / f"{slug(dataset_name)}.manifest.json"
        signature = [
            {"path": str(path.relative_to(self.root)), "size": path.stat().st_size, "mtime_ns": path.stat().st_mtime_ns}
            for path in matches
        ]
        if cache.exists() and manifest.exists():
            try:
                if json.loads(manifest.read_text("utf-8")) == signature:
                    return cache
            except (OSError, json.JSONDecodeError):
                pass
        temp = self.temporary_path(cache)
        with temp.open("wb") as output:
            for path in matches:
                with path.open("rb") as source:
                    shutil.copyfileobj(source, output, length=8 * 1024 * 1024)
                if path.stat().st_size and not self.file_ends_with_newline(path):
                    output.write(b"\n")
        temp.replace(cache)
        manifest_temp = self.temporary_path(manifest)
        manifest_temp.write_text(json.dumps(signature, ensure_ascii=False, indent=2), "utf-8")
        manifest_temp.replace(manifest)
        return cache

    @staticmethod
    def file_ends_with_newline(path: Path) -> bool:
        if path.stat().st_size == 0:
            return True
        with path.open("rb") as stream:
            stream.seek(-1, os.SEEK_END)
            return stream.read(1) == b"\n"

    def prefix_file(
        self,
        source: Path,
        limit: int,
        label: str,
        allowed_shortfall: int = 0,
    ) -> Path:
        source_size = source.stat().st_size
        if source_size < limit:
            if limit - source_size <= allowed_shortfall:
                return source
            raise Unsupported(
                f"{source.name} 只有 {source_size} 字节，小于数据规模实验要求的 {limit} 字节"
            )
        destination = self.cache_root / "scales" / f"{slug(label)}-{limit}.log"
        if destination.exists() and 0 < destination.stat().st_size <= limit:
            return destination
        destination.parent.mkdir(parents=True, exist_ok=True)
        temp = self.temporary_path(destination)
        written = 0
        with source.open("rb") as input_stream, temp.open("wb") as output:
            while written < limit:
                line = input_stream.readline()
                if not line or written + len(line) > limit:
                    break
                output.write(line)
                written += len(line)
        if written == 0:
            raise Unsupported("无法生成按完整行截取的数据规模样本")
        temp.replace(destination)
        return destination

    def smoke_file(self, source: Path, dataset: str) -> Path:
        limit = min(source.stat().st_size, 5 * 1024 * 1024)
        if source.stat().st_size <= limit:
            return source
        return self.prefix_file(source, limit, f"smoke-{dataset}")

    def stable_sample_seed(self, label: str) -> int:
        digest = hashlib.blake2b(label.encode("utf-8"), digest_size=4).digest()
        return self.sample_seed + int.from_bytes(digest, "big")

    def random_sample_paths(self, sources: list[Path], limit: int, label: str) -> Path:
        destination = self.cache_root / "samples" / f"{slug(label)}-{limit}-seed{self.sample_seed}.log"
        manifest = destination.with_suffix(".manifest.json")
        signature = {
            "limit": limit,
            "seed": self.sample_seed,
            "chunks": self.sample_chunks,
            "sources": [
                {
                    "path": str(path.relative_to(self.root)) if path.is_relative_to(self.root) else str(path),
                    "size": path.stat().st_size,
                    "mtime_ns": path.stat().st_mtime_ns,
                }
                for path in sources
            ],
        }
        if destination.exists() and manifest.exists():
            try:
                if json.loads(manifest.read_text("utf-8")) == signature and destination.stat().st_size <= limit:
                    self.sample_sources_size[destination.resolve()] = sum(item["size"] for item in signature["sources"])
                    return destination
            except (OSError, json.JSONDecodeError):
                pass

        destination.parent.mkdir(parents=True, exist_ok=True)
        weighted = [(path, path.stat().st_size) for path in sources if path.stat().st_size > 0]
        total = sum(size for _, size in weighted)
        if total <= 0:
            raise Unsupported("输入数据为空，无法采样")

        rng = random.Random(self.stable_sample_seed(label))
        chunks = max(1, self.sample_chunks)
        chunk_budget = max(1, limit // chunks)
        plans: list[tuple[str, int, Path]] = []
        for _ in range(chunks * 3):
            pick = rng.randrange(total)
            cumulative = 0
            chosen = weighted[-1][0]
            chosen_size = weighted[-1][1]
            for path, size in weighted:
                cumulative += size
                if pick < cumulative:
                    chosen = path
                    chosen_size = size
                    break
            start = rng.randrange(chosen_size) if chosen_size > 1 else 0
            plans.append((str(chosen), start, chosen))
        plans.sort(key=lambda item: (item[0], item[1]))

        temp = self.temporary_path(destination)
        written = 0
        with temp.open("wb") as output:
            for _, start, source in plans:
                if written >= limit:
                    break
                budget = min(chunk_budget, limit - written)
                chunk_written = 0
                with source.open("rb") as input_stream:
                    if start > 0:
                        input_stream.seek(start)
                        input_stream.readline()
                    while written < limit and chunk_written < budget:
                        line = input_stream.readline()
                        if not line:
                            break
                        if len(line) > limit - written:
                            break
                        output.write(line)
                        written += len(line)
                        chunk_written += len(line)
                        if line and not line.endswith(b"\n") and written < limit:
                            output.write(b"\n")
                            written += 1
                            chunk_written += 1

        if written == 0:
            raise Unsupported("随机采样没有得到完整日志行，请降低采样块数或检查输入文件格式")
        temp.replace(destination)
        manifest_temp = self.temporary_path(manifest)
        manifest_temp.write_text(json.dumps(signature, ensure_ascii=False, indent=2), "utf-8")
        manifest_temp.replace(manifest)
        self.sample_sources_size[destination.resolve()] = total
        return destination

    def sampled_input_file(self, source: Path, dataset: str) -> Path:
        if self.max_input_bytes <= 0 or source.stat().st_size <= self.max_input_bytes:
            return source
        return self.random_sample_paths([source], self.max_input_bytes, dataset)

    @staticmethod
    def split_json_string_newlines(record: bytes) -> tuple[bytes, int]:
        """Turn JSON string newline escapes into PBC record boundaries.

        A JSON string newline is encoded as ``\n`` (or ``\r\n``) in a JSONL
        file.  A literal backslash followed by ``n`` is encoded as ``\\n`` and
        must remain untouched.  This scanner tracks JSON string/escape state so
        the two cases are not confused.
        """
        output = bytearray()
        in_string = False
        split_count = 0
        index = 0
        while index < len(record):
            current = record[index]
            if current == 0x22:  # '"'
                in_string = not in_string
                output.append(current)
                index += 1
                continue
            if in_string and current == 0x5C:  # '\\'
                if index + 1 >= len(record):
                    raise ValueError("dangling JSON escape")
                escaped = record[index + 1]
                if (
                    escaped == 0x72  # r
                    and index + 3 < len(record)
                    and record[index + 2] == 0x5C
                    and record[index + 3] == 0x6E  # n
                ):
                    output.append(0x0A)
                    split_count += 1
                    index += 4
                    continue
                if escaped == 0x6E:  # n
                    output.append(0x0A)
                    split_count += 1
                    index += 2
                    continue
                output.extend(record[index : index + 2])
                index += 2
                continue
            output.append(current)
            index += 1
        if in_string:
            raise ValueError("unterminated JSON string")
        return bytes(output), split_count

    def pbc_json_reline_input(
        self,
        source: Path,
        dataset: str,
    ) -> tuple[Path, dict[str, Any]]:
        transform_name = "split_json_string_newlines_v1"
        source_stat = source.stat()
        signature = {
            "transform": transform_name,
            "source": str(source.resolve()),
            "source_size": source_stat.st_size,
            "source_mtime_ns": source_stat.st_mtime_ns,
        }
        signature_bytes = json.dumps(
            signature, ensure_ascii=True, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        cache_key = hashlib.blake2b(signature_bytes, digest_size=8).hexdigest()
        cache = self.cache_root / "input-transforms" / transform_name
        destination = cache / f"{slug(dataset)}-{cache_key}.log"
        manifest = cache / f"{slug(dataset)}-{cache_key}.manifest.json"
        if destination.is_file() and manifest.is_file():
            try:
                metadata = json.loads(manifest.read_text("utf-8"))
                if (
                    metadata.get("signature") == signature
                    and destination.stat().st_size == metadata.get("effective_size_bytes")
                ):
                    return destination, metadata
            except (OSError, json.JSONDecodeError):
                pass

        cache.mkdir(parents=True, exist_ok=True)
        temporary = self.temporary_path(destination)
        source_records = 0
        effective_records = 0
        split_count = 0
        maximum_record_size = 0
        started = time.perf_counter()
        with source.open("rb") as input_stream, temporary.open("wb") as output:
            for line_number, line in enumerate(input_stream, start=1):
                source_records += 1
                if line.endswith(b"\r\n"):
                    record, ending = line[:-2], b"\r\n"
                elif line.endswith(b"\n"):
                    record, ending = line[:-1], b"\n"
                else:
                    record, ending = line, b""
                try:
                    transformed, added_records = self.split_json_string_newlines(record)
                except ValueError as exc:
                    raise Unsupported(
                        f"{dataset} is not valid one-record-per-line JSON at physical line "
                        f"{line_number}: {exc}"
                    ) from exc
                output.write(transformed)
                output.write(ending)
                split_count += added_records
                effective_records += 1 + added_records
                for fragment in transformed.split(b"\n"):
                    maximum_record_size = max(maximum_record_size, len(fragment.rstrip(b"\r")))
        temporary.replace(destination)
        effective_size = destination.stat().st_size
        metadata = {
            "signature": signature,
            "transform": transform_name,
            "source_size_bytes": source_stat.st_size,
            "effective_size_bytes": effective_size,
            "removed_bytes": source_stat.st_size - effective_size,
            "source_records": source_records,
            "effective_records": effective_records,
            "embedded_newline_splits": split_count,
            "maximum_effective_record_size": maximum_record_size,
            "source_sha256": sha256_file(source),
            "effective_sha256": sha256_file(destination),
            "transform_time_s": time.perf_counter() - started,
        }
        manifest_temp = self.temporary_path(manifest)
        manifest_temp.write_text(
            json.dumps(metadata, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        manifest_temp.replace(manifest)
        return destination, metadata

    def prepare_method_input(
        self,
        case: dict[str, Any],
        method: dict[str, Any],
        input_file: Path,
    ) -> tuple[Path, dict[str, Any]]:
        dataset_spec = self.datasets[case["dataset"]]
        if method["adapter"] != "pbc" or dataset_spec.get("format") != "json":
            return input_file, {}
        transform = dataset_spec.get("pbc_record_transform")
        if transform != "split_json_string_newlines_v1":
            raise Unsupported(
                f"PBC JSON input {case['dataset']} has no validated embedded-newline "
                "record transform"
            )
        if case["experiment"] == "query":
            # JSON query instances use complete JSON objects and typed field paths.
            # Re-lining embedded string newlines would turn one object into multiple
            # invalid JSON records, so PBC and the comparison backends query the same
            # original JSONL input. The author-described re-line transform remains the
            # compression-experiment policy.
            return input_file, {}
        return self.pbc_json_reline_input(input_file, case["dataset"])

    def sample_metrics(self, source: Path, input_file: Path, dataset: str = "") -> dict[str, Any]:
        input_resolved = input_file.resolve()
        exported = self.exported_dataset_meta.get(dataset, {})
        if exported.get("sampled") or exported.get("sanitized"):
            sanitization = str(exported.get("sanitization", ""))
            if exported.get("sampled") and exported.get("sanitized"):
                sample_method = f"preexported_random_line_chunks+sanitized_{sanitization}"
            elif exported.get("sampled"):
                sample_method = "preexported_random_line_chunks"
            else:
                sample_method = f"sanitized_{sanitization}"
            return {
                "input_path": str(input_file),
                "source_size_bytes": exported.get("original_size_bytes", source.stat().st_size),
                "sampled": bool(exported.get("sampled")),
                "sample_method": sample_method,
                "sample_seed": exported.get("sample_seed", ""),
                "input_transform": exported.get("sanitization", ""),
                "input_transform_removed_bytes": exported.get("removed_bytes", ""),
                "input_transform_removed_records": exported.get("removed_records", ""),
                "source_sha256": exported.get("source_sha256", ""),
                "effective_input_sha256": exported.get("effective_sha256", ""),
            }
        sampled = source.resolve() != input_resolved or input_resolved in self.sample_sources_size
        return {
            "input_path": str(input_file),
            "source_size_bytes": self.sample_sources_size.get(input_resolved, source.stat().st_size),
            "sampled": sampled,
            "sample_method": "random_line_chunks" if sampled else "none",
            "sample_seed": self.sample_seed if sampled else "",
            "input_transform": "",
            "input_transform_removed_bytes": "",
            "input_transform_removed_records": "",
            "source_sha256": "",
            "effective_input_sha256": "",
        }

    def metadata(self, path: Path) -> tuple[int, int]:
        resolved = path.resolve()
        if resolved not in self.input_meta:
            size = path.stat().st_size
            proc = subprocess.run(
                ["wc", "-l", str(path)],
                text=True,
                capture_output=True,
                check=True,
            )
            self.input_meta[resolved] = (size, int(proc.stdout.split()[0]))
        return self.input_meta[resolved]

    def max_line_length(self, path: Path) -> int:
        resolved = path.resolve()
        if resolved not in self.max_line_lengths:
            maximum = 0
            with path.open("rb") as stream:
                for line in stream:
                    maximum = max(maximum, len(line.rstrip(b"\n\r")))
            self.max_line_lengths[resolved] = maximum
        return self.max_line_lengths[resolved]

    @staticmethod
    def file_contains_nul(path: Path) -> bool:
        with path.open("rb") as stream:
            while block := stream.read(8 * 1024 * 1024):
                if b"\0" in block:
                    return True
        return False

    def stage_dir(self, case: dict[str, Any]) -> Path:
        directory = self.work_root / f"{case['case_id']}.{self.process_tag}"
        directory.mkdir(parents=True, exist_ok=True)
        return directory

    @staticmethod
    def ascii_stage_root() -> Path:
        configured = os.environ.get("LOG_COMPRESSION_ASCII_TMP_ROOT", "").strip()
        if configured:
            return Path(configured).expanduser()
        user_id = str(os.getuid()) if hasattr(os, "getuid") else str(os.getpid())
        return Path("/tmp") / f"log-compression-runner-{user_id}"

    def ascii_stage_dir(self, case: dict[str, Any]) -> Path:
        root = self.ascii_stage_root()
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory = root / f"{case['case_id']}-{os.getpid()}"
        if directory.exists():
            shutil.rmtree(directory)
        directory.mkdir(parents=True, exist_ok=True)
        return directory

    def parse_peak_rss(self, path: Path) -> int | None:
        if not path.exists():
            return None
        for line in path.read_text("utf-8", errors="replace").splitlines():
            if "Maximum resident set size (kbytes)" in line:
                try:
                    return int(line.rsplit(":", 1)[1].strip())
                except ValueError:
                    return None
        return None

    def run_command(
        self,
        case: dict[str, Any],
        stage: str,
        command: str,
        cwd: Path,
        timeout: int | None = None,
        measure: bool = True,
    ) -> StageResult:
        log_prefix = self.logs_root / f"{case['case_id']}.{self.process_tag}"
        stdout_path = log_prefix.with_name(log_prefix.name + f".{slug(stage)}.stdout.log")
        stderr_path = log_prefix.with_name(log_prefix.name + f".{slug(stage)}.stderr.log")
        resource_path = log_prefix.with_name(log_prefix.name + f".{slug(stage)}.resource.log")
        timeout = timeout or self.timeout
        argv = ["bash", "-lc", command]
        if measure and Path("/usr/bin/time").exists():
            argv = ["/usr/bin/time", "-v", "-o", str(resource_path), *argv]
        self.emit("stage_start", case_id=case["case_id"], stage=stage, command=command)
        start = time.perf_counter()
        with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
            process = subprocess.Popen(
                argv,
                cwd=cwd,
                stdout=stdout,
                stderr=stderr,
                start_new_session=True,
            )
            timed_out = False
            try:
                returncode = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                timed_out = True
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
                returncode = 124
        elapsed = time.perf_counter() - start
        result = StageResult(
            name=stage,
            returncode=returncode,
            elapsed_s=elapsed,
            peak_rss_kib=self.parse_peak_rss(resource_path),
            stdout_path=stdout_path,
            stderr_path=stderr_path,
            timed_out=timed_out,
        )
        self.emit(
            "stage_finish",
            case_id=case["case_id"],
            stage=stage,
            returncode=returncode,
            elapsed_s=round(elapsed, 6),
            timed_out=timed_out,
        )
        if returncode != 0:
            tail = stderr_path.read_text("utf-8", errors="replace")[-3000:]
            if timed_out:
                raise TimeoutError(f"{stage} 超过 {timeout}s；stderr 尾部: {tail}")
            raise RuntimeError(f"{stage} 返回 {returncode}；stderr 尾部: {tail}")
        return result

    @staticmethod
    def _read_topk_chunk(fd: int, deadline: float, max_bytes: int) -> bytes:
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            raise subprocess.TimeoutExpired("streaming Top-K query", 0)
        readable, _, _ = select.select([fd], [], [], remaining)
        if not readable:
            raise subprocess.TimeoutExpired("streaming Top-K query", remaining)
        return os.read(fd, max_bytes)

    @classmethod
    def _read_topk_exact(
        cls, fd: int, size: int, deadline: float, field: str
    ) -> bytes | None:
        payload = bytearray()
        while len(payload) < size:
            chunk = cls._read_topk_chunk(fd, deadline, size - len(payload))
            if not chunk:
                if not payload:
                    return None
                raise RuntimeError(f"Truncated CLP binary {field}")
            payload.extend(chunk)
        return bytes(payload)

    @staticmethod
    def _terminate_topk_process(process: subprocess.Popen[bytes]) -> None:
        if process.poll() is not None:
            return
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()

    def run_command_topk(
        self,
        case: dict[str, Any],
        stage: str,
        command: str,
        cwd: Path,
        top_k: int,
        record_format: str,
        timeout: int | None = None,
    ) -> StageResult:
        """Measure time until K complete streamed records have been received.

        The child is terminated as soon as the Kth complete record is copied to
        the result log. If the query naturally returns fewer than K records, it
        must exit successfully and the complete smaller result is retained.
        """
        if top_k <= 0:
            raise ValueError("top_k must be positive")
        if record_format not in {"lines", "clp-binary"}:
            raise ValueError(f"Unsupported Top-K record format: {record_format}")

        log_prefix = self.logs_root / f"{case['case_id']}.{self.process_tag}"
        stdout_path = log_prefix.with_name(log_prefix.name + f".{slug(stage)}.stdout.log")
        stderr_path = log_prefix.with_name(log_prefix.name + f".{slug(stage)}.stderr.log")
        timeout = timeout or self.timeout
        self.emit("stage_start", case_id=case["case_id"], stage=stage, command=command)
        start = time.perf_counter()
        deadline = start + timeout
        reached_limit = False
        record_count = 0
        timed_out = False

        with stdout_path.open("wb") as output, stderr_path.open("wb") as stderr:
            process = subprocess.Popen(
                ["bash", "-lc", command],
                cwd=cwd,
                stdout=subprocess.PIPE,
                stderr=stderr,
                start_new_session=True,
                bufsize=0,
            )
            assert process.stdout is not None
            fd = process.stdout.fileno()
            try:
                if record_format == "lines":
                    pending = bytearray()
                    eof = False
                    while record_count < top_k and not eof:
                        chunk = self._read_topk_chunk(fd, deadline, 64 * 1024)
                        if not chunk:
                            eof = True
                        else:
                            pending.extend(chunk)
                        while b"\n" in pending and record_count < top_k:
                            line, _, remainder = pending.partition(b"\n")
                            pending = bytearray(remainder)
                            output.write(line + b"\n")
                            if line.strip():
                                record_count += 1
                    if eof and pending and record_count < top_k:
                        output.write(pending)
                        if pending.strip():
                            record_count += 1
                else:
                    while record_count < top_k:
                        raw_path_length = self._read_topk_exact(
                            fd, 8, deadline, "path length"
                        )
                        if raw_path_length is None:
                            break
                        path_length = struct.unpack("<Q", raw_path_length)[0]
                        if path_length > 16 * 1024 * 1024:
                            raise RuntimeError(
                                f"Invalid CLP binary path length {path_length}"
                            )
                        raw_path = self._read_topk_exact(
                            fd, path_length, deadline, "path"
                        )
                        raw_timestamp = self._read_topk_exact(
                            fd, 8, deadline, "timestamp"
                        )
                        raw_logtype = self._read_topk_exact(
                            fd, 8, deadline, "logtype id"
                        )
                        raw_message_length = self._read_topk_exact(
                            fd, 8, deadline, "message length"
                        )
                        if None in {
                            raw_path,
                            raw_timestamp,
                            raw_logtype,
                            raw_message_length,
                        }:
                            raise RuntimeError("Truncated CLP binary result frame")
                        message_length = struct.unpack("<Q", raw_message_length)[0]
                        if message_length > 256 * 1024 * 1024:
                            raise RuntimeError(
                                f"Invalid CLP binary message length {message_length}"
                            )
                        raw_message = self._read_topk_exact(
                            fd, message_length, deadline, "message"
                        )
                        if raw_message is None:
                            raise RuntimeError("Truncated CLP binary result frame")
                        output.write(raw_path_length)
                        output.write(raw_path)
                        output.write(raw_timestamp)
                        output.write(raw_logtype)
                        output.write(raw_message_length)
                        output.write(raw_message)
                        record_count += 1

                reached_limit = record_count >= top_k
                output.flush()
                elapsed = time.perf_counter() - start
                if reached_limit:
                    self._terminate_topk_process(process)
                    returncode = 0
                else:
                    remaining = max(0.001, deadline - time.perf_counter())
                    returncode = process.wait(timeout=remaining)
                    elapsed = time.perf_counter() - start
            except subprocess.TimeoutExpired:
                timed_out = True
                self._terminate_topk_process(process)
                returncode = 124
                elapsed = time.perf_counter() - start
            except BaseException:
                self._terminate_topk_process(process)
                raise
            finally:
                process.stdout.close()

        result = StageResult(
            name=stage,
            returncode=returncode,
            elapsed_s=elapsed,
            peak_rss_kib=None,
            stdout_path=stdout_path,
            stderr_path=stderr_path,
            timed_out=timed_out,
        )
        self.emit(
            "stage_finish",
            case_id=case["case_id"],
            stage=stage,
            returncode=returncode,
            elapsed_s=round(elapsed, 6),
            timed_out=timed_out,
            top_k=top_k,
            records=record_count,
            reached_limit=reached_limit,
        )
        if returncode != 0:
            tail = stderr_path.read_text("utf-8", errors="replace")[-3000:]
            if timed_out:
                raise TimeoutError(
                    f"{stage} exceeded {timeout}s during streaming Top-{top_k}; "
                    f"stderr tail: {tail}"
                )
            raise RuntimeError(
                f"{stage} returned {returncode} before streaming Top-{top_k}; "
                f"stderr tail: {tail}"
            )
        return result

    def method_root(self, method: dict[str, Any]) -> Path:
        runtime_dir = method.get("runtime_dir")
        if runtime_dir:
            runtime_path = Path(runtime_dir).expanduser()
            if not runtime_path.is_absolute():
                runtime_path = self.code_root / runtime_path
            if runtime_path.is_dir():
                return runtime_path
        fallback_dirs = {
            "denum": ("Denum-G-main",),
            "delog": ("Delog",),
            "cowic": ("cowic",),
            "logarchive": ("log_archive_v0",),
            "logzip": ("logzip",),
            "logreducer": ("LogReducer",),
            "logshrink": ("LogShrink",),
            "loglite": ("LogLite",),
            "pbc": ("pbc",),
            "clp": ("clp",),
            "clp_json": ("clp",),
            "clp_loglib": ("clp",),
            "loggrep": ("loggrep_source_ubuntu22", "LogGrep"),
            "logcrisp": ("logcrisp-vendored-code",),
            "logcloud": ("logcloud",),
            "elise": ("ELISE-2021",),
            "logblock": ("suppmaterial-21-kundi-logblock",),
        }
        candidates = fallback_dirs[method["adapter"]]
        for candidate in candidates:
            path = self.code_root / candidate
            if path.is_dir():
                return path
        return self.code_root / candidates[0]

    def method_python(self, method: dict[str, Any], method_dir: Path) -> str:
        configured = method.get("python", "python3")
        path = Path(configured)
        if path.is_absolute():
            return configured if path.is_file() else sys.executable
        if configured == "python3":
            return configured
        resolved = method_dir / path
        if resolved.exists():
            return str(resolved)
        return configured

    def method_pythonpath(self, method: dict[str, Any], method_dir: Path, extra: list[Path] | None = None) -> str:
        configured = method.get("pythonpath", [])
        if isinstance(configured, str):
            configured = [configured]
        paths: list[str] = []
        for item in configured:
            path = Path(item)
            paths.append(str(path if path.is_absolute() else method_dir / path))
        paths.extend(str(path) for path in (extra or []))
        return ":".join(paths)

    @staticmethod
    def env_prefix(pythonpath: str) -> str:
        return f"PYTHONPATH={q(pythonpath)} " if pythonpath else ""

    def python_command(self, method: dict[str, Any], method_dir: Path) -> str:
        python = self.method_python(method, method_dir)
        return q(python)

    def binary_paths(self, method: dict[str, Any]) -> list[Path]:
        adapter = method["adapter"]
        base = self.method_root(method)
        mapping = {
            "denum": [base / "denum_compress"],
            "delog": [base / "Delog_compress", base / "decompress"],
            "cowic": [base / "bin/compressor_cmd_tool"],
            "logarchive": [base / "bin/Archiver"],
            "logreducer": [
                base / "THULR",
                base / "Elastic",
                base / "Entropy",
                base / "Iddiff",
                base / "Numdiff",
            ],
            "loglite": [base / "LogLite-b/src/tools/xorc-cli", base / "LogLite-B/src/tools/xorc-cli"],
            "pbc": [base / "bin/pbc"],
            "clp": [base / "build/core/clp", base / "build/core/clg"],
            "clp_json": [base / "build/core/clp-s"],
            "loggrep": [
                base / "compression/THULR",
                base / "cmdline_loggrep/thulr_cmdline",
            ],
            "logcrisp": [
                base / "LogCrisp_trainer_var/Trainer",
                base / "LogCrisp_compression_var/Compressor",
                base / "LogCrisp_compression_var/decompressTest/DeCompressor",
            ],
        }
        paths = mapping.get(adapter, [])
        return paths

    def ensure_ready(self, method: dict[str, Any], case: dict[str, Any]) -> None:
        adapter = method["adapter"]
        if adapter == "pbc":
            runtime = self.method_root(method)
            manifest = runtime / "BUILD-MANIFEST.txt"
            required_markers = {
                "pbc_pattern_capacity_fix=1",
                "pbc_official_file_secondary_codec=1",
                "pbc_official_file_buffered_io=1",
            }
            try:
                manifest_lines = {
                    line.strip()
                    for line in manifest.read_text("utf-8", errors="replace").splitlines()
                }
            except OSError:
                manifest_lines = set()
            missing_markers = sorted(required_markers - manifest_lines)
            if missing_markers:
                raise MissingDependency(
                    "PBC runtime lacks the validated PBCF2 file CLI manifest markers "
                    f"({', '.join(missing_markers)}): {manifest}. Rebuild the runtime "
                    "with experiment_suite/build_pbc_server_ubuntu22.sh before running "
                    "PBC experiments."
                )
            manifest_values = {
                key: value
                for line in manifest_lines
                if "=" in line
                for key, value in [line.split("=", 1)]
            }
            binary = runtime / "bin/pbc"
            expected_binary_sha256 = manifest_values.get("binary_sha256")
            if expected_binary_sha256:
                observed_binary_sha256 = self.cached_sha256_file(binary)
                if observed_binary_sha256 != expected_binary_sha256:
                    raise MissingDependency(
                        "PBC runtime binary SHA-256 does not match its validated manifest: "
                        f"expected {expected_binary_sha256}, observed "
                        f"{observed_binary_sha256} for {binary}. Rebuild or restore the "
                        "validated runtime before running PBC experiments."
                    )
            defaults = method.get("defaults", {})
            if "external_zstd_level" in defaults:
                self.pbc_zstd_cli(method)
            if "external_lzma_level" in defaults and shutil.which("xz") is None:
                raise MissingDependency("PBC-L requires the xz CLI, but it is not installed")
        binaries = self.binary_paths(method)
        if binaries and all(path.is_file() for path in binaries):
            return
        if not binaries:
            if adapter == "elise":
                method_dir = self.method_root(method)
                self.require_python_modules(["numpy"], self.method_python(method, method_dir), self.method_pythonpath(method, method_dir))
            elif adapter == "logblock":
                method_dir = self.method_root(method)
                script = method_dir / "run_logblock_batch.py"
                if not script.is_file():
                    raise MissingDependency(
                        f"LogBlock lossless batch codec is missing: {script}. Install the "
                        "validated LogBlock complete-decompression repair bundle before running."
                    )
            elif adapter == "logzip":
                method_dir = self.method_root(method)
                self.require_python_modules(["pandas"], self.method_python(method, method_dir), self.method_pythonpath(method, method_dir))
            elif adapter == "logshrink":
                method_dir = self.method_root(method)
                self.require_python_modules(["pandas", "numpy", "scipy"], self.method_python(method, method_dir), self.method_pythonpath(method, method_dir))
            elif adapter == "clp_loglib":
                method_dir = self.method_root(method)
                python = self.method_python(method, method_dir)
                modules = ["clp_logging"]
                if case.get("experiment") == "query":
                    modules.append("clp_ffi_py")
                self.require_python_modules(modules, python, self.method_pythonpath(method, method_dir))
            elif adapter == "logcloud":
                method_dir = self.method_root(method)
                python = self.method_python(method, method_dir)
                self.require_python_modules(
                    ["pyarrow", "polars", "daft", "rottnest.indices.logcloud_index"],
                    python,
                    self.method_pythonpath(method, method_dir),
                )
            return
        cache_key = method["name"]
        if cache_key in self.build_attempted:
            ok, message = self.build_attempted[cache_key]
            if not ok:
                raise MissingDependency(message)
            return
        if self.args.no_build:
            message = "缺少可执行文件，且使用了 --no-build: " + ", ".join(str(x) for x in binaries)
            self.build_attempted[cache_key] = (False, message)
            raise MissingDependency(message)
        build_command = method.get("build")
        if not build_command:
            raise MissingDependency("缺少可执行文件且配置中没有构建命令")
        build_case = dict(case)
        build_case["case_id"] = f"_build__{slug(method['name'])}"
        try:
            self.run_command(build_case, "build", build_command, self.code_root, timeout=max(self.timeout, 3600))
        except Exception as exc:
            message = f"构建 {method['name']} 失败: {exc}"
            self.build_attempted[cache_key] = (False, message)
            raise MissingDependency(message) from exc
        missing = [str(path) for path in binaries if not path.is_file()]
        if missing:
            message = "构建命令成功但仍缺少可执行文件: " + ", ".join(missing)
            self.build_attempted[cache_key] = (False, message)
            raise MissingDependency(message)
        self.build_attempted[cache_key] = (True, "")

    @staticmethod
    def require_python_modules(modules: list[str], python: str, pythonpath: str = "") -> None:
        command = [python, "-c", "import " + ",".join(modules)]
        env = os.environ.copy()
        if pythonpath:
            env["PYTHONPATH"] = pythonpath + (":" + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
        try:
            proc = subprocess.run(command, text=True, capture_output=True, env=env)
        except OSError as exc:
            if exc.errno != 8:
                raise
            proc = subprocess.run(["bash", *command], text=True, capture_output=True, env=env)
        if proc.returncode:
            raise MissingDependency(f"缺少 Python 模块 {modules}: {proc.stderr.strip()}")

    def link_input(self, work: Path, dataset_cli: str, input_file: Path) -> Path:
        target_dir = work / "Logs" / dataset_cli
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / f"{dataset_cli}.log"
        if target.exists() or target.is_symlink():
            target.unlink()
        target.symlink_to(input_file.resolve())
        return target

    def sample_lines(self, source: Path, destination: Path, ratio: float) -> Path:
        _, lines = self.metadata(source)
        count = max(1, math.ceil(lines * ratio))
        if destination.exists():
            return destination
        with source.open("rb") as input_stream, destination.open("wb") as output:
            for _ in range(count):
                line = input_stream.readline()
                if not line:
                    break
                output.write(line)
        return destination

    def prepare_logcrisp_training_sample(
        self, source: Path, destination: Path, ratio: float
    ) -> tuple[Path, int]:
        if not 0 < ratio <= 1:
            raise ValueError("LogCrisp sample_ratio must be in (0, 1]")
        raw_size, line_count = self.metadata(source)
        if raw_size <= 0:
            raise Unsupported("LogCrisp training needs a non-empty input")

        record_count = max(1, line_count)
        sample_count = min(record_count, max(1, math.ceil(record_count * ratio)))
        selected = [(index * record_count) // sample_count for index in range(sample_count)]
        selected_position = 0
        written = 0
        with source.open("rb") as input_stream, destination.open("wb") as output:
            for record_index, record in enumerate(input_stream):
                if selected_position >= len(selected):
                    break
                if record_index != selected[selected_position]:
                    continue
                output.write(record)
                selected_position += 1
                written += 1

        if written != sample_count:
            raise RuntimeError(
                f"LogCrisp systematic sample expected {sample_count} records but wrote {written}"
            )
        return destination, written

    @staticmethod
    def logcrisp_match_failure_rate(compress: StageResult) -> float | str:
        if not compress.stdout_path.is_file():
            return ""
        stdout = compress.stdout_path.read_text("utf-8", errors="replace")
        matches = re.findall(r"Match Failed num:\s*\d+,\s*Rate:\s*([0-9.eE+-]+)", stdout)
        return float(matches[-1]) if matches else ""

    @staticmethod
    def logcrisp_archive_profile(archive_dir: Path, model_dir: Path) -> dict[str, Any]:
        zst_paths = sorted(path for path in archive_dir.rglob("*.zst") if path.is_file())
        eid_paths = sorted(path for path in archive_dir.rglob("*.eid") if path.is_file())
        outlier_paths = sorted(path for path in archive_dir.rglob("*.outlier") if path.is_file())
        debug_meta_paths = sorted(path for path in archive_dir.rglob("*.zst.meta") if path.is_file())
        return {
            "compressed_paths": [*zst_paths, *eid_paths],
            "zst_paths": zst_paths,
            "logcrisp_zst_bytes": total_size(zst_paths),
            "logcrisp_eid_bytes": total_size(eid_paths),
            "logcrisp_model_bytes": total_size([model_dir]),
            "logcrisp_excluded_outlier_bytes": total_size(outlier_paths),
            "logcrisp_excluded_debug_meta_bytes": total_size(debug_meta_paths),
        }

    @staticmethod
    def logcrisp_outer_archive_path(work: Path) -> Path:
        return work / "logcrisp.bundle.tar.zst"

    @staticmethod
    def logcrisp_secondary_tools() -> tuple[Path, Path]:
        zstd = shutil.which("zstd")
        tar = shutil.which("tar")
        if zstd is None:
            raise MissingDependency("LogCrisp outer compression requires the zstd CLI")
        if tar is None:
            raise MissingDependency("LogCrisp outer compression requires the tar CLI")
        return Path(zstd), Path(tar)

    def logcrisp_outer_compress_command(
        self,
        work: Path,
        output_prefix: Path,
        model_dir: Path,
        outer_archive: Path,
        level: int,
    ) -> str:
        if not 1 <= level <= 22:
            raise ValueError("LogCrisp secondary_zstd_level must be between 1 and 22")
        zstd, tar = self.logcrisp_secondary_tools()
        members = [
            Path(f"{output_prefix.relative_to(work)}.zst"),
            Path(f"{output_prefix.relative_to(work)}.eid"),
            model_dir.relative_to(work),
        ]
        return self.logcrisp_outer_compress_members_command(
            work, members, outer_archive, level
        )

    def logcrisp_outer_compress_members_command(
        self,
        work: Path,
        members: list[Path],
        outer_archive: Path,
        level: int,
    ) -> str:
        if not 1 <= level <= 22:
            raise ValueError("LogCrisp secondary_zstd_level must be between 1 and 22")
        zstd, tar = self.logcrisp_secondary_tools()
        member_args = " ".join(q(member) for member in members)
        return (
            "set -o pipefail; "
            f"{q(tar)} --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner "
            f"-C {q(work)} -cf - {member_args} | "
            f"{q(zstd)} -q -{level} -c > {q(outer_archive)}"
        )

    def ensure_logcrisp_offline_model(
        self,
        case: dict[str, Any],
        method: dict[str, Any],
        input_file: Path,
    ) -> dict[str, Any]:
        """Train one persistent LogCrisp model for the complete effective input."""
        method_dir = self.method_root(method)
        trainer = method_dir / "LogCrisp_trainer_var/Trainer"
        sample_ratio = float(method["defaults"]["sample_ratio"])
        signature = {
            "cache_version": LOGCRISP_MODEL_CACHE_VERSION,
            "dataset": case["dataset"],
            "effective_input": str(input_file.resolve()),
            "effective_input_size_bytes": input_file.stat().st_size,
            "effective_input_sha256": self.cached_sha256_file(input_file),
            "trainer": str(trainer.resolve()),
            "trainer_sha256": self.cached_sha256_file(trainer),
            "sample_method": "systematic_evenly_spaced",
            "sample_ratio": sample_ratio,
        }
        signature_sha256 = hashlib.sha256(
            json.dumps(signature, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        cache = (
            self.logcrisp_model_cache
            / f"v{LOGCRISP_MODEL_CACHE_VERSION}"
            / slug(case["dataset"])
            / signature_sha256[:24]
        )
        cache.mkdir(parents=True, exist_ok=True)
        model_dir = cache / "model"
        model_prefix = model_dir / "template"
        sample = cache / "sample.log"
        marker = cache / "READY.json"
        lock = cache / "LOCK"

        with lock.open("a+") as lock_stream:
            fcntl.flock(lock_stream.fileno(), fcntl.LOCK_EX)
            ready: dict[str, Any] = {}
            if marker.is_file() and model_dir.is_dir() and total_size([model_dir]) > 0:
                try:
                    ready = json.loads(marker.read_text("utf-8"))
                except (OSError, json.JSONDecodeError):
                    ready = {}
                if (
                    ready.get("signature_sha256") == signature_sha256
                    and ready.get("signature") == signature
                ):
                    return {
                        "model_dir": model_dir,
                        "model_prefix": model_prefix,
                        "cache_hit": True,
                        "signature_sha256": signature_sha256,
                        "training_time_s": float(ready["training_time_s"]),
                        "training_peak_rss_kib": ready.get("training_peak_rss_kib"),
                        "model_size_bytes": int(ready["model_size_bytes"]),
                        "sample_lines": int(ready["sample_lines"]),
                    }

            if model_dir.exists():
                shutil.rmtree(model_dir)
            model_dir.mkdir()
            sample, sample_lines = self.prepare_logcrisp_training_sample(
                input_file, sample, sample_ratio
            )
            cache_case = {
                **case,
                "case_id": (
                    f"_logcrisp_offline_train__{slug(case['dataset'])}__"
                    f"{signature_sha256[:12]}"
                ),
            }
            training = self.run_command(
                cache_case,
                "train",
                f"{q(trainer)} -I {q(sample)} -O {q(model_prefix)}",
                cache,
            )
            model_size = total_size([model_dir])
            if model_size <= 0:
                raise RuntimeError("LogCrisp offline training produced no model files")
            ready = {
                "created_at": utc_now(),
                "signature_sha256": signature_sha256,
                "signature": signature,
                "training_time_s": training.elapsed_s,
                "training_peak_rss_kib": training.peak_rss_kib,
                "model_size_bytes": model_size,
                "sample_lines": sample_lines,
            }
            temporary_marker = cache / f"READY.json.tmp-{self.pid}"
            temporary_marker.write_text(
                json.dumps(ready, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            temporary_marker.replace(marker)
            return {
                "model_dir": model_dir,
                "model_prefix": model_prefix,
                "cache_hit": False,
                "signature_sha256": signature_sha256,
                "training_time_s": training.elapsed_s,
                "training_peak_rss_kib": training.peak_rss_kib,
                "model_size_bytes": model_size,
                "sample_lines": sample_lines,
            }

    def logcrisp_outer_decompress_command(
        self,
        outer_archive: Path,
        destination: Path,
    ) -> str:
        zstd, tar = self.logcrisp_secondary_tools()
        return (
            "set -o pipefail; "
            f"mkdir -p {q(destination)} && "
            f"{q(zstd)} -q -d -c {q(outer_archive)} | "
            f"{q(tar)} -xf - -C {q(destination)}"
        )

    def prepare_pbc_training_sample(
        self,
        input_file: Path,
        work: Path,
        defaults: dict[str, Any],
    ) -> tuple[Path, int, int]:
        minimum_bytes = int(defaults.get("training_bytes_min", 0))
        if minimum_bytes <= 0:
            raise Unsupported("PBC requires training_bytes_min to be configured")

        sample = work / "pbc_training_sample.log"
        manifest = work / "pbc_training_sample.json"
        input_stat = input_file.stat()
        if sample.is_file() and manifest.is_file():
            try:
                metadata = json.loads(manifest.read_text("utf-8"))
            except json.JSONDecodeError:
                metadata = {}
            if (
                metadata.get("input") == str(input_file)
                and metadata.get("input_size_bytes") == input_stat.st_size
                and metadata.get("training_bytes_min") == minimum_bytes
                and metadata.get("sample_method") == "systematic_whole_records_min_bytes"
            ):
                return sample, int(metadata["training_records"]), int(metadata["training_bytes"])

        offsets: list[int] = []
        lengths: list[int] = []
        position = 0
        with input_file.open("rb") as stream:
            for record in stream:
                offsets.append(position)
                lengths.append(len(record))
                position += len(record)

        total_bytes = sum(lengths)
        record_count = len(lengths)
        if total_bytes < minimum_bytes:
            raise Unsupported(
                f"PBC offline training needs at least {minimum_bytes} bytes of complete records; "
                f"effective input has only {total_bytes} bytes"
            )
        if record_count == 0:
            raise Unsupported("PBC offline training needs at least one complete record")

        def selected_indices(count: int) -> list[int]:
            return [(index * record_count) // count for index in range(count)]

        def selected_bytes(count: int) -> int:
            return sum(lengths[index] for index in selected_indices(count))

        average_record_len = total_bytes / record_count
        sample_count = min(record_count, max(1, math.ceil(minimum_bytes / average_record_len)))
        training_bytes = selected_bytes(sample_count)
        while training_bytes < minimum_bytes and sample_count < record_count:
            needed = math.ceil(sample_count * minimum_bytes / max(training_bytes, 1))
            sample_count = min(record_count, max(sample_count + 1, needed))
            training_bytes = selected_bytes(sample_count)

        indices = selected_indices(sample_count)
        training_bytes = sum(lengths[index] for index in indices)
        with input_file.open("rb") as stream, sample.open("wb") as output:
            for index in indices:
                stream.seek(offsets[index])
                output.write(stream.read(lengths[index]))

        manifest.write_text(
            json.dumps(
                {
                    "created_at": utc_now(),
                    "input": str(input_file),
                    "input_size_bytes": input_stat.st_size,
                    "input_records": record_count,
                    "training_bytes_min": minimum_bytes,
                    "training_records": len(indices),
                    "training_bytes": training_bytes,
                    "sample_method": "systematic_whole_records_min_bytes",
                    "sample_sha256": sha256_file(sample),
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        return sample, len(indices), training_bytes

    def cached_sha256_file(self, path: Path) -> str:
        resolved = path.resolve()
        stat = resolved.stat()
        key = (resolved, stat.st_size, stat.st_mtime_ns)
        digest = self.file_sha256.get(key)
        if digest is None:
            digest = sha256_file(resolved)
            self.file_sha256[key] = digest
        return digest

    def ensure_pbc_offline_pattern(
        self,
        case: dict[str, Any],
        method: dict[str, Any],
        input_file: Path,
    ) -> dict[str, Any]:
        """Train one persistent PBC pattern per dataset and compatible profile."""
        defaults = method["defaults"]
        binary = self.method_root(method) / "bin/pbc"
        input_sha256 = self.cached_sha256_file(input_file)
        binary_sha256 = self.cached_sha256_file(binary)
        minimum_bytes = int(defaults["training_bytes_min"])
        compress_method = str(defaults["compress_method"])

        sample_dir = (
            self.pbc_training_cache
            / f"v{PBC_TRAINING_CACHE_VERSION}"
            / "samples"
            / slug(case["dataset"])
            / input_sha256[:24]
            / f"min-{minimum_bytes}"
        )
        sample_dir.mkdir(parents=True, exist_ok=True)
        sample_lock = sample_dir / "LOCK"
        with sample_lock.open("a+") as sample_lock_stream:
            fcntl.flock(sample_lock_stream.fileno(), fcntl.LOCK_EX)
            training_sample, training_records, training_bytes = (
                self.prepare_pbc_training_sample(input_file, sample_dir, defaults)
            )
        training_sample_sha256 = self.cached_sha256_file(training_sample)

        signature = {
            "cache_version": PBC_TRAINING_CACHE_VERSION,
            "dataset": case["dataset"],
            "effective_input": str(input_file.resolve()),
            "effective_input_size_bytes": input_file.stat().st_size,
            "effective_input_sha256": input_sha256,
            "pbc_binary": str(binary.resolve()),
            "pbc_binary_sha256": binary_sha256,
            "compress_method": compress_method,
            "pattern_size": int(defaults["pattern_size"]),
            "train_threads": int(defaults["train_threads"]),
            "training_bytes_min": minimum_bytes,
            "training_records": training_records,
            "training_bytes": training_bytes,
            "training_sample_sha256": training_sample_sha256,
        }
        signature_sha256 = hashlib.sha256(
            json.dumps(signature, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        cache = (
            self.pbc_training_cache
            / f"v{PBC_TRAINING_CACHE_VERSION}"
            / "patterns"
            / slug(case["dataset"])
            / slug(compress_method)
            / signature_sha256[:24]
        )
        cache.mkdir(parents=True, exist_ok=True)
        pattern = cache / "patterns.pat"
        marker = cache / "READY.json"
        lock = cache / "LOCK"

        with lock.open("a+") as lock_stream:
            fcntl.flock(lock_stream.fileno(), fcntl.LOCK_EX)
            ready: dict[str, Any] = {}
            if marker.is_file() and pattern.is_file() and pattern.stat().st_size > 0:
                try:
                    ready = json.loads(marker.read_text("utf-8"))
                except (OSError, json.JSONDecodeError):
                    ready = {}
                if (
                    ready.get("signature_sha256") == signature_sha256
                    and ready.get("signature") == signature
                ):
                    return {
                        "pattern": pattern,
                        "cache_hit": True,
                        "cache_dir": cache,
                        "signature_sha256": signature_sha256,
                        "compress_method": compress_method,
                        "training_records": training_records,
                        "training_bytes": training_bytes,
                        "training_sample_sha256": training_sample_sha256,
                        "training_time_s": float(ready["training_time_s"]),
                        "training_peak_rss_kib": ready.get("training_peak_rss_kib"),
                    }

            pattern.unlink(missing_ok=True)
            marker.unlink(missing_ok=True)
            temporary_pattern = cache / f"patterns.pat.tmp-{self.pid}"
            temporary_marker = cache / f"READY.json.tmp-{self.pid}"
            temporary_pattern.unlink(missing_ok=True)
            temporary_marker.unlink(missing_ok=True)
            cache_case = {
                **case,
                "case_id": (
                    f"_pbc_offline_train__{slug(case['dataset'])}__"
                    f"{slug(compress_method)}__{signature_sha256[:12]}"
                ),
            }
            train_cmd = (
                f"{q(binary)} --train-pattern -i {q(training_sample)} "
                f"-p {q(temporary_pattern)} "
                f"--compress-method {q(compress_method)} "
                f"--pattern-size {int(defaults['pattern_size'])} "
                f"--train-data-number {training_records} "
                f"--train-thread-num {int(defaults['train_threads'])}"
            )
            training = self.run_command(cache_case, "train", train_cmd, cache)
            if not temporary_pattern.is_file() or temporary_pattern.stat().st_size == 0:
                raise RuntimeError(
                    f"PBC offline training did not create a non-empty pattern: "
                    f"{temporary_pattern}"
                )
            temporary_pattern.replace(pattern)
            ready = {
                "created_at": utc_now(),
                "signature_sha256": signature_sha256,
                "signature": signature,
                "pattern_size_bytes": pattern.stat().st_size,
                "training_time_s": training.elapsed_s,
                "training_peak_rss_kib": training.peak_rss_kib,
            }
            temporary_marker.write_text(
                json.dumps(ready, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            temporary_marker.replace(marker)
            return {
                "pattern": pattern,
                "cache_hit": False,
                "cache_dir": cache,
                "signature_sha256": signature_sha256,
                "compress_method": compress_method,
                "training_records": training_records,
                "training_bytes": training_bytes,
                "training_sample_sha256": training_sample_sha256,
                "training_time_s": training.elapsed_s,
                "training_peak_rss_kib": training.peak_rss_kib,
            }

    def cowic_escape_file(self, source: Path, destination: Path, manifest: Path) -> Path:
        if destination.exists() and manifest.exists():
            return destination
        transform_start = time.perf_counter()
        line_count = 0
        escaped_bytes = 0
        with source.open("rb") as input_stream, destination.open("wb") as output:
            for line in input_stream:
                line_count += 1
                ending = b"\n" if line.endswith(b"\n") else b""
                record = line[:-1] if ending else line
                escaped = cowic_escape_record(record)
                escaped_bytes += len(escaped) + len(ending)
                output.write(escaped)
                output.write(ending)
        manifest.write_text(
            json.dumps(
                {
                    "encoding": "cowic-percent-v1",
                    "source_ends_with_newline": file_ends_with_newline(source),
                    "source_size_bytes": source.stat().st_size,
                    "escaped_size_bytes": escaped_bytes,
                    "line_count": line_count,
                    "transform_time_s": time.perf_counter() - transform_start,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        return destination

    def cowic_unescape_file(self, source: Path, destination: Path, manifest: Path) -> Path:
        metadata = json.loads(manifest.read_text("utf-8"))
        transform_start = time.perf_counter()
        with source.open("rb") as input_stream, destination.open("wb") as output:
            for line in input_stream:
                ending = b"\n" if line.endswith(b"\n") else b""
                record = line[:-1] if ending else line
                output.write(cowic_unescape_record(record))
                output.write(ending)
        if not metadata.get("source_ends_with_newline", True) and destination.stat().st_size > 0:
            with destination.open("rb+") as output:
                output.seek(-1, os.SEEK_END)
                if output.read(1) == b"\n":
                    output.truncate(destination.stat().st_size - 1)
        metadata["untransform_time_s"] = time.perf_counter() - transform_start
        manifest.write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding="utf-8")
        return destination

    def base_metrics(
        self,
        input_file: Path,
        method: dict[str, Any],
        compressed_paths: list[Path],
        compress: StageResult,
        decompress: StageResult | None = None,
        restored: Path | None = None,
        include_paths: list[Path] | None = None,
        notes: str = "",
    ) -> dict[str, Any]:
        raw_size, line_count = self.metadata(input_file)
        compressed_size = total_size(compressed_paths + (include_paths or []))
        if raw_size > 0 and compressed_size <= 0:
            raise RuntimeError("压缩阶段没有产生非空压缩产物")
        correct: bool | str = ""
        if restored and restored.is_file():
            correct = sha256_file(input_file) == sha256_file(restored)
            if correct is False and equal_ignoring_one_final_newline(input_file, restored):
                correct = "record_equal_final_newline"
                notes = (
                    (notes + " " if notes else "")
                    + "Restored output differs only by one final newline; record content is identical."
                )
        return {
            "status": "FAILED_CORRECTNESS" if correct is False else "OK",
            "stage": "verify" if correct is False else "complete",
            "raw_size_bytes": raw_size,
            "line_count": line_count,
            "compressed_size_bytes": compressed_size,
            "compression_ratio_raw_over_compressed": (
                "" if correct is False else compression_ratio(raw_size, compressed_size)
            ),
            "compression_time_s": compress.elapsed_s,
            "decompression_time_s": decompress.elapsed_s if decompress else "",
            "compression_throughput_mib_s": mib_per_second(raw_size, compress.elapsed_s),
            "decompression_throughput_mib_s": (
                mib_per_second(raw_size, decompress.elapsed_s) if decompress else ""
            ),
            "ingest_events_s": (
                line_count / compress.elapsed_s if compress.elapsed_s else ""
            ),
            "peak_rss_kib": max(
                [value for value in [compress.peak_rss_kib, decompress.peak_rss_kib if decompress else None] if value is not None],
                default="",
            ),
            "correct": correct,
            "stdout_log": str(compress.stdout_path),
            "stderr_log": str(compress.stderr_path),
            "notes": (
                (notes + " " if notes else "")
                + ("解压结果的 SHA-256 与原始输入不一致。" if correct is False else "")
            ),
        }

    def split_external_partitions(
        self,
        input_file: Path,
        destination: Path,
        target_bytes: int,
    ) -> list[Path]:
        """Split an input into ordered, whole-record external blocks/segments."""
        if target_bytes <= 0:
            raise ValueError(f"External partition size must be positive, got {target_bytes}")
        destination.mkdir(parents=True, exist_ok=True)
        partitions: list[Path] = []
        output: Any | None = None
        current_size = 0

        def open_partition() -> Any:
            path = destination / f"part-{len(partitions):06d}.log"
            partitions.append(path)
            return path.open("wb")

        try:
            with input_file.open("rb") as source:
                for record in source:
                    if output is None:
                        output = open_partition()
                    if current_size and current_size + len(record) > target_bytes:
                        output.close()
                        output = open_partition()
                        current_size = 0
                    # A single record larger than target_bytes remains intact in
                    # its own oversize partition; byte-splitting would corrupt the
                    # text/JSON record contract used by the algorithms.
                    output.write(record)
                    current_size += len(record)
        finally:
            if output is not None and not output.closed:
                output.close()

        if not partitions:
            empty = destination / "part-000000.log"
            empty.touch()
            partitions.append(empty)
        return partitions

    @staticmethod
    def numeric_metric(metrics: dict[str, Any], name: str) -> float | None:
        value = metrics.get(name, "")
        if value in ("", None):
            return None
        return float(value)

    def aggregate_partition_metrics(
        self,
        case: dict[str, Any],
        method: dict[str, Any],
        input_file: Path,
        partitions: list[Path],
        metrics: list[dict[str, Any]],
    ) -> dict[str, Any]:
        raw_size, line_count = self.metadata(input_file)
        partition_raw_size = sum(
            int(item.get("raw_size_bytes") or 0) for item in metrics
        )
        if partition_raw_size != raw_size:
            raise RuntimeError(
                "External partition coverage mismatch: "
                f"partition metrics cover {partition_raw_size} bytes, "
                f"but the effective input contains {raw_size} bytes"
            )
        compressed_size = sum(int(item.get("compressed_size_bytes") or 0) for item in metrics)
        compression_seconds = sum(
            value
            for item in metrics
            if (value := self.numeric_metric(item, "compression_time_s")) is not None
        )
        compression_wall_values = [
            value
            for item in metrics
            if (value := self.numeric_metric(item, "compression_wall_time_s")) is not None
        ]
        compression_wall_seconds = (
            sum(compression_wall_values) if compression_wall_values else None
        )
        decompression_values = [
            value
            for item in metrics
            if (value := self.numeric_metric(item, "decompression_time_s")) is not None
        ]
        decompression_seconds = sum(decompression_values) if decompression_values else None
        peak_values = [
            int(value)
            for item in metrics
            if (value := item.get("peak_rss_kib", "")) not in ("", None)
        ]
        training_time_values = [
            value
            for item in metrics
            if (value := self.numeric_metric(item, "training_time_s")) is not None
        ]
        training_peak_values = [
            int(value)
            for item in metrics
            if (value := item.get("training_peak_rss_kib", "")) not in ("", None)
        ]
        model_size_values = [
            int(value)
            for item in metrics
            if (value := item.get("model_size_bytes", "")) not in ("", None)
        ]
        model_reused_values = [
            item.get("model_reused")
            for item in metrics
            if item.get("model_reused") not in ("", None)
        ]
        correct_values = [
            item.get("correct")
            for item in metrics
            if item.get("correct") not in ("", None)
        ]
        if any(value is False for value in correct_values):
            correct: bool | str = False
        elif correct_values and all(value is True for value in correct_values):
            correct = True
        elif correct_values:
            correct = "record_equal_final_newline"
        else:
            correct = ""

        notes = []
        for item in metrics:
            note = str(item.get("notes", "")).strip()
            if note and note not in notes:
                notes.append(note)
        parameter = case["parameter"]
        target_bytes = int(case["parameter_value"])
        partition_kind = "input blocks" if parameter == "input_block_size" else "flush segments"
        notes.insert(
            0,
            f"Runner-controlled external {partition_kind}: target={target_bytes} bytes, "
            f"count={len(partitions)}, whole records preserved; method-private parameters fixed.",
        )
        status = "FAILED_CORRECTNESS" if correct is False else "OK"
        latency_ms: float | str = ""
        if parameter == "segment_flush_size" and metrics:
            latency_ms = statistics.mean(
                float(item.get("compression_time_s") or 0.0) * 1000.0 for item in metrics
            )
            notes.insert(
                1,
                "end_to_end_latency_ms is the mean per-segment ingest/compress/flush wall time, "
                "including per-segment archive finalization.",
            )

        result = {
            "status": status,
            "stage": "verify" if status == "FAILED_CORRECTNESS" else "complete",
            "raw_size_bytes": raw_size,
            "line_count": line_count,
            "compressed_size_bytes": compressed_size,
            "compression_ratio_raw_over_compressed": (
                "" if correct is False else compression_ratio(raw_size, compressed_size)
            ),
            "compression_time_s": compression_seconds,
            "compression_wall_time_s": (
                compression_wall_seconds if compression_wall_seconds is not None else ""
            ),
            "decompression_time_s": decompression_seconds if decompression_seconds is not None else "",
            "compression_throughput_mib_s": mib_per_second(raw_size, compression_seconds),
            "decompression_throughput_mib_s": (
                mib_per_second(raw_size, decompression_seconds)
                if decompression_seconds is not None
                else ""
            ),
            "ingest_events_s": (
                line_count / compression_seconds
                if compression_seconds > 0
                else ""
            ),
            "end_to_end_latency_ms": latency_ms,
            # A shared offline model/profile is reported once for the complete
            # parameter condition, never summed once per external partition.
            "training_time_s": training_time_values[0] if training_time_values else "",
            "training_peak_rss_kib": max(training_peak_values, default=""),
            "model_size_bytes": model_size_values[0] if model_size_values else "",
            "model_reused": (
                all(bool(value) for value in model_reused_values)
                if model_reused_values
                else ""
            ),
            "peak_rss_kib": max(peak_values, default=""),
            "correct": correct,
            "stdout_log": metrics[-1].get("stdout_log", "") if metrics else "",
            "stderr_log": metrics[-1].get("stderr_log", "") if metrics else "",
            "notes": " ".join(notes),
        }
        if method.get("adapter") == "logblock":
            for name in (
                "logblock_candidate_blocks",
                "logblock_processed_blocks",
                "logblock_oversize_blocks",
                "logblock_container_bytes",
            ):
                values = [
                    int(item[name])
                    for item in metrics
                    if item.get(name) not in ("", None)
                ]
                result[name] = sum(values) if values else ""
            block_sizes = {
                int(item["logblock_block_bytes"])
                for item in metrics
                if item.get("logblock_block_bytes") not in ("", None)
            }
            if len(block_sizes) > 1:
                raise RuntimeError(
                    f"LogBlock partitions used inconsistent internal block sizes: {sorted(block_sizes)}"
                )
            result["logblock_block_bytes"] = next(iter(block_sizes), "")
            backends = {
                str(item["logblock_backend"])
                for item in metrics
                if item.get("logblock_backend") not in ("", None)
            }
            if len(backends) > 1:
                raise RuntimeError(
                    f"LogBlock partitions used inconsistent backends: {sorted(backends)}"
                )
            result["logblock_backend"] = next(iter(backends), "")
            # The validated full-input LogBlock path does not sample internal
            # blocks.  Keep the empty field explicit so old sampled runs are
            # distinguishable during consolidation.
            result["logblock_sampled_blocks"] = ""
        return result

    def run_logcrisp_external_parameter(
        self,
        case: dict[str, Any],
        method: dict[str, Any],
        input_file: Path,
        work: Path,
        partitions: list[Path],
    ) -> dict[str, Any]:
        """Run one LogCrisp parameter condition with one shared model and bundle."""
        offline = self.ensure_logcrisp_offline_model(case, method, input_file)
        method_dir = self.method_root(method)
        compressor = method_dir / "LogCrisp_compression_var/Compressor"
        decompressor = (
            method_dir / "LogCrisp_compression_var/decompressTest/DeCompressor"
        )
        secondary_zstd_level = int(method["defaults"].get("secondary_zstd_level", 3))
        model_dir = work / "model"
        shutil.copytree(offline["model_dir"], model_dir)
        model_prefix = model_dir / "template"

        compression_stages: list[StageResult] = []
        archive_profiles: list[dict[str, Any]] = []
        bundle_members: list[Path] = []
        restored_zst_paths: list[Path] = []
        for index, partition in enumerate(partitions):
            partition_work = work / f"partition-{index:06d}"
            archive_dir = partition_work / "archive"
            archive_dir.mkdir(parents=True)
            output_prefix = archive_dir / "block0"
            partition_case = {
                **case,
                "case_id": f"{case['case_id']}__partition-{index:06d}",
                "_external_partition": True,
                "_external_partition_index": index,
            }
            compress = self.run_command(
                partition_case,
                "compress",
                (
                    f"{q(compressor)} -I {q(partition)} -O {q(output_prefix)} "
                    f"-T {q(model_prefix)} -P 0"
                ),
                partition_work,
            )
            profile = self.logcrisp_archive_profile(archive_dir, model_dir)
            if not profile["zst_paths"]:
                raise RuntimeError(
                    f"LogCrisp partition {index} did not generate a .zst file"
                )
            zst = profile["zst_paths"][0]
            eid = Path(f"{output_prefix}.eid")
            if not eid.is_file():
                raise RuntimeError(
                    f"LogCrisp partition {index} did not generate an .eid file"
                )
            compression_stages.append(compress)
            archive_profiles.append(profile)
            bundle_members.extend((zst.relative_to(work), eid.relative_to(work)))
            restored_zst_paths.append(
                work / "outer_restored" / zst.relative_to(work)
            )

        bundle_members.append(model_dir.relative_to(work))
        outer_archive = self.logcrisp_outer_archive_path(work)
        outer_compress = self.run_command(
            case,
            "outer_compress",
            self.logcrisp_outer_compress_members_command(
                work, bundle_members, outer_archive, secondary_zstd_level
            ),
            work,
        )
        if not outer_archive.is_file() or outer_archive.stat().st_size <= 0:
            raise RuntimeError("LogCrisp parameter bundle was not created")

        outer_restored = work / "outer_restored"
        internal = work / "internal_decompressed"
        decompression_commands = [
            f"({self.logcrisp_outer_decompress_command(outer_archive, outer_restored)})"
        ]
        for index, restored_zst in enumerate(restored_zst_paths):
            output_dir = internal / f"partition-{index:06d}"
            decompression_commands.append(
                f"mkdir -p {q(output_dir)} && "
                f"{q(decompressor)} -I {q(restored_zst)} -O {q(output_dir)}/"
            )
        decompress = self.run_command(
            case,
            "internal_decompress",
            " && ".join(decompression_commands),
            work,
        )

        raw_size, line_count = self.metadata(input_file)
        covered_size = sum(partition.stat().st_size for partition in partitions)
        if covered_size != raw_size:
            raise RuntimeError(
                f"LogCrisp external partitions cover {covered_size} bytes, expected {raw_size}"
            )
        compression_seconds = (
            sum(stage.elapsed_s for stage in compression_stages) + outer_compress.elapsed_s
        )
        match_rates = [
            self.logcrisp_match_failure_rate(stage) for stage in compression_stages
        ]
        weighted_match_rate = ""
        if all(rate != "" for rate in match_rates) and raw_size:
            weighted_match_rate = sum(
                float(rate) * partition.stat().st_size
                for rate, partition in zip(match_rates, partitions)
            ) / raw_size
        compressed_size = outer_archive.stat().st_size
        peak_values = [
            stage.peak_rss_kib
            for stage in [*compression_stages, outer_compress, decompress]
            if stage.peak_rss_kib is not None
        ]
        return {
            "status": "OK",
            "stage": "complete",
            "raw_size_bytes": raw_size,
            "line_count": line_count,
            "compressed_size_bytes": compressed_size,
            "compression_ratio_raw_over_compressed": compression_ratio(
                raw_size, compressed_size
            ),
            "compression_time_s": compression_seconds,
            "compression_wall_time_s": compression_seconds,
            "decompression_time_s": decompress.elapsed_s,
            "compression_throughput_mib_s": mib_per_second(
                raw_size, compression_seconds
            ),
            "decompression_throughput_mib_s": mib_per_second(
                raw_size, decompress.elapsed_s
            ),
            "ingest_events_s": line_count / compression_seconds,
            "end_to_end_latency_ms": "",
            "training_time_s": float(offline["training_time_s"]),
            "training_peak_rss_kib": offline.get("training_peak_rss_kib") or "",
            "model_size_bytes": int(offline["model_size_bytes"]),
            "model_reused": True,
            "peak_rss_kib": max(peak_values, default=""),
            "correct": "",
            "stdout_log": str(compression_stages[-1].stdout_path),
            "stderr_log": str(compression_stages[-1].stderr_path),
            "notes": (
                f"Runner-controlled external input blocks: target={int(case['parameter_value'])} "
                f"bytes, count={len(partitions)}, whole records preserved. One LogCrisp "
                "model trained on the complete effective input is reused by every block and "
                "parameter value; all block .zst/.eid files and one model are packaged once "
                f"with outer Zstd -{secondary_zstd_level}. Public LogCrisp does not provide "
                "complete original-log reconstruction."
            ),
            "logcrisp_sample_method": "systematic_evenly_spaced",
            "logcrisp_sample_lines": int(offline["sample_lines"]),
            "logcrisp_match_failure_rate": weighted_match_rate,
            "logcrisp_zst_bytes": sum(
                int(profile["logcrisp_zst_bytes"]) for profile in archive_profiles
            ),
            "logcrisp_eid_bytes": sum(
                int(profile["logcrisp_eid_bytes"]) for profile in archive_profiles
            ),
            "logcrisp_model_bytes": int(offline["model_size_bytes"]),
            "logcrisp_excluded_outlier_bytes": sum(
                int(profile["logcrisp_excluded_outlier_bytes"])
                for profile in archive_profiles
            ),
            "logcrisp_excluded_debug_meta_bytes": sum(
                int(profile["logcrisp_excluded_debug_meta_bytes"])
                for profile in archive_profiles
            ),
            "logcrisp_outer_zstd_bytes": compressed_size,
            "logcrisp_outer_zstd_level": secondary_zstd_level,
        }

    def run_external_parameter(
        self,
        case: dict[str, Any],
        method: dict[str, Any],
        input_file: Path,
        work: Path,
    ) -> dict[str, Any]:
        target_bytes = int(case["parameter_value"])
        partitions = self.split_external_partitions(
            input_file,
            work / "external_partitions",
            target_bytes,
        )
        if method["adapter"] == "logcrisp":
            return self.run_logcrisp_external_parameter(
                case, method, input_file, work, partitions
            )
        pbc_training: dict[str, Any] | None = None
        logzip_training: dict[str, Any] | None = None
        logreducer_training: dict[str, Any] | None = None
        logshrink_training: dict[str, Any] | None = None
        if method["adapter"] == "pbc":
            # Sensitivity changes only the external input-block size.  Train on
            # the complete effective dataset before partitioning and reuse the
            # exact same offline model for every block and parameter value.
            pbc_training = self.ensure_pbc_offline_pattern(
                case,
                method,
                input_file,
            )
        elif method["adapter"] == "logzip":
            logzip_training = self.ensure_logzip_offline_templates(
                case,
                method,
                input_file,
            )
        elif method["adapter"] == "logreducer":
            logreducer_training = self.ensure_logreducer_offline_templates(
                case,
                method,
                input_file,
            )
        elif method["adapter"] == "logshrink":
            logshrink_training = self.ensure_logshrink_offline_templates(
                case,
                method,
                input_file,
            )
        function = getattr(self, f"run_{method['adapter']}")
        partition_metrics: list[dict[str, Any]] = []
        for index, partition in enumerate(partitions):
            partition_work = work / f"partition-{index:06d}"
            partition_work.mkdir()
            partition_case = {
                **case,
                "_external_partition": True,
                "_external_partition_index": index,
            }
            if pbc_training is not None:
                partition_case["_pbc_offline_training"] = pbc_training
            if logzip_training is not None:
                partition_case["_logzip_offline_training"] = logzip_training
            if logreducer_training is not None:
                partition_case["_logreducer_offline_training"] = logreducer_training
            if logshrink_training is not None:
                partition_case["_logshrink_offline_training"] = logshrink_training
            partition_metrics.append(function(partition_case, method, partition, partition_work))
        return self.aggregate_partition_metrics(
            case,
            method,
            input_file,
            partitions,
            partition_metrics,
        )

    def run_adapter(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        adapter = method["adapter"]
        if adapter == "unavailable":
            raise MissingDependency(method["reason"])
        if (
            case.get("experiment") == "sensitivity"
            and case.get("parameter") in {"input_block_size", "segment_flush_size"}
            and not case.get("_external_partition")
        ):
            return self.run_external_parameter(case, method, input_file, work)
        function = getattr(self, f"run_{adapter}")
        return function(case, method, input_file, work)

    def ensure_format_supported(self, case: dict[str, Any], method: dict[str, Any]) -> None:
        dataset_group = self.datasets[case["dataset"]].get("group", "")
        if case["dataset"] in method.get("unsupported_datasets", []):
            raise Unsupported(f"{method['name']} does not support dataset {case['dataset']} under the validated runner policy")
        if method["adapter"] == "pbc" and dataset_group == "JSON":
            allowed = {"JSON"}
        elif "input_groups" in method:
            allowed = set(method["input_groups"])
        elif method["adapter"] in {
            "logarchive",
            "logzip",
            "logreducer",
            "logblock",
            "elise",
            "logshrink",
            "denum",
            "cowic",
            "clp",
            "clp_json",
            "clp_loglib",
            "loggrep",
            "logcrisp",
            "logcloud",
            "loglite",
            "pbc",
        }:
            allowed = {"Text/半结构化"}
        else:
            allowed = set()
        if allowed and dataset_group not in allowed:
            raise Unsupported(
                f"format mismatch: {method['name']} is configured for {sorted(allowed)}, "
                f"but {case['dataset']} belongs to {dataset_group}"
            )

    def run_denum(self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path) -> dict[str, Any]:
        method_dir = self.method_root(method)
        source_dir = self.code_root / "Denum-G-main"
        cli_name = self.datasets[case["dataset"]].get("cli_name", case["dataset"])
        self.link_input(work, cli_name, input_file)
        (work / "output" / cli_name).mkdir(parents=True, exist_ok=True)
        (work / "decompress_output" / cli_name).mkdir(parents=True, exist_ok=True)
        block_lines = int(
            case.get("parameter_value")
            if case.get("parameter") == "block_lines"
            else method["defaults"]["block_lines"]
        )
        command = f"{q(method_dir / 'denum_compress')} {q(cli_name)} {block_lines} 1"
        compress = self.run_command(case, "compress", command, work)
        base_archives = list((work / "output" / cli_name).glob("compressed*.xz"))
        archives = list(base_archives)
        lossless_sidecar: Path | None = None
        if cli_name == "Android":
            lossless_sidecar = work / "output" / cli_name / "denum-android-lossless.json.xz"
            sidecar_started = time.perf_counter()
            subprocess.run(
                [
                    sys.executable,
                    str(self.suite / "denum_android_adapter.py"),
                    "--capture",
                    "--input",
                    str(input_file),
                    "--sidecar",
                    str(lossless_sidecar),
                ],
                check=True,
            )
            compress.elapsed_s += time.perf_counter() - sidecar_started
            archives.append(lossless_sidecar)
        if not base_archives:
            raise RuntimeError("Denum 没有生成 compressed*.xz")
        package_source = source_dir / "Denum_python_package"
        package = work / "Denum_python_package"
        if not package_source.is_dir():
            raise MissingDependency(f"Denum decompression package is missing: {package_source}")
        shutil.copytree(
            package_source,
            package,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
        )
        restored = work / f"{cli_name}.restored.log"
        sidecar_argument = (
            f" --lossless-sidecar {q(lossless_sidecar)}" if lossless_sidecar else ""
        )
        framing_restore = (
            f" && {q(sys.executable)} {q(self.suite / 'denum_android_adapter.py')} "
            f"--restore-framing --target {q(restored)} --sidecar {q(lossless_sidecar)}"
            if lossless_sidecar
            else ""
        )
        decompress_command = (
            f"{q(sys.executable)} {q(package / 'decompress.py')} "
            f"--log-path {q(input_file)}{sidecar_argument} {q(cli_name)} "
            f"&& find {q(work / 'decompress_output' / cli_name)} -mindepth 2 "
            f"-maxdepth 2 -type f -name 'Decompressed*.log' -print0 "
            f"| sort -z -V | xargs -0 -r cat > {q(restored)}"
            f"{framing_restore}"
        )
        decompress = self.run_command(case, "decompress", decompress_command, package)
        if not restored.is_file() or restored.stat().st_size == 0:
            raise RuntimeError("Denum decompressor produced no restored log")
        return self.base_metrics(
            input_file,
            method,
            archives,
            compress,
            decompress,
            restored,
            notes=(
                "Denum C++ archives are restored with the repository's Denum_python_package/decompress.py; "
                "archive extraction and final ordered concatenation are included in decompression time."
                + (
                    " Android structured timestamps and record framing use a measured compressed lossless sidecar."
                    if lossless_sidecar
                    else ""
                )
            ),
        )

    def run_delog(self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path) -> dict[str, Any]:
        method_dir = self.method_root(method)
        cli_name = self.datasets[case["dataset"]].get("cli_name", case["dataset"])
        self.link_input(work, cli_name, input_file)
        defaults = method["defaults"]
        block_lines = int(case.get("parameter_value") if case.get("parameter") == "block_lines" else defaults["block_lines"])
        threads = int(case.get("parameter_value") if case.get("parameter") == "threads" else defaults["threads"])
        compress_cmd = " ".join(
            [
                q(method_dir / "Delog_compress"),
                q(cli_name),
                "text",
                str(block_lines),
                str(threads),
                str(defaults["frequency_threshold"]),
                q(defaults["compression_kernel"]),
                q(defaults["processing_mode"]),
            ]
        )
        compress = self.run_command(case, "compress", compress_cmd, work)
        archive_dir = work / "output" / cli_name
        restored = work / f"{cli_name}.restored.log"
        decompress_cmd = f"{q(method_dir / 'decompress')} {q(archive_dir)} {q(restored)} {threads}"
        decompress = self.run_command(case, "decompress", decompress_cmd, work)
        return self.base_metrics(input_file, method, [archive_dir], compress, decompress, restored)

    def text_query_command(
        self, input_file: Path | str, query_spec: Path, backend: str = "raw-scan"
    ) -> str:
        helper = self.suite / "text_query_adapter.py"
        return (
            f"{q(sys.executable)} {q(helper)} --input {q(input_file)} "
            f"--query-spec {q(query_spec)} --backend {q(backend)}"
        )

    @staticmethod
    def unified_query_payload(path: Path) -> dict[str, Any]:
        for line in reversed(path.read_text("utf-8", errors="replace").splitlines()):
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict) and "result_digest" in payload:
                return payload
        raise RuntimeError(f"Query helper emitted no result payload: {path}")

    def run_verified_query(
        self,
        case: dict[str, Any],
        input_file: Path,
        work: Path,
        measured_command: str,
        backend_note: str,
        archive_size: int,
    ) -> dict[str, Any]:
        baseline = self.run_command(
            case,
            f"baseline_{case['query_id']}",
            self.text_query_command(input_file, self.query_spec_path(case)),
            work,
            measure=False,
        )
        expected = self.unified_query_payload(baseline.stdout_path)
        repetitions = int(self.defaults["query_repetitions"])
        warmups = int(self.defaults["query_warmups"])
        elapsed_ms: list[float] = []
        counts: list[int] = []
        digests: list[str] = []
        peak_rss_values: list[int] = []
        cache_states: list[str] = []
        for index in range(warmups + repetitions):
            cleared, state = self.clear_cache()
            cache_states.append(state)
            if not cleared and not self.args.allow_warm_cache:
                raise Unsupported(
                    "Cannot clear OS page cache before each query; rerun with "
                    "--allow-warm-cache to record warm-cache timings"
                )
            result = self.run_command(
                case,
                f"query_{case['query_id']}_{index + 1}",
                measured_command,
                work,
            )
            if index >= warmups:
                payload = self.unified_query_payload(result.stdout_path)
                elapsed_ms.append(result.elapsed_s * 1000)
                counts.append(int(payload["count"]))
                digests.append(str(payload["result_digest"]))
                if result.peak_rss_kib is not None:
                    peak_rss_values.append(result.peak_rss_kib)
        stable = bool(counts) and len(set(counts)) == 1 and len(set(digests)) == 1
        correct = (
            stable
            and counts[0] == int(expected["count"])
            and digests[0] == str(expected["result_digest"])
        )
        return {
            "status": "FAILED_CORRECTNESS" if correct is False else "OK",
            "stage": "query",
            "raw_size_bytes": input_file.stat().st_size,
            "line_count": self.metadata(input_file)[1],
            "query_n": repetitions,
            **query_latency_metrics(elapsed_ms),
            "peak_rss_kib": max(peak_rss_values, default=""),
            "correct": correct,
            "cache_clear": "; ".join(sorted(set(cache_states))),
            "notes": (
                f"Query backend: {backend_note}; count={counts[0] if counts else 'unknown'}; "
                f"raw baseline={expected['count']}; archive_size_bytes={archive_size}; "
                f"query_instance_id={self.query_instance(case)['query']['query_instance_id']}."
            ),
        }

    def ensure_cowic_query_archive(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> Path:
        cache = self.query_cache / "Cowic" / slug(case["dataset"])
        marker = cache / "READY.json"
        signature = {
            "input": str(input_file.resolve()),
            "size": input_file.stat().st_size,
            "mtime_ns": input_file.stat().st_mtime_ns,
        }
        if marker.is_file():
            try:
                if json.loads(marker.read_text("utf-8")) == signature:
                    return cache
            except (OSError, json.JSONDecodeError):
                pass
        if cache.exists():
            shutil.rmtree(cache)
        cache.mkdir(parents=True)
        method_dir = self.method_root(method)
        binary = method_dir / "bin/compressor_cmd_tool"
        config = method_dir / "config.ini"
        if config.is_file():
            shutil.copy2(config, cache / "config.ini")
        manifest = cache / "cowic-percent.json"
        escaped = self.cowic_escape_file(input_file, cache / "input.cowic-percent.log", manifest)
        seed = self.sample_lines(
            escaped,
            cache / "seed.log",
            float(method["defaults"]["sample_ratio"]),
        )
        model = cache / "model.mdl"
        archive = cache / "archive"
        cache_case = dict(case)
        cache_case["case_id"] = f"_query_prepare__Cowic__{slug(case['dataset'])}"
        self.run_command(cache_case, "train", f"{q(binary)} -t {q(seed)} -m {q(model)}", cache)
        self.run_command(
            cache_case,
            "compress_for_query",
            f"{q(binary)} -c {q(escaped)} -m {q(model)} -o {q(archive)}",
            cache,
        )
        if total_size([cache / "archive.dat", cache / "archive.idx", *cache.glob("model.mdl*")]) <= 0:
            raise RuntimeError("Cowic query preparation produced no archive/model artifacts")
        marker.write_text(json.dumps(signature, ensure_ascii=False, indent=2), "utf-8")
        return cache

    def run_cowic_query(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        cache = self.ensure_cowic_query_archive(case, method, input_file)
        binary = self.method_root(method) / "bin/compressor_cmd_tool"
        restored_escaped = work / "restored.cowic-percent.log"
        restored = work / "restored.log"
        unescape = self.suite / "cowic_file_adapter.py"
        query = self.suite / "text_query_adapter.py"
        command = (
            f"cd {q(cache)} && rm -f {q(restored_escaped)} {q(restored)} && "
            f"{q(binary)} -d {q(cache / 'archive')} -m {q(cache / 'model.mdl')} "
            f"-o {q(restored_escaped)} && "
            f"{q(sys.executable)} {q(unescape)} --input {q(restored_escaped)} "
            f"--output {q(restored)} --manifest {q(cache / 'cowic-percent.json')} && "
            f"{q(sys.executable)} {q(query)} --input {q(restored)} "
            f"--query-spec {q(self.query_spec_path(case))} --backend cowic-decompress-scan"
        )
        archive_size = total_size(
            [cache / "archive.dat", cache / "archive.idx", *cache.glob("model.mdl*")]
        )
        return self.run_verified_query(
            case,
            input_file,
            work,
            command,
            (
                "Cowic full decompression, reversible unescape, and text scan fallback; "
                "the public Cowic code has no compressed-state query interface"
            ),
            archive_size,
        )

    def run_cowic(self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path) -> dict[str, Any]:
        if case["experiment"] == "query":
            return self.run_cowic_query(case, method, input_file, work)
        method_dir = self.method_root(method)
        binary = method_dir / "bin/compressor_cmd_tool"
        config = method_dir / "config.ini"
        if config.is_file():
            shutil.copy2(config, work / "config.ini")
        transform_manifest = work / "cowic-percent.json"
        escaped_input = self.cowic_escape_file(input_file, work / "input.cowic-percent.log", transform_manifest)
        seed = self.sample_lines(escaped_input, work / "seed.log", float(method["defaults"]["sample_ratio"]))
        model = work / "model.mdl"
        archive = work / "archive"
        restored_escaped = work / "restored.cowic-percent.log"
        restored = work / "restored.log"
        training = self.run_command(case, "train", f"{q(binary)} -t {q(seed)} -m {q(model)}", work)
        compress = self.run_command(
            case, "compress", f"{q(binary)} -c {q(escaped_input)} -m {q(model)} -o {q(archive)}", work
        )
        decompress = self.run_command(
            case, "decompress", f"{q(binary)} -d {q(archive)} -m {q(model)} -o {q(restored_escaped)}", work
        )
        self.cowic_unescape_file(restored_escaped, restored, transform_manifest)
        transform_metadata = json.loads(transform_manifest.read_text("utf-8"))
        model_paths = list(work.glob("model.mdl*"))
        model_paths.extend(path for path in work.glob("*.aux") if path.is_file())
        metrics = self.base_metrics(
            input_file,
            method,
            [work / "archive.dat", work / "archive.idx"],
            compress,
            decompress,
            restored,
            include_paths=model_paths,
            notes=(
                f"Model training time {training.elapsed_s:.6f}s; compressed size includes model and index. "
                "Cowic input was reversibly percent-escaped before compression and decoded after decompression "
                "to avoid backslash/0x80 sentinel collisions. "
                f"Transform time {transform_metadata.get('transform_time_s', 0.0):.6f}s; "
                f"reverse transform time {transform_metadata.get('untransform_time_s', 0.0):.6f}s."
            ),
        )
        metrics["peak_rss_kib"] = max(
            [x for x in [metrics["peak_rss_kib"] or None, training.peak_rss_kib] if x is not None],
            default="",
        )
        return metrics

    def ensure_logcloud_query_archive(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> Path:
        cache = self.query_cache / "LogCloud" / slug(case["dataset"])
        marker = cache / "READY.json"
        signature = {
            "input": str(input_file.resolve()),
            "size": input_file.stat().st_size,
            "mtime_ns": input_file.stat().st_mtime_ns,
        }
        if marker.is_file():
            try:
                if json.loads(marker.read_text("utf-8")) == signature:
                    return cache
            except (OSError, json.JSONDecodeError):
                pass

        if cache.exists():
            shutil.rmtree(cache)
        cache.mkdir(parents=True)
        method_dir = self.method_root(method)
        python = self.python_command(method, method_dir)
        pythonpath = self.method_pythonpath(method, method_dir)
        driver = self.suite / "logcloud_adapter.py"
        batch_lines = int(method.get("defaults", {}).get("batch_lines", 65_536))
        cache_case = dict(case)
        cache_case["case_id"] = f"_query_prepare__LogCloud__{slug(case['dataset'])}"
        command = (
            f"{self.env_prefix(pythonpath)}{python} {q(driver)} "
            f"--input {q(input_file)} --output-dir {q(cache)} "
            f"--name archive --batch-lines {batch_lines}"
        )
        self.run_command(cache_case, "compress_for_query", command, cache)
        artifacts = [
            cache / "input_parts",
            *(cache / f"archive.{suffix}" for suffix in ("maui", "kauai", "oahu", "hawaii")),
        ]
        missing = [str(path) for path in artifacts if total_size([path]) <= 0]
        if missing:
            raise RuntimeError(
                "LogCloud query preparation produced empty/missing artifacts: "
                + ", ".join(missing)
            )
        marker.write_text(json.dumps(signature, ensure_ascii=False, indent=2), "utf-8")
        return cache

    @staticmethod
    def logcloud_query_spec(case: dict[str, Any]) -> str:
        if case["query_id"] not in {"Q1", "Q2", "Q3", "Q6"}:
            raise Unsupported(
                f"LogCloud has no native compressed query for {case['query_id']}; "
                "scan fallbacks are excluded from the formal query experiment"
            )
        return "native"

    def logcloud_query_command(
        self,
        method: dict[str, Any],
        archive: Path,
        query_spec: Path,
        backend: str,
        limit: int,
    ) -> str:
        method_dir = self.method_root(method)
        python = self.python_command(method, method_dir)
        pythonpath = self.method_pythonpath(method, method_dir)
        helper = self.suite / "logcloud_query_adapter.py"
        command = (
            f"{self.env_prefix(pythonpath)}{python} {q(helper)} "
            f"--archive-dir {q(archive)} --name archive "
            f"--query-spec {q(query_spec)} --backend {q(backend)} "
            f"--limit {limit}"
        )
        return command

    @staticmethod
    def logcloud_query_payload(path: Path) -> dict[str, Any]:
        for line in reversed(path.read_text("utf-8", errors="replace").splitlines()):
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict) and "result_digest" in payload:
                return payload
        raise RuntimeError(f"LogCloud query helper emitted no result payload: {path}")

    def run_logcloud_query(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        archive = self.ensure_logcloud_query_archive(case, method, input_file)
        line_count = self.metadata(input_file)[1]
        instance = self.query_instance(case)
        query = instance["query"]
        record_count = int(instance["record_count"])
        backend = self.logcloud_query_spec(case)
        top_k = int(self.defaults.get("query_top_k", 1000))
        is_point_lookup = query.get("kind") == "point_lookup"
        result_limit = query_result_limit(
            case["query_id"], str(query.get("kind", "")), top_k
        )
        is_limited = result_limit is not None
        materializes_rows = case["query_id"] in {"Q1", "Q2", "Q3"}
        expected_count = (
            min(int(query["baseline_count"]), int(result_limit))
            if is_limited
            else int(query["baseline_count"])
        )
        candidate_limit = (
            min(record_count, int(result_limit))
            if is_limited
            else record_count
        )
        repetitions = int(self.defaults["query_repetitions"])
        warmups = int(self.defaults["query_warmups"])
        elapsed_ms: list[float] = []
        counts: list[int] = []
        returned_counts: list[int] = []
        candidate_limits_used: list[int] = []
        digests: list[str] = []
        record_digests: list[str] = []
        peak_rss_values: list[int] = []
        cache_states: list[str] = []
        method_dir = self.method_root(method)
        python = self.method_python(method, method_dir)
        pythonpath = self.method_pythonpath(method, method_dir)
        helper = self.suite / "logcloud_query_adapter.py"
        protocol_path = self.logs_root / (
            f"{case['case_id']}.{self.process_tag}.query_server.protocol.log"
        )
        stderr_path = self.logs_root / (
            f"{case['case_id']}.{self.process_tag}.query_server.stderr.log"
        )
        env = os.environ.copy()
        if pythonpath:
            existing = env.get("PYTHONPATH")
            env["PYTHONPATH"] = (
                f"{pythonpath}:{existing}" if existing else pythonpath
            )
        server_command = [
            python,
            str(helper),
            "--archive-dir",
            str(archive),
            "--name",
            "archive",
            "--server",
        ]

        def read_server_payload(
            process: subprocess.Popen[str],
            protocol_stream: Any,
            expected_request_id: str | None,
        ) -> dict[str, Any]:
            if process.stdout is None:
                raise RuntimeError("LogCloud query server stdout pipe is unavailable")
            deadline = time.monotonic() + self.timeout
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"LogCloud query server response exceeded {self.timeout}s"
                    )
                ready, _, _ = select.select([process.stdout], [], [], remaining)
                if not ready:
                    continue
                line = process.stdout.readline()
                if not line:
                    raise RuntimeError(
                        f"LogCloud query server exited with {process.poll()}"
                    )
                protocol_stream.write(line)
                protocol_stream.flush()
                try:
                    payload = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if expected_request_id is None:
                    if payload.get("event") == "ready":
                        return payload
                    continue
                if payload.get("request_id") != expected_request_id:
                    continue
                if payload.get("error_type"):
                    raise RuntimeError(
                        "LogCloud query server failed: "
                        f"{payload['error_type']}: {payload.get('error_message', '')}"
                    )
                return payload

        process: subprocess.Popen[str] | None = None
        stderr_stream: Any | None = None
        protocol_stream: Any | None = None
        self.emit(
            "stage_start",
            case_id=case["case_id"],
            stage="query_server_start",
            command=" ".join(q(part) for part in server_command),
        )
        server_started = time.perf_counter()
        try:
            stderr_stream = stderr_path.open("w", encoding="utf-8")
            protocol_stream = protocol_path.open("w", encoding="utf-8")
            process = subprocess.Popen(
                server_command,
                cwd=archive,
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=stderr_stream,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                start_new_session=True,
            )
            read_server_payload(process, protocol_stream, None)
            self.emit(
                "stage_finish",
                case_id=case["case_id"],
                stage="query_server_start",
                returncode=0,
                elapsed_s=round(time.perf_counter() - server_started, 6),
                timed_out=False,
            )
            if process.stdin is None:
                raise RuntimeError("LogCloud query server stdin pipe is unavailable")
            for index in range(warmups + repetitions):
                cleared, state = self.clear_cache()
                cache_states.append(state)
                if not cleared and not self.args.allow_warm_cache:
                    raise Unsupported(
                        "Cannot clear OS page cache before each LogCloud query; "
                        "rerun with --allow-warm-cache to record warm-cache queries"
                    )
                request_id = f"{case['case_id']}:{index + 1}"
                request = {
                    "request_id": request_id,
                    "instance": instance,
                    "result_limit": result_limit,
                    "candidate_limit": candidate_limit,
                    "max_candidate_limit": record_count,
                    "include_rows": materializes_rows,
                }
                self.emit(
                    "stage_start",
                    case_id=case["case_id"],
                    stage=f"query_{case['query_id']}_{index + 1}",
                    command=(
                        "persistent LogCloud search request; "
                        f"result_limit={result_limit}; candidate_limit={candidate_limit}"
                    ),
                )
                process.stdin.write(
                    json.dumps(request, ensure_ascii=False, sort_keys=True) + "\n"
                )
                process.stdin.flush()
                payload = read_server_payload(
                    process, protocol_stream, request_id
                )
                self.emit(
                    "stage_finish",
                    case_id=case["case_id"],
                    stage=f"query_{case['query_id']}_{index + 1}",
                    returncode=0,
                    elapsed_s=round(
                        float(payload["search_elapsed_ms"]) / 1000, 6
                    ),
                    timed_out=False,
                )
                if index >= warmups:
                    elapsed_ms.append(float(payload["search_elapsed_ms"]))
                    counts.append(int(payload["count"]))
                    returned_counts.append(int(payload["returned_count"]))
                    candidate_limits_used.append(
                        int(payload["candidate_limit_used"])
                    )
                    digests.append(str(payload["result_digest"]))
                    record_digests.append(str(payload["record_digest"]))
                    peak_rss_values.append(int(payload["peak_rss_kib"]))
        finally:
            if process is not None:
                if process.poll() is None:
                    try:
                        if process.stdin is not None:
                            process.stdin.write('{"command":"shutdown"}\n')
                            process.stdin.flush()
                        process.wait(timeout=10)
                    except (BrokenPipeError, subprocess.TimeoutExpired):
                        os.killpg(process.pid, signal.SIGTERM)
                        try:
                            process.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            os.killpg(process.pid, signal.SIGKILL)
                            process.wait()
                if process.stdin is not None:
                    process.stdin.close()
                if process.stdout is not None:
                    process.stdout.close()
            if protocol_stream is not None:
                protocol_stream.close()
            if stderr_stream is not None:
                stderr_stream.close()

        stable = (
            bool(counts)
            and len(set(counts)) == 1
            and len(set(returned_counts)) == 1
            and len(set(digests)) == 1
            and len(set(record_digests)) == 1
        )
        correct = (
            stable
            and counts[0] == expected_count
            and returned_counts[0] == expected_count
            and (
                (is_point_lookup and record_digests[0] == query["expected_record_digest"])
                or (is_limited and not is_point_lookup)
                or digests[0] == str(query["baseline_digest"])
            )
        )
        archive_size = total_size(
            [
                archive / "input_parts",
                *(archive / f"archive.{suffix}" for suffix in ("maui", "kauai", "oahu", "hawaii")),
            ]
        )
        backend_note = (
            "persistent native LogCloud client; query latency is reported inside "
            "the resident process around search_index_logcloud only; startup, "
            "JSON transport and correctness validation are excluded"
        )
        return {
            "status": "FAILED_CORRECTNESS" if correct is False else "OK",
            "stage": "query",
            "raw_size_bytes": input_file.stat().st_size,
            "line_count": line_count,
            "query_n": repetitions,
            **query_latency_metrics(elapsed_ms),
            "peak_rss_kib": max(peak_rss_values, default=""),
            "correct": correct,
            "cache_clear": "; ".join(sorted(set(cache_states))),
            "notes": (
                f"LogCloud query backend: {backend_note}; semantics="
                f"{query_result_semantics(case['query_id'], str(query.get('kind', '')), top_k)}; "
                f"returned_count={returned_counts[0] if returned_counts else 'unknown'}; "
                f"matched_count={counts[0] if counts else 'unknown'}; "
                f"frozen raw baseline={query['baseline_count']}; "
                f"initial_candidate_limit={candidate_limit}; "
                f"candidate_limit_used={candidate_limits_used[0] if candidate_limits_used else 'unknown'}; "
                f"archive_size_bytes={archive_size}; "
                f"query_instance_id={query['query_instance_id']}."
            ),
        }

    def run_logcloud(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        if case["experiment"] == "query":
            return self.run_logcloud_query(case, method, input_file, work)
        method_dir = self.method_root(method)
        python = self.python_command(method, method_dir)
        pythonpath = self.method_pythonpath(method, method_dir)
        driver = self.root / "experiment_suite/logcloud_adapter.py"
        name = "archive"
        batch_lines = int(method.get("defaults", {}).get("batch_lines", 65_536))
        command = (
            f"{self.env_prefix(pythonpath)}{python} {q(driver)} "
            f"--input {q(input_file)} --output-dir {q(work)} "
            f"--name {q(name)} --batch-lines {batch_lines}"
        )
        compress = self.run_command(case, "compress", command, work)
        artifacts = [
            work / "input_parts",
            *(work / f"{name}.{suffix}" for suffix in ("maui", "kauai", "oahu", "hawaii")),
        ]
        missing = [str(path) for path in artifacts if total_size([path]) <= 0]
        if missing:
            raise RuntimeError("LogCloud did not create non-empty artifacts: " + ", ".join(missing))
        return self.base_metrics(
            input_file,
            method,
            artifacts,
            compress,
            notes=(
                "Plain-text to sharded Parquet conversion is included in compression time. Compressed size "
                "includes all Parquet shards and Maui/Kauai/Oahu/Hawaii index files. The public LogCloud code does not "
                "provide a complete log reconstruction API, so decompression and byte-correctness fields are blank."
            ),
        )

    def run_logzip(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        method_dir = self.method_root(method)
        defaults = method.get("defaults", {})
        out_dir = work / "zip_out"
        tmp_dir = work / "tmp"
        out_dir.mkdir(parents=True, exist_ok=True)
        tmp_dir.mkdir(parents=True, exist_ok=True)
        offline_training = case.get("_logzip_offline_training")
        if offline_training is None:
            offline_training = self.ensure_logzip_offline_templates(
                case, method, input_file
            )
        templates = Path(offline_training["templates"])
        # Template matching is part of compression. The cached Drain structured
        # CSV is not passed because every external partition must follow the
        # same compression-only path after one shared training stage.
        structured_csv = None
        driver = self.logzip_driver_script(work)
        python = self.python_command(method, method_dir)
        pythonpath = self.method_pythonpath(method, method_dir, [method_dir])
        env = self.env_prefix(pythonpath)
        kernel = str(defaults.get("kernel", "bz2"))
        level = int(defaults.get("level", 3))
        match_workers = int(defaults.get("match_workers", self.config["defaults"].get("threads", 1)))
        outname = f"{slug(case['dataset'])}.logzip"
        archive = out_dir / f"{outname}.tar.{kernel}"
        command = (
            f"{env}{python} {q(driver)} "
            f"--input {q(input_file)} --templates {q(templates)} "
            f"--outdir {q(out_dir)} --tmp-dir {q(tmp_dir)} --outname {q(outname)} "
            f"--kernel {q(kernel)} --level {level} --match-workers {match_workers} "
            f"--logformat {q(defaults.get('logformat', '<Content>'))}"
            + (f" --structured-csv {q(structured_csv)}" if structured_csv else "")
        )
        compress = self.run_command(case, "compress", command, work)
        restored = work / f"{slug(case['dataset'])}.restored.log"
        decompressor = self.suite / "logzip_decompress.py"
        decompress_command = (
            f"{env}{python} {q(decompressor)} --archive {q(archive)} "
            f"--output {q(restored)} --logformat {q(defaults.get('logformat', '<Content>'))}"
        )
        decompress = self.run_command(
            case, "decompress", decompress_command, work
        )
        count_model = (
            not case.get("_external_partition")
            or int(case.get("_external_partition_index", 0)) == 0
        )
        metrics = self.base_metrics(
            input_file,
            method,
            [archive],
            compress,
            decompress,
            restored,
            include_paths=[templates] if count_model else [],
            notes=(
                "LogZip compression reuses one offline template profile; template training time and RSS are "
                "reported separately and excluded from compression throughput/RSS. Compressed size includes "
                "the shared template file once per parameter condition. Decompression implements the inverse "
                "transformation described in the Logzip paper: "
                "split fields are merged, parameter ids are decoded, parameters are substituted into templates, "
                "and records are emitted in EventId order. The public LogZip source does not include this restore "
                f"path. template_cache_hit={str(bool(offline_training['cache_hit'])).lower()}, "
                f"template_signature={offline_training['signature_sha256']}."
                f" match_workers={match_workers}."
            ),
        )
        metrics["training_time_s"] = float(offline_training["training_time_s"])
        metrics["training_peak_rss_kib"] = offline_training.get("training_peak_rss_kib") or ""
        metrics["model_size_bytes"] = int(offline_training["model_size_bytes"])
        metrics["model_reused"] = True
        return metrics

    def logzip_template_candidates(self, case: dict[str, Any], method: dict[str, Any]) -> list[Path]:
        defaults = method.get("defaults", {})
        dataset = case["dataset"]
        cli_name = self.datasets[dataset].get("cli_name", dataset)
        names = [
            f"{dataset}_templates.txt",
            f"{cli_name}_templates.txt",
            f"{dataset}.templates.txt",
            f"{cli_name}.templates.txt",
            f"{dataset}.txt",
            f"{cli_name}.txt",
            f"{dataset}/templates.txt",
            f"{cli_name}/templates.txt",
            f"{dataset}/template.col",
            f"{cli_name}/template.col",
        ]
        candidates: list[Path] = []
        explicit = defaults.get("templates_path")
        if explicit:
            path = Path(str(explicit))
            candidates.append(path if path.is_absolute() else self.root / path)
        templates_dir = defaults.get("templates_dir")
        if templates_dir:
            base = Path(str(templates_dir))
            base = base if base.is_absolute() else self.root / base
            candidates.extend(base / name for name in names)
        return candidates

    def render_logzip_template_command(
        self,
        command: str,
        case: dict[str, Any],
        input_file: Path,
        output_file: Path,
        work: Path,
    ) -> str:
        replacements = {
            "input": q(input_file),
            "output": q(output_file),
            "dataset": q(case["dataset"]),
            "work": q(work),
            "root": q(self.root),
        }
        rendered = command
        for key, value in replacements.items():
            rendered = rendered.replace("{" + key + "}", value)
        return rendered

    def logzip_drain_template_script(self, work: Path) -> Path:
        script = work / "logzip_drain_templates.py"
        if script.exists():
            return script
        script.write_text(
            r'''#!/usr/bin/env python3
import argparse
import csv
from pathlib import Path

from logparser.Drain import LogParser


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--outdir", required=True)
    parser.add_argument("--logformat", default="<Content>")
    parser.add_argument("--depth", type=int, default=4)
    parser.add_argument("--st", type=float, default=0.4)
    args = parser.parse_args()

    input_path = Path(args.input).resolve()
    outdir = Path(args.outdir).resolve()
    outdir.mkdir(parents=True, exist_ok=True)
    parser_obj = LogParser(
        log_format=args.logformat,
        indir=str(input_path.parent),
        outdir=str(outdir),
        depth=args.depth,
        st=args.st,
        rex=[],
    )
    parser_obj.parse(input_path.name)
    csv_path = outdir / f"{input_path.name}_templates.csv"
    if not csv_path.is_file():
        raise SystemExit(f"Drain did not create templates CSV: {csv_path}")
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with csv_path.open(newline="", encoding="utf-8", errors="replace") as source, output.open("w", encoding="utf-8") as target:
        reader = csv.DictReader(source)
        for row in reader:
            template = (row.get("EventTemplate") or "").strip()
            if template:
                target.write(template + "\n")
    if output.stat().st_size <= 0:
        raise SystemExit("Drain produced an empty template list")


if __name__ == "__main__":
    main()
''',
            encoding="utf-8",
        )
        script.chmod(0o755)
        return script

    def ensure_logzip_templates(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> tuple[Path, StageResult | None, Path | None]:
        for candidate in self.logzip_template_candidates(case, method):
            if candidate.is_file() and candidate.stat().st_size > 0:
                return candidate, None, None

        defaults = method.get("defaults", {})
        generated = work / "templates.txt"
        command_template = str(defaults.get("template_command", "")).strip()
        if command_template:
            command = self.render_logzip_template_command(command_template, case, input_file, generated, work)
            template_stage = self.run_command(case, "generate_templates", command, work)
            if generated.is_file() and generated.stat().st_size > 0:
                return generated, template_stage, None
            raise RuntimeError(f"LogZip template_command completed but did not create {generated}")

        method_dir = self.method_root(method)
        python = self.python_command(method, method_dir)
        pythonpath = self.method_pythonpath(method, method_dir)
        script = self.logzip_drain_template_script(work)
        command = (
            f"{self.env_prefix(pythonpath)}{python} {q(script)} "
            f"--input {q(input_file)} --output {q(generated)} --outdir {q(work / 'logparser_out')} "
            f"--logformat {q(defaults.get('logformat', '<Content>'))} "
            f"--depth {int(defaults.get('parser_depth', 4))} --st {float(defaults.get('parser_st', 0.4))}"
        )
        try:
            template_stage = self.run_command(case, "generate_templates_drain", command, work)
        except RuntimeError as exc:
            raise MissingDependency(
                "LogZip needs templates. Configure defaults.templates_dir/defaults.template_command "
                "or install/configure logpai/logparser Drain in the selected Python environment."
            ) from exc
        if generated.is_file() and generated.stat().st_size > 0:
            structured_csv = work / "logparser_out" / f"{input_file.name}_structured.csv"
            if not structured_csv.is_file() or structured_csv.stat().st_size <= 0:
                raise RuntimeError(
                    "Drain generated templates but did not create its structured CSV: "
                    + str(structured_csv)
                )
            return generated, template_stage, structured_csv
        raise RuntimeError(f"LogZip Drain generation completed but did not create {generated}")

    def ensure_logzip_offline_templates(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> dict[str, Any]:
        for candidate in self.logzip_template_candidates(case, method):
            if candidate.is_file() and candidate.stat().st_size > 0:
                signature = hashlib.sha256(
                    json.dumps(
                        {
                            "cache_version": LOGZIP_TEMPLATE_CACHE_VERSION,
                            "templates": str(candidate.resolve()),
                            "templates_sha256": self.cached_sha256_file(candidate),
                        },
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode("utf-8")
                ).hexdigest()
                return {
                    "templates": candidate,
                    "training_time_s": 0.0,
                    "training_peak_rss_kib": None,
                    "model_size_bytes": candidate.stat().st_size,
                    "cache_hit": True,
                    "signature_sha256": signature,
                }

        defaults = method.get("defaults", {})
        signature_payload = {
            "cache_version": LOGZIP_TEMPLATE_CACHE_VERSION,
            "dataset": case["dataset"],
            "effective_input_sha256": self.cached_sha256_file(input_file),
            "parser": defaults.get("parser", "drain"),
            "parser_depth": int(defaults.get("parser_depth", 4)),
            "parser_st": float(defaults.get("parser_st", 0.4)),
            "logformat": defaults.get("logformat", "<Content>"),
            "template_command": str(defaults.get("template_command", "")),
        }
        signature = hashlib.sha256(
            json.dumps(signature_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        cache = (
            self.logzip_template_cache
            / f"v{LOGZIP_TEMPLATE_CACHE_VERSION}"
            / slug(case["dataset"])
            / signature[:24]
        )
        cache.mkdir(parents=True, exist_ok=True)
        templates = cache / "templates.txt"
        ready = cache / "READY.json"
        lock = cache / "LOCK"
        with lock.open("a+") as lock_stream:
            fcntl.flock(lock_stream.fileno(), fcntl.LOCK_EX)
            if ready.is_file() and templates.is_file() and templates.stat().st_size > 0:
                try:
                    metadata = json.loads(ready.read_text("utf-8"))
                except (OSError, json.JSONDecodeError):
                    metadata = {}
                if metadata.get("signature_sha256") == signature:
                    return {
                        "templates": templates,
                        "training_time_s": float(metadata["training_time_s"]),
                        "training_peak_rss_kib": metadata.get("training_peak_rss_kib"),
                        "model_size_bytes": int(metadata["model_size_bytes"]),
                        "cache_hit": True,
                        "signature_sha256": signature,
                    }

            generated, training, _ = self.ensure_logzip_templates(
                case, method, input_file, cache
            )
            if generated.resolve() != templates.resolve():
                shutil.copy2(generated, templates)
            if not templates.is_file() or templates.stat().st_size <= 0:
                raise RuntimeError("LogZip offline training produced no templates")
            training_time_s = training.elapsed_s if training is not None else 0.0
            training_peak_rss_kib = training.peak_rss_kib if training is not None else None
            metadata = {
                **signature_payload,
                "signature_sha256": signature,
                "training_time_s": training_time_s,
                "training_peak_rss_kib": training_peak_rss_kib,
                "model_size_bytes": templates.stat().st_size,
            }
            temporary_ready = cache / "READY.json.tmp"
            temporary_ready.write_text(
                json.dumps(metadata, ensure_ascii=False, indent=2), "utf-8"
            )
            temporary_ready.replace(ready)
            return {
                "templates": templates,
                "training_time_s": training_time_s,
                "training_peak_rss_kib": training_peak_rss_kib,
                "model_size_bytes": templates.stat().st_size,
                "cache_hit": False,
                "signature_sha256": signature,
            }

    def logzip_driver_script(self, work: Path) -> Path:
        script = work / "run_logzip.py"
        if script.exists():
            return script
        script.write_text(
            r'''#!/usr/bin/env python3
import argparse
import ast
import hashlib
import json
import re
from pathlib import Path

import pandas as pd

from logzip.logzipper import Ziplog


def exact_parameter_list(content, template, pattern_cache):
    """Extract one lossless value for every literal <*> in a Drain template."""
    cached = pattern_cache.get(template)
    if cached is None:
        parts = template.split("<*>")
        pattern = re.compile(
            "^" + "(.*?)".join(re.escape(part) for part in parts) + "$",
            re.DOTALL,
        )
        cached = (pattern, len(parts) - 1)
        pattern_cache[template] = cached
    pattern, parameter_count = cached
    match = pattern.fullmatch(content)
    if match is None:
        return None
    parameters = list(match.groups())
    if len(parameters) != parameter_count:
        raise RuntimeError(
            f"Expected {parameter_count} parameters but extracted {len(parameters)}"
        )
    return parameters


def write_reconstruction_metadata(input_path, tmp_dir):
    payload = Path(input_path).read_bytes()
    endings = []
    records = []
    cursor = 0
    for match in re.finditer(rb"\r\n|\n|\r", payload):
        records.append(payload[cursor:match.start()])
        ending = match.group(0)
        endings.append({b"\n": "LF", b"\r\n": "CRLF", b"\r": "CR"}[ending])
        cursor = match.end()
    if cursor < len(payload):
        records.append(payload[cursor:])
        endings.append("NONE")
    runs = []
    for ending in endings:
        if runs and runs[-1][0] == ending:
            runs[-1][1] += 1
        else:
            runs.append([ending, 1])
    metadata = {
        "version": 1,
        "record_count": len(endings),
        "line_endings_rle": runs,
        "input_sha256": hashlib.sha256(payload).hexdigest(),
    }
    destination = Path(tmp_dir) / "logzip_reconstruction.json"
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        json.dumps(metadata, ensure_ascii=True, separators=(",", ":")),
        encoding="utf-8",
    )
    if len(records) != len(endings):
        raise RuntimeError(
            f"Input record/line-ending mismatch: {len(records)} records, "
            f"{len(endings)} endings"
        )
    decoded = []
    for index, record in enumerate(records, start=1):
        try:
            decoded.append(record.decode("utf-8"))
        except UnicodeDecodeError as exc:
            raise RuntimeError(
                f"Input record {index} is not UTF-8 and cannot be represented by Logzip"
            ) from exc
    return decoded


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--templates", required=True)
    parser.add_argument("--outdir", required=True)
    parser.add_argument("--tmp-dir", required=True)
    parser.add_argument("--outname", required=True)
    parser.add_argument("--kernel", default="bz2")
    parser.add_argument("--level", type=int, default=3)
    parser.add_argument("--match-workers", type=int, default=1)
    parser.add_argument("--logformat", default="<Content>")
    parser.add_argument("--structured-csv")
    args = parser.parse_args()

    input_records = write_reconstruction_metadata(args.input, args.tmp_dir)
    input_record_count = len(input_records)

    zipper = Ziplog(
        logformat=args.logformat,
        outdir=args.outdir,
        outname=args.outname,
        kernel=args.kernel,
        tmp_dir=args.tmp_dir,
        level=args.level,
        match_workers=args.match_workers,
    )
    if args.structured_csv:
        structured = pd.read_csv(
            args.structured_csv,
            dtype={
                "LineId": str,
                "Content": str,
                "EventId": str,
                "EventTemplate": str,
            },
            keep_default_na=False,
            converters={
                "ParameterList": lambda value: ast.literal_eval(value) if value else [],
            },
        )
        required = {"LineId", "Content", "EventId", "EventTemplate", "ParameterList"}
        missing = sorted(required.difference(structured.columns))
        if missing:
            raise RuntimeError(f"Structured CSV is missing columns: {missing}")
        if len(structured) != input_record_count:
            raise RuntimeError(
                f"Structured CSV has {len(structured)} records but input has {input_record_count}"
            )
        expected_line_ids = [str(index) for index in range(1, input_record_count + 1)]
        if structured["LineId"].tolist() != expected_line_ids:
            raise RuntimeError("Structured CSV LineId values do not preserve complete input order")
        # Drain strips edge whitespace before writing its structured CSV.
        # Represent those bytes as small leading/trailing parameters shared by
        # the original EventId instead of sending every affected full record to
        # the expensive raw fallback path.
        drain_contents = list(structured["Content"])
        edge_requirements = {}
        for event_id, drain_content, source_content in zip(
            structured["EventId"], drain_contents, input_records, strict=True
        ):
            if source_content != drain_content and source_content.strip() == drain_content:
                leading = len(source_content) - len(source_content.lstrip())
                trailing = len(source_content) - len(source_content.rstrip())
                needs = edge_requirements.setdefault(event_id, [False, False])
                needs[0] = needs[0] or leading > 0
                needs[1] = needs[1] or trailing > 0
        structured["Content"] = input_records
        # LogPAI Drain's historical get_parameter_list regex (``<.{1,5}>``)
        # can merge adjacent <*> placeholders.  Recompute the values from
        # Content and EventTemplate so Logzip stores one lossless parameter per
        # placeholder and the inverse transform is unambiguous.
        pattern_cache = {}
        raw_event_id = "__LOGZIP_RAW__"
        existing_event_ids = set(structured["EventId"])
        while raw_event_id in existing_event_ids:
            raw_event_id += "_"
        event_ids = []
        event_templates = []
        parameter_lists = []
        raw_fallback_count = 0
        edge_adjusted_count = 0
        for event_id, content, template in zip(
            structured["EventId"],
            structured["Content"],
            structured["EventTemplate"],
            strict=True,
        ):
            leading_parameter, trailing_parameter = edge_requirements.get(
                event_id, (False, False)
            )
            adjusted_template = (
                ("<*>" if leading_parameter else "")
                + template
                + ("<*>" if trailing_parameter else "")
            )
            parameters = exact_parameter_list(
                content, adjusted_template, pattern_cache
            )
            if parameters is None:
                # Drain normalizes whitespace while parsing.  If that changed
                # a literal part of the message, retain the entire Content as
                # one raw parameter instead of silently losing bytes.
                event_ids.append(raw_event_id)
                event_templates.append("<*>")
                parameter_lists.append([content])
                raw_fallback_count += 1
            else:
                event_ids.append(event_id)
                event_templates.append(adjusted_template)
                parameter_lists.append(parameters)
                if adjusted_template != template:
                    edge_adjusted_count += 1
        structured["EventId"] = event_ids
        structured["EventTemplate"] = event_templates
        structured["ParameterList"] = parameter_lists
        if raw_fallback_count:
            print(
                f"Stored {raw_fallback_count} records as lossless raw parameters "
                "because Drain normalized literal text."
            )
        if edge_adjusted_count:
            print(
                f"Stored edge whitespace as compact parameters for "
                f"{edge_adjusted_count} records."
            )
        zipper.zip_dataframe(structured)
    else:
        zipper.zip_file(args.input, args.templates)


if __name__ == "__main__":
    main()
''',
            encoding="utf-8",
        )
        script.chmod(0o755)
        return script

    def seven_zip_wrapper_dir(self, run_tmp: Path) -> Path:
        """Provide the small subset of 7z/7za used by LogReducer and LogShrink."""
        wrapper_dir = run_tmp / "bin"
        wrapper_dir.mkdir(exist_ok=True)
        native_candidates = [
            *(Path(found) for name in ("7z", "7za", "7zz") if (found := shutil.which(name))),
            *(Path(sys.executable).parent / name for name in ("7z", "7za", "7zz")),
            *(Path.home() / ".local" / "bin" / name for name in ("7z", "7za", "7zz")),
        ]
        native_7zip = next((path for path in native_candidates if path.is_file()), None)
        if native_7zip is not None:
            for name in ("7z", "7za"):
                (wrapper_dir / name).symlink_to(native_7zip)
            return wrapper_dir
        wrapper = wrapper_dir / "7z-wrapper.py"
        wrapper.write_text(
            """#!/usr/bin/env python3
import glob
import os
import sys
import tarfile

args = sys.argv[1:]
if not args:
    raise SystemExit(2)
if args[0] == "a":
    output = args[1]
    if not output.lower().endswith(".7z"):
        output = output.rstrip(os.sep) + ".7z"
    inputs = []
    for item in args[2:]:
        if item.startswith("-"):
            continue
        matches = glob.glob(item)
        inputs.extend(matches or [item])
    with tarfile.open(output, "w:xz") as archive:
        for path in inputs:
            if os.path.exists(path):
                archive.add(path, arcname=os.path.basename(path))
    raise SystemExit(0)
if args[0] == "x":
    archive_path = args[1]
    output_dir = "."
    for item in args[2:]:
        if item.startswith("-o"):
            output_dir = item[2:]
    os.makedirs(output_dir, exist_ok=True)
    with tarfile.open(archive_path, "r:*") as archive:
        archive.extractall(output_dir)
    raise SystemExit(0)
raise SystemExit(2)
""",
            "utf-8",
        )
        wrapper.chmod(0o755)
        for name in ("7z", "7za"):
            link = wrapper_dir / name
            if link.exists():
                link.unlink()
            link.symlink_to(wrapper)
        return wrapper_dir

    def ensure_logreducer_offline_templates(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> dict[str, Any]:
        method_dir = self.method_root(method)
        cli_name = self.datasets[case["dataset"]].get("cli_name", case["dataset"])
        header_length = int(method.get("defaults", {}).get("header_length", 5))
        training_script = method_dir / "training.py"
        signature_payload = {
            "cache_version": LOGREDUCER_TEMPLATE_CACHE_VERSION,
            "dataset": case["dataset"],
            "cli_name": cli_name,
            "effective_input_sha256": self.cached_sha256_file(input_file),
            "header_length": header_length,
            "training_script_sha256": (
                self.cached_sha256_file(training_script)
                if training_script.is_file()
                else "missing"
            ),
        }
        signature = hashlib.sha256(
            json.dumps(signature_payload, sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )
        ).hexdigest()
        cache = (
            self.logreducer_template_cache
            / f"v{LOGREDUCER_TEMPLATE_CACHE_VERSION}"
            / slug(case["dataset"])
            / signature[:24]
        )
        template_dir = cache / "templates"
        staged_input = cache / f"{cli_name}.log"
        ready = cache / "READY.json"
        lock = cache / "LOCK"
        cache.mkdir(parents=True, exist_ok=True)
        with lock.open("a+") as lock_stream:
            fcntl.flock(lock_stream.fileno(), fcntl.LOCK_EX)
            if ready.is_file() and total_size([template_dir]) > 0:
                try:
                    metadata = json.loads(ready.read_text("utf-8"))
                except (OSError, json.JSONDecodeError):
                    metadata = {}
                if metadata.get("signature_sha256") == signature:
                    return {
                        "templates": template_dir,
                        "training_time_s": float(metadata["training_time_s"]),
                        "training_peak_rss_kib": metadata.get(
                            "training_peak_rss_kib"
                        ),
                        "model_size_bytes": int(metadata["model_size_bytes"]),
                        "cache_hit": True,
                        "signature_sha256": signature,
                    }

            if template_dir.exists():
                shutil.rmtree(template_dir)
            template_dir.mkdir(parents=True)
            if staged_input.exists() or staged_input.is_symlink():
                staged_input.unlink()
            staged_input.symlink_to(input_file.resolve())
            python = self.python_command(method, method_dir)
            env = self.env_prefix(self.method_pythonpath(method, method_dir))
            training_case = {
                **case,
                "case_id": (
                    f"_logreducer_offline_train__{slug(case['dataset'])}__"
                    f"{signature[:12]}"
                ),
            }
            training = self.run_command(
                training_case,
                "train_templates",
                f"{env}{python} training.py -I {q(staged_input)} "
                f"-T {q(template_dir)} -L {header_length}",
                method_dir,
            )
            if total_size([template_dir]) <= 0:
                raise RuntimeError("LogReducer offline training produced no templates")
            metadata = {
                **signature_payload,
                "signature_sha256": signature,
                "training_time_s": training.elapsed_s,
                "training_peak_rss_kib": training.peak_rss_kib,
                "model_size_bytes": total_size([template_dir]),
            }
            temporary_ready = cache / "READY.json.tmp"
            temporary_ready.write_text(
                json.dumps(metadata, ensure_ascii=False, indent=2), "utf-8"
            )
            temporary_ready.replace(ready)
            return {
                "templates": template_dir,
                "training_time_s": training.elapsed_s,
                "training_peak_rss_kib": training.peak_rss_kib,
                "model_size_bytes": total_size([template_dir]),
                "cache_hit": False,
                "signature_sha256": signature,
            }

    def run_logreducer(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        method_dir = self.method_root(method)
        offline_training = case.get("_logreducer_offline_training")
        if offline_training is None:
            offline_training = self.ensure_logreducer_offline_templates(
                case, method, input_file
            )
        template_dir = Path(offline_training["templates"])
        run_tmp = self.ascii_stage_dir(case)
        wrapper_dir = self.seven_zip_wrapper_dir(run_tmp)
        cli_name = self.datasets[case["dataset"]].get("cli_name", case["dataset"])
        staged_input = run_tmp / f"{cli_name}.log"
        staged_input.symlink_to(input_file.resolve())
        archive_dir = run_tmp / "archive"
        restored = run_tmp / f"{cli_name}.restored.log"
        archive_dir.mkdir()
        python = self.python_command(method, method_dir)
        env = self.env_prefix(self.method_pythonpath(method, method_dir))
        env = f"{env}PATH={q(wrapper_dir)}:$PATH "
        compress = self.run_command(
            case,
            "compress",
            f"{env}{python} LogReducer.py -I {q(staged_input)} -T {q(template_dir)} -O {q(archive_dir)}",
            method_dir,
        )
        compression_wall_time_s = compress.elapsed_s
        compression_paper_time_s = logreducer_paper_compression_seconds(compress.stdout_path)
        compress.elapsed_s = compression_paper_time_s
        decompress = self.run_command(
            case,
            "decompress",
            f"{env}{python} LogRestore.py -I {q(archive_dir)} -T {q(template_dir)} -O {q(restored)}",
            method_dir,
        )
        count_model = (
            not case.get("_external_partition")
            or int(case.get("_external_partition_index", 0)) == 0
        )
        metrics = self.base_metrics(
            input_file,
            method,
            [archive_dir],
            compress,
            decompress,
            restored,
            include_paths=[template_dir] if count_model else [],
            notes=(
                "LogReducer reuses one offline template profile trained on the complete effective dataset; "
                "training time and RSS are reported separately and excluded from compression throughput/RSS. "
                "Compressed size includes the shared templates once per parameter condition. "
                "Compression time uses the FAST'21 paper timing protocol: the sum of worker-thread "
                f"times reported as 'thread accum time' ({compression_paper_time_s:.6f}s); "
                "throughput remains in the suite-wide MiB/s unit; "
                f"external process wall-clock was {compression_wall_time_s:.6f}s. "
                f"template_cache_hit={str(bool(offline_training['cache_hit'])).lower()}, "
                f"template_signature={offline_training['signature_sha256']}."
            ),
        )
        metrics["compression_wall_time_s"] = compression_wall_time_s
        metrics["training_time_s"] = float(offline_training["training_time_s"])
        metrics["training_peak_rss_kib"] = (
            offline_training.get("training_peak_rss_kib") or ""
        )
        metrics["model_size_bytes"] = int(offline_training["model_size_bytes"])
        metrics["model_reused"] = True
        return metrics

    def ensure_logshrink_offline_templates(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> dict[str, Any]:
        method_dir = self.method_root(method)
        python_dir = method_dir / "python_compression"
        cli_name = self.datasets.get(case["dataset"], {}).get(
            "cli_name", case["dataset"]
        )
        if cli_name not in method.get("supported_datasets", []):
            raise Unsupported(
                f"LogShrink validated templates/header settings are not configured for {case['dataset']}"
            )
        training_script = python_dir / "parser" / "training.py"
        signature_payload = {
            "cache_version": LOGSHRINK_TEMPLATE_CACHE_VERSION,
            "dataset": case["dataset"],
            "cli_name": cli_name,
            "effective_input_sha256": self.cached_sha256_file(input_file),
            "header_length": 0,
            "training_script_sha256": (
                self.cached_sha256_file(training_script)
                if training_script.is_file()
                else "missing"
            ),
        }
        signature = hashlib.sha256(
            json.dumps(signature_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        cache = (
            self.logshrink_template_cache
            / f"v{LOGSHRINK_TEMPLATE_CACHE_VERSION}"
            / slug(case["dataset"])
            / signature[:24]
        )
        template_root = cache / "templates"
        template_dir = template_root / cli_name
        normalized_input = cache / f"{cli_name}.log"
        framing_metadata = cache / "training-framing.json"
        ready = cache / "READY.json"
        lock = cache / "LOCK"
        cache.mkdir(parents=True, exist_ok=True)
        with lock.open("a+") as lock_stream:
            fcntl.flock(lock_stream.fileno(), fcntl.LOCK_EX)
            if ready.is_file() and total_size([template_dir]) > 0:
                try:
                    metadata = json.loads(ready.read_text("utf-8"))
                except (OSError, json.JSONDecodeError):
                    metadata = {}
                if metadata.get("signature_sha256") == signature:
                    return {
                        "templates": template_dir,
                        "training_time_s": float(metadata["training_time_s"]),
                        "training_peak_rss_kib": metadata.get("training_peak_rss_kib"),
                        "model_size_bytes": int(metadata["model_size_bytes"]),
                        "cache_hit": True,
                        "signature_sha256": signature,
                    }

            template_dir.mkdir(parents=True, exist_ok=True)
            python = self.python_command(method, method_dir)
            pythonpath = self.method_pythonpath(method, method_dir, [cache])
            env = self.env_prefix(pythonpath)
            configured_python = Path(self.method_python(method, method_dir))
            if configured_python.is_absolute():
                env = f"{env}PATH={q(configured_python.parent)}:$PATH "
            training_command = (
                "set -o pipefail && "
                f"{q(sys.executable)} {q(self.suite / 'logshrink_newline_adapter.py')} --capture "
                f"--reference {q(input_file)} --target {q(normalized_input)} "
                f"--metadata {q(framing_metadata)} && "
                f"{env}{python} {q(training_script)} -I {q(normalized_input)} "
                f"-T {q(template_dir)} -L 0"
            )
            training_case = {
                **case,
                "case_id": (
                    f"_logshrink_offline_train__{slug(case['dataset'])}__"
                    f"{signature[:12]}"
                ),
            }
            training = self.run_command(
                training_case,
                "train_templates",
                training_command,
                python_dir,
            )
            if total_size([template_dir]) <= 0:
                raise RuntimeError("LogShrink offline training produced no templates")
            metadata = {
                **signature_payload,
                "signature_sha256": signature,
                "training_time_s": training.elapsed_s,
                "training_peak_rss_kib": training.peak_rss_kib,
                "model_size_bytes": total_size([template_dir]),
            }
            temporary_ready = cache / "READY.json.tmp"
            temporary_ready.write_text(
                json.dumps(metadata, ensure_ascii=False, indent=2), "utf-8"
            )
            temporary_ready.replace(ready)
            return {
                "templates": template_dir,
                "training_time_s": training.elapsed_s,
                "training_peak_rss_kib": training.peak_rss_kib,
                "model_size_bytes": total_size([template_dir]),
                "cache_hit": False,
                "signature_sha256": signature,
            }

    def logshrink_compress_command(
        self,
        *,
        method: dict[str, Any],
        dataset: str,
        input_dir: Path,
        archive_root: Path,
        template_dir: Path,
        wrapper_dir: Path,
        run_tmp: Path,
    ) -> str:
        method_dir = self.method_root(method)
        defaults = method["defaults"]
        python = self.python_command(method, method_dir)
        env = self.env_prefix(self.method_pythonpath(method, method_dir, [run_tmp]))
        configured_python = Path(self.method_python(method, method_dir))
        if configured_python.is_absolute():
            env = f"{env}PATH={q(wrapper_dir)}:{q(configured_python.parent)}:$PATH "
        else:
            env = f"{env}PATH={q(wrapper_dir)}:$PATH "
        return (
            f"{env}{python} run.py -I {q(input_dir)} -ds {q(dataset)} "
            f"-E E -C -K {q(defaults['kernel'])} -V -P -wh {int(defaults['window'])} "
            f"-th {int(defaults['threshold'])} -NC {int(defaults['sampling_candidates'])} "
            f"-S -TN {int(defaults['threads'])} -L 0 -outdir {q(archive_root)} "
            f"--skip-training --template-path {q(template_dir)}"
        )

    def run_logshrink(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        method_dir = self.method_root(method)
        python_dir = method_dir / "python_compression"
        cli_name = self.datasets[case["dataset"]].get("cli_name", case["dataset"])
        if cli_name not in method.get("supported_datasets", []):
            raise Unsupported(f"LogShrink validated templates/header settings are not configured for {case['dataset']}")
        offline_training = case.get("_logshrink_offline_training")
        if offline_training is None:
            offline_training = self.ensure_logshrink_offline_templates(
                case, method, input_file
            )
        template_dir = Path(offline_training["templates"])
        run_tmp = self.ascii_stage_dir(case)
        wrapper_dir = self.seven_zip_wrapper_dir(run_tmp)
        (run_tmp / "tqdm.py").write_text("def tqdm(iterable=None, *args, **kwargs):\n    return iterable if iterable is not None else []\n", "utf-8")
        input_dir = run_tmp / "input"
        dataset_dir = input_dir / cli_name
        dataset_dir.mkdir(parents=True)
        linked = input_dir / f"{cli_name}.log"
        if linked.exists() or linked.is_symlink():
            linked.unlink()
        framing_metadata = run_tmp / "logshrink-framing.json"
        transform_started = time.perf_counter()
        subprocess.run(
            [
                sys.executable,
                str(self.suite / "logshrink_newline_adapter.py"),
                "--capture",
                "--reference",
                str(input_file),
                "--target",
                str(linked),
                "--metadata",
                str(framing_metadata),
            ],
            check=True,
        )
        newline_transform_s = time.perf_counter() - transform_started
        archive_root = run_tmp / "archive"
        restored_root = run_tmp / "restored"
        # The public structured-header path converts header numbers to ints and
        # collapses variable-width delimiters. Zero-header mode keeps the full
        # record in the whitespace-preserving template/variable codec.
        defaults = method["defaults"]
        python = self.python_command(method, method_dir)
        env = self.env_prefix(self.method_pythonpath(method, method_dir, [run_tmp]))
        configured_python = Path(self.method_python(method, method_dir))
        if configured_python.is_absolute():
            env = f"{env}PATH={q(wrapper_dir)}:{q(configured_python.parent)}:$PATH "
        else:
            env = f"{env}PATH={q(wrapper_dir)}:$PATH "
        compress_cmd = self.logshrink_compress_command(
            method=method,
            dataset=cli_name,
            input_dir=input_dir,
            archive_root=archive_root,
            template_dir=template_dir,
            wrapper_dir=wrapper_dir,
            run_tmp=run_tmp,
        )
        compress = self.run_command(case, "compress", compress_cmd, python_dir)
        compress.elapsed_s += newline_transform_s
        archive_dir = archive_root / cli_name
        shutil.copy2(framing_metadata, archive_dir / "logshrink-framing.json")
        decompress_cmd = (
            f"{env}{python} decompress_run.py -E E -K {q(defaults['kernel'])} "
            f"-I {q(archive_dir)} -T {q(template_dir.parent)} -O {q(restored_root)} "
            f"&& find {q(restored_root / cli_name)} -name '*.col' -type f | sort -V | xargs -r cat > {q(run_tmp / 'restored.log')}"
            f" && {python} {q(self.suite / 'logshrink_newline_adapter.py')} --restore "
            f"--metadata {q(archive_dir / 'logshrink-framing.json')} --target {q(run_tmp / 'restored.log')}"
        )
        decompress = self.run_command(case, "decompress", decompress_cmd, python_dir / "decompression")
        # Keep the byte-verified restoration inside the case work directory so
        # failed correctness cases remain inspectable under artifact-policy=failures.
        restored_copy = work / "restored.log"
        shutil.copy2(run_tmp / "restored.log", restored_copy)
        count_model = (
            not case.get("_external_partition")
            or int(case.get("_external_partition_index", 0)) == 0
        )
        metrics = self.base_metrics(
            input_file,
            method,
            [archive_dir],
            compress,
            decompress,
            restored_copy,
            include_paths=[template_dir] if count_model else [],
            notes=(
                "LogShrink public runner reuses one offline template profile; template training time and RSS are "
                "reported separately and excluded from compression throughput/RSS. Compressed size includes the "
                "shared templates once per parameter condition. "
                + "Lossless zero-header mode preserves whitespace; record framing metadata is included in compressed size. "
                + f"The {newline_transform_s:.6f}s framing capture/normalization is included in compression time."
                + f" template_cache_hit={str(bool(offline_training['cache_hit'])).lower()},"
                + f" template_signature={offline_training['signature_sha256']}."
            ),
        )
        metrics["training_time_s"] = float(offline_training["training_time_s"])
        metrics["training_peak_rss_kib"] = offline_training.get("training_peak_rss_kib") or ""
        metrics["model_size_bytes"] = int(offline_training["model_size_bytes"])
        metrics["model_reused"] = True
        return metrics

    def loglite_binary(self, method: dict[str, Any]) -> Path:
        method_dir = self.method_root(method)
        variant = method["defaults"]["variant"]
        if variant == "b":
            return method_dir / "LogLite-b/src/tools/xorc-cli"
        return method_dir / "LogLite-B/src/tools/xorc-cli"

    def ensure_loglite_query_archive(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> Path:
        variant = method["defaults"]["variant"]
        binary = self.loglite_binary(method)
        if variant == "BZ" and shutil.which("zstd") is None:
            raise MissingDependency("LogLite-BZ requires the zstd CLI")
        if variant == "BL" and shutil.which("xz") is None:
            raise MissingDependency("LogLite-BL requires the xz CLI")
        cache = self.query_cache / "LogLite-scan-v1" / slug(method["name"]) / slug(case["dataset"])
        archive = cache / f"archive.{variant}"
        intermediate = cache / "archive.lite"
        marker = cache / "READY.json"
        signature = {
            "format": "LogLite-scan-v1",
            "input": str(input_file.resolve()),
            "input_sha256": sha256_file(input_file),
            "method": method["name"],
            "variant": variant,
        }
        if marker.is_file() and archive.is_file():
            try:
                if json.loads(marker.read_text("utf-8")) == signature:
                    return archive
            except (OSError, json.JSONDecodeError):
                pass
        cache.mkdir(parents=True, exist_ok=True)
        for stale in (archive, intermediate, marker):
            stale.unlink(missing_ok=True)
        if variant == "b":
            compress_cmd = (
                f"{q(binary)} --compress --file-path {q(input_file)} "
                f"--com-output-path {q(archive)}"
            )
        elif variant == "BZ":
            compress_cmd = (
                f"{q(binary)} --compress --file-path {q(input_file)} --com-output-path {q(intermediate)} "
                f"&& zstd -q -f -3 {q(intermediate)} -o {q(archive)}"
            )
        elif variant == "BL":
            compress_cmd = (
                f"{q(binary)} --compress --file-path {q(input_file)} --com-output-path {q(intermediate)} "
                f"&& xz --format=lzma -6 -c {q(intermediate)} > {q(archive)}"
            )
        else:
            raise Unsupported(f"Unknown LogLite variant {variant}")
        cache_case = dict(case)
        cache_case["case_id"] = f"_query_prepare__{slug(method['name'])}__{slug(case['dataset'])}"
        self.run_command(cache_case, "compress_for_query", compress_cmd, cache)
        marker.write_text(json.dumps(signature, ensure_ascii=False, indent=2), "utf-8")
        return archive

    def run_loglite_query(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        variant = method["defaults"]["variant"]
        binary = self.loglite_binary(method)
        archive = self.ensure_loglite_query_archive(case, method, input_file)
        scan = self.text_query_command(
            "-", self.query_spec_path(case), backend="loglite-full-decompress-scan"
        )
        if variant == "b":
            decode = (
                f"{q(binary)} --decompress --file-path {q(archive)} "
                "--decom-output-path -"
            )
        else:
            inner = work / "query-archive.lite"
            outer_decode = (
                f"zstd -q -d -c {q(archive)} > {q(inner)}"
                if variant == "BZ"
                else f"xz --format=lzma -d -c {q(archive)} > {q(inner)}"
            )
            decode = (
                f"{outer_decode} && {q(binary)} --decompress --file-path {q(inner)} "
                "--decom-output-path -"
            )
        command = f"set -o pipefail && {decode} | {scan}"
        return self.run_verified_query(
            case,
            input_file,
            work,
            command,
            (
                f"LogLite-{variant} full-archive decompression scan; latency includes "
                "outer-codec decoding when applicable, complete LogLite decoding, and filtering; "
                "this is not compressed-state predicate evaluation"
            ),
            archive.stat().st_size,
        )

    def run_loglite(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        if case["experiment"] == "query":
            return self.run_loglite_query(case, method, input_file, work)
        variant = method["defaults"]["variant"]
        binary = self.loglite_binary(method)
        if variant == "BZ" and shutil.which("zstd") is None:
            raise MissingDependency("LogLite-BZ requires the zstd CLI")
        if variant == "BL" and shutil.which("xz") is None:
            raise MissingDependency("LogLite-BL requires the xz CLI")
        intermediate = work / "archive.lite"
        archive = work / f"archive.{variant}"
        restored = work / "restored.log"
        if variant == "b":
            structural_cmd = f"{q(binary)} --compress --file-path {q(input_file)} --com-output-path {q(archive)}"
            secondary_cmd = ""
            decompress_cmd = f"{q(binary)} --decompress --file-path {q(archive)} --decom-output-path {q(restored)}"
        elif variant == "BZ":
            structural_cmd = f"{q(binary)} --compress --file-path {q(input_file)} --com-output-path {q(intermediate)}"
            secondary_cmd = f"zstd -q -f -3 {q(intermediate)} -o {q(archive)}"
            decompress_cmd = (
                f"zstd -q -d -c {q(archive)} > {q(work / 'archive.dec.lite')} "
                f"&& {q(binary)} --decompress --file-path {q(work / 'archive.dec.lite')} --decom-output-path {q(restored)}"
            )
        elif variant == "BL":
            structural_cmd = f"{q(binary)} --compress --file-path {q(input_file)} --com-output-path {q(intermediate)}"
            secondary_cmd = f"xz --format=lzma -6 -c {q(intermediate)} > {q(archive)}"
            decompress_cmd = (
                f"xz --format=lzma -d -c {q(archive)} > {q(work / 'archive.dec.lite')} "
                f"&& {q(binary)} --decompress --file-path {q(work / 'archive.dec.lite')} --decom-output-path {q(restored)}"
            )
        else:
            raise Unsupported(f"Unknown LogLite variant {variant}")
        structural = self.run_command(
            case, "compress_loglite_structural", structural_cmd, work
        )
        secondary: StageResult | None = None
        if secondary_cmd:
            codec = "zstd" if variant == "BZ" else "lzma"
            secondary = self.run_command(
                case, f"compress_secondary_{codec}", secondary_cmd, work
            )
        compress = StageResult(
            name="compress",
            returncode=0,
            elapsed_s=structural.elapsed_s + (secondary.elapsed_s if secondary else 0.0),
            peak_rss_kib=max(
                [
                    value
                    for value in (
                        structural.peak_rss_kib,
                        secondary.peak_rss_kib if secondary else None,
                    )
                    if value is not None
                ],
                default=None,
            ),
            stdout_path=structural.stdout_path,
            stderr_path=structural.stderr_path,
        )
        decompress = self.run_command(case, "decompress", decompress_cmd, work)
        metrics = self.base_metrics(
            input_file, method, [archive], compress, decompress, restored
        )
        metrics.update(
            {
                "loglite_structural_time_s": structural.elapsed_s,
                "loglite_secondary_time_s": secondary.elapsed_s if secondary else 0.0,
            }
        )
        return metrics

    def ensure_clp_loglib_query_archive(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> Path:
        cache = self.query_cache / "CLP-logging_Library" / slug(case["dataset"])
        archive = cache / "archive.clp.zst"
        marker = cache / "READY.json"
        signature = {
            "input": str(input_file.resolve()),
            "size": input_file.stat().st_size,
            "mtime_ns": input_file.stat().st_mtime_ns,
        }
        if marker.is_file() and archive.is_file():
            try:
                if json.loads(marker.read_text("utf-8")) == signature:
                    return archive
            except (OSError, json.JSONDecodeError):
                pass
        if cache.exists():
            shutil.rmtree(cache)
        cache.mkdir(parents=True)
        method_dir = self.method_root(method)
        python = self.python_command(method, method_dir)
        pythonpath = self.method_pythonpath(method, method_dir, [method_dir / "src"])
        helper = self.suite / "clp_loglib_file_adapter.py"
        cache_case = dict(case)
        cache_case["case_id"] = f"_query_prepare__CLP-loglib__{slug(case['dataset'])}"
        self.run_command(
            cache_case,
            "ingest_for_query",
            f"{self.env_prefix(pythonpath)}{python} {q(helper)} "
            f"--input {q(input_file)} --output {q(archive)}",
            cache,
        )
        if not archive.is_file() or archive.stat().st_size == 0:
            raise RuntimeError("CLP-logging Library query preparation produced no IR archive")
        marker.write_text(json.dumps(signature, ensure_ascii=False, indent=2), "utf-8")
        return archive

    def run_clp_loglib_query(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        archive = self.ensure_clp_loglib_query_archive(case, method, input_file)
        method_dir = self.method_root(method)
        python = self.python_command(method, method_dir)
        pythonpath = self.method_pythonpath(method, method_dir, [method_dir / "src"])
        helper = self.suite / "clp_loglib_query_adapter.py"
        backend = "native" if case["query_id"] in {"Q1", "Q2", "Q3", "Q6"} else "scan"
        command = (
            f"{self.env_prefix(pythonpath)}{python} {q(helper)} --archive {q(archive)} "
            f"--query-spec {q(self.query_spec_path(case))} --backend {backend}"
        )
        backend_note = (
            "clp-ffi-py native compressed-state wildcard search with exact predicate refinement"
            if backend == "native"
            else (
                "decoded CLP-IR scan fallback; CLPFileHandler records ingestion timestamps and "
                "the public API has no native template group-by"
            )
        )
        return self.run_verified_query(
            case,
            input_file,
            work,
            command,
            backend_note,
            archive.stat().st_size,
        )

    def run_clp_loglib(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        if case["experiment"] == "query":
            return self.run_clp_loglib_query(case, method, input_file, work)
        method_dir = self.method_root(method)
        python = self.python_command(method, method_dir)
        pythonpath = self.method_pythonpath(method, method_dir, [method_dir / "src"])
        env = self.env_prefix(pythonpath)
        helper = self.suite / "clp_loglib_file_adapter.py"
        decoder = self.suite / "clp_loglib_decode_adapter.py"
        archive = work / "archive.clp.zst"
        reconstruction = work / "archive.clp.reconstruction.json"
        restored = work / "restored.log"
        command = (
            f"{env}{python} {q(helper)} "
            f"--input {q(input_file)} --output {q(archive)} --metadata {q(reconstruction)}"
        )
        compress = self.run_command(case, "ingest_compress", command, work)
        decompress = self.run_command(
            case,
            "decode_ir",
            f"{env}{python} {q(decoder)} --archive {q(archive)} "
            f"--metadata {q(reconstruction)} --output {q(restored)}",
            work,
        )
        return self.base_metrics(
            input_file,
            method,
            [archive, reconstruction],
            compress,
            decompress,
            restored,
            notes=(
                "CLP-logging Library is evaluated as a streaming logging handler: each existing log line is emitted "
                "through logger.info(message). Decompression throughput is a complete sequential CLP-IR message "
                "decode; reconstruction metadata for exact line endings is included in compressed size, and the "
                "restored UTF-8 file is verified by SHA-256."
            ),
        )

    def run_clp(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        if case["experiment"] == "query":
            return self.run_clp_query(case, method, input_file, work)
        binary = self.method_root(method) / "build/core/clp"
        archive = work / "archive"
        restored_dir = work / "restored"
        defaults = method["defaults"]
        block_bytes = int(
            case.get("parameter_value")
            if case.get("parameter") == "block_bytes"
            else defaults["block_bytes"]
        )
        compress_cmd = (
            f"{q(binary)} c --compression-level {int(defaults['compression_level'])} "
            f"--target-encoded-file-size {block_bytes} "
            f"--remove-path-prefix {q(input_file.parent)} {q(archive)} {q(input_file)}"
        )
        compress = self.run_command(case, "compress", compress_cmd, work)
        decompress = self.run_command(
            case,
            "decompress",
            f"{q(binary)} x {q(archive)} {q(restored_dir)}",
            work,
        )
        restored_candidates = [
            path for path in restored_dir.rglob(input_file.name) if path.is_file()
        ]
        restored = restored_candidates[0] if len(restored_candidates) == 1 else None
        return self.base_metrics(
            input_file,
            method,
            [archive],
            compress,
            decompress,
            restored,
            notes="使用仓库 clp 目录中构建的 CLP 文本 CLI。",
        )

    def run_clp_json(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        if case["experiment"] == "query":
            return self.run_clp_json_query(case, method, input_file, work)
        binary = self.method_root(method) / "build/core/clp-s"
        archive = work / "archive"
        restored_dir = work / "restored"
        defaults = method["defaults"]
        block_bytes = int(
            case.get("parameter_value")
            if case.get("parameter") == "block_bytes"
            else defaults["block_bytes"]
        )
        compress_cmd = (
            f"{q(binary)} c --compression-level {int(defaults['compression_level'])} "
            f"--target-encoded-size {block_bytes} "
            f"--remove-path-prefix {q(input_file.parent)} {q(archive)} {q(input_file)}"
        )
        compress = self.run_command(case, "compress", compress_cmd, work)
        decompress = self.run_command(
            case,
            "decompress",
            f"mkdir -p {q(restored_dir)} && {q(binary)} x --ordered "
            f"--print-ordered-chunk-stats {q(archive)} {q(restored_dir)}",
            work,
        )
        restored_candidates = [path for path in restored_dir.rglob("*.jsonl") if path.is_file()]
        if not restored_candidates:
            raise RuntimeError("CLP-JSON decompression produced no JSONL segments")

        candidates_by_path = {path.resolve(): path for path in restored_candidates}
        ordered_segments: list[Path] = []
        for line in decompress.stdout_path.read_text("utf-8", errors="replace").splitlines():
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                continue
            raw_path = payload.get("path") if isinstance(payload, dict) else None
            if not isinstance(raw_path, str):
                continue
            resolved = Path(raw_path).resolve()
            segment = candidates_by_path.get(resolved)
            if segment is not None and segment not in ordered_segments:
                ordered_segments.append(segment)

        if len(ordered_segments) != len(restored_candidates):
            raise RuntimeError(
                "CLP-JSON could not recover a complete segment order from clp-s output: "
                f"ordered={len(ordered_segments)}, found={len(restored_candidates)}"
            )

        archive_order = {
            path.name: index
            for index, path in enumerate(
                sorted(
                    (path for path in archive.iterdir() if path.is_dir()),
                    key=lambda path: (path.stat().st_ctime_ns, path.stat().st_mtime_ns, path.name),
                )
            )
        }

        def segment_order(segment: Path) -> tuple[int, int, str]:
            archive_id, separator, indices = segment.stem.rpartition("_")
            if not separator:
                raise RuntimeError(f"CLP-JSON segment has an unexpected name: {segment.name}")
            archive_id, separator, begin_index = archive_id.rpartition("_")
            if not separator or archive_id not in archive_order:
                raise RuntimeError(f"CLP-JSON segment does not map to an archive: {segment.name}")
            try:
                begin = int(begin_index)
                int(indices)
            except ValueError as exc:
                raise RuntimeError(f"CLP-JSON segment has invalid indices: {segment.name}") from exc
            return archive_order[archive_id], begin, segment.name

        ordered_segments.sort(key=segment_order)

        if len(ordered_segments) == 1:
            restored = ordered_segments[0]
        else:
            restored = work / "restored.combined.jsonl"
            with restored.open("wb") as output:
                for segment in ordered_segments:
                    with segment.open("rb") as source:
                        shutil.copyfileobj(source, output, length=8 * 1024 * 1024)

        metrics = self.base_metrics(
            input_file,
            method,
            [archive],
            compress,
            decompress,
            restored,
            notes=(
                "Uses the validated clp-s JSON CLI built from the repository clp directory. "
                f"Restored and verified {len(ordered_segments)} ordered JSONL segment(s)."
            ),
        )
        if metrics["status"] == "FAILED_CORRECTNESS":
            semantic_equal, detail = jsonl_semantic_equal(input_file, restored)
            if semantic_equal:
                metrics["status"] = "OK"
                metrics["stage"] = "complete"
                metrics["correct"] = "json_semantic_equal"
                metrics["compression_ratio_raw_over_compressed"] = compression_ratio(
                    int(metrics["raw_size_bytes"]), int(metrics["compressed_size_bytes"])
                )
                metrics["notes"] = (
                    metrics["notes"]
                    + " Restored JSONL differs byte-wise but is semantically equal line by line."
                )
            else:
                metrics["notes"] = metrics["notes"] + f" JSON semantic comparison failed: {detail}."
        return metrics

    def clp_json_timestamp_key(self, method: dict[str, Any], dataset: str) -> str:
        return str(method.get("defaults", {}).get("timestamp_keys", {}).get(dataset, ""))

    def ensure_clp_json_query_archive(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> Path:
        cache = self.query_cache / "CLP-JSON" / slug(case["dataset"])
        archive = cache / "archive"
        marker = cache / "READY.json"
        binary = self.method_root(method) / "build/core/clp-s"
        defaults = method["defaults"]
        dataset_instance = self.query_instances["datasets"][case["dataset"]]
        time_query = dataset_instance["queries"]["Q4"]
        timestamp_path = time_query.get("timestamp_path")
        timestamp_key = (
            self.clp_json_column_path(timestamp_path)
            if timestamp_path
            else self.clp_json_timestamp_key(method, case["dataset"])
        )
        signature = {
            "input": str(input_file.resolve()),
            "input_sha256": dataset_instance["input_sha256"],
            "timestamp_key": timestamp_key,
        }
        if marker.is_file() and archive.is_dir():
            try:
                if json.loads(marker.read_text("utf-8")) == signature:
                    return archive
            except (OSError, json.JSONDecodeError):
                pass

        cache.mkdir(parents=True, exist_ok=True)
        timestamp_arg = f"--timestamp-key {q(timestamp_key)} " if timestamp_key else ""
        cache_case = dict(case)
        cache_case["case_id"] = f"_query_prepare__CLP_JSON__{slug(case['dataset'])}"
        command = (
            f"rm -rf {q(archive)} && {q(binary)} c "
            f"--compression-level {int(defaults['compression_level'])} "
            f"--target-encoded-size {int(defaults['block_bytes'])} "
            f"{timestamp_arg}"
            f"--remove-path-prefix {q(input_file.parent)} {q(archive)} {q(input_file)}"
        )
        self.run_command(cache_case, "compress_for_query", command, cache)
        if total_size([archive]) <= 0:
            raise RuntimeError("CLP-JSON query preparation returned success but produced an empty archive")
        marker.write_text(
            json.dumps(signature, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return archive

    @staticmethod
    def clp_json_stdout_count(path: Path) -> int:
        count = 0
        with path.open("rb") as stream:
            for line in stream:
                if line.strip():
                    count += 1
        return count

    @staticmethod
    def clp_json_stdout_records(path: Path) -> list[str]:
        return [
            line.decode("utf-8", errors="replace")
            for line in path.read_bytes().splitlines()
            if line.strip()
        ]

    def clp_json_query_command(
        self,
        binary: Path,
        archive: Path,
        spec: dict[str, Any],
        options: list[str],
    ) -> str:
        command_parts = [q(binary), "s"]
        if spec.get("ignore_case"):
            command_parts.append("--ignore-case")
        command_parts.extend(q(option) for option in options)
        command_parts.extend([q(archive), q(str(spec.get("kql", "*:*")))])
        for projection in spec.get("projection", []):
            command_parts.extend(["--projection", q(str(projection))])
        return " ".join(command_parts)

    @staticmethod
    def clp_json_column_path(path: list[str]) -> str:
        components: list[str] = []
        for index, component in enumerate(path):
            escaped = (
                component.replace("\\", "\\\\")
                .replace('"', '\\"')
                .replace(".", "\\.")
                .replace("*", "\\*")
            )
            if index == 0 and escaped[:1] in {"@", "$", "!", "#"}:
                escaped = "\\" + escaped
            components.append(escaped)
        return ".".join(components)

    @classmethod
    def clp_json_kql_key(cls, path: list[str]) -> str:
        joined = cls.clp_json_column_path(path)
        return f'"{joined}"' if any(char.isspace() for char in joined) else joined

    @staticmethod
    def clp_json_kql_string(value: str, wildcard: bool = False) -> str:
        escaped = (
            value.replace("\\", "\\\\")
            .replace('"', '\\"')
            .replace("?", "\\?")
            .replace("*", "\\*")
        )
        if wildcard:
            escaped = f"*{escaped}*"
        return f'"{escaped}"'

    def frozen_clp_json_spec(
        self, case: dict[str, Any]
    ) -> tuple[dict[str, Any], list[str], int]:
        query_id = case["query_id"]
        query = self.query_instance(case)["query"]
        options: list[str] = []
        if query_id in {"Q1", "Q6"}:
            kql = f"*: {self.clp_json_kql_string(str(query['keyword']), wildcard=True)}"
        elif query_id == "Q2":
            key = self.clp_json_kql_key(query["field_path"])
            value = query["value"]
            if isinstance(value, str):
                rendered = self.clp_json_kql_string(value)
            else:
                rendered = json.dumps(value, ensure_ascii=False)
            kql = f"{key}: {rendered}"
        elif query_id == "Q3":
            kql = f"*: {self.clp_json_kql_string(str(query['needle']), wildcard=True)}"
        elif query_id == "Q4":
            kql = "*:*"
            begin_ms = math.ceil(float(query["start_epoch_s"]) * 1000)
            end_ms = math.ceil(float(query["end_epoch_s"]) * 1000) - 1
            options = ["--tge", str(begin_ms), "--tle", str(max(begin_ms, end_ms))]
        elif query_id == "Q5":
            key = self.clp_json_kql_key(query["field_path"])
            kql = f"{key} >= {query['lo']} AND {key} < {query['hi']}"
        else:
            raise Unsupported(
                f"CLP-JSON CLI cannot return the frozen {query_id} aggregation shape"
            )
        full_expected_count = int(query["baseline_count"])
        spec = {"kql": kql}
        if query_id == "Q1":
            top_k = int(self.defaults.get("query_top_k", 1000))
            spec["max_num_results"] = top_k
            expected_count = min(full_expected_count, top_k)
        else:
            expected_count = full_expected_count
        return spec, options, expected_count

    def run_clp_json_query(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        spec, query_options, expected_count = self.frozen_clp_json_spec(case)
        archive = self.ensure_clp_json_query_archive(case, method, input_file)
        binary = self.method_root(method) / "build/core/clp-s"
        repetitions = int(self.defaults["query_repetitions"])
        warmups = int(self.defaults["query_warmups"])
        elapsed_ms: list[float] = []
        output_hashes: list[str] = []
        record_digests: list[str] = []
        observed_counts: list[int] = []
        peak_rss_values: list[int] = []
        cache_states: list[str] = []
        for index in range(warmups + repetitions):
            cleared, state = self.clear_cache()
            cache_states.append(state)
            if not cleared and not self.args.allow_warm_cache:
                raise Unsupported(
                    "Cannot clear OS page cache before each CLP-JSON query; "
                    "rerun with --allow-warm-cache to record warm-cache query timings"
                )
            command = self.clp_json_query_command(binary, archive, spec, query_options)
            if case["query_id"] == "Q1":
                result = self.run_command_topk(
                    case,
                    f"query_{case['query_id']}_{index + 1}",
                    command,
                    work,
                    top_k=int(spec["max_num_results"]),
                    record_format="lines",
                )
            else:
                result = self.run_command(
                    case,
                    f"query_{case['query_id']}_{index + 1}",
                    command,
                    work,
                )
            if index >= warmups:
                elapsed_ms.append(result.elapsed_s * 1000)
                output_hashes.append(sha256_file(result.stdout_path))
                observed_counts.append(self.clp_json_stdout_count(result.stdout_path))
                record_digests.append(
                    records_digest(
                        self.clp_json_stdout_records(result.stdout_path),
                        "json",
                    )
                )
                if result.peak_rss_kib is not None:
                    peak_rss_values.append(result.peak_rss_kib)

        stable = (
            bool(observed_counts)
            and len(set(observed_counts)) == 1
            and len(set(output_hashes)) == 1
            and len(set(record_digests)) == 1
        )
        query = self.query_instance(case)["query"]
        correct = (
            stable
            and observed_counts[0] == expected_count
            and (
                case["query_id"] != "Q2"
                or query.get("kind") != "point_lookup"
                or record_digests[0] == query["expected_record_digest"]
            )
        )
        notes = (
            f"clp-s KQL query: {spec['kql']!r}; "
            f"semantics={'driver-streamed-top-' + str(spec['max_num_results']) if case['query_id'] == 'Q1' else 'full-result'}; "
            f"matched_output_records={observed_counts[0] if observed_counts else 'unknown'}; "
            f"frozen raw baseline={self.query_instance(case)['query']['baseline_count']}; "
            f"query_instance_id={self.query_instance(case)['query']['query_instance_id']}."
        )

        return {
            "status": "FAILED_CORRECTNESS" if correct is False else "OK",
            "stage": "query",
            "raw_size_bytes": input_file.stat().st_size,
            "line_count": self.metadata(input_file)[1],
            "query_n": repetitions,
            **query_latency_metrics(elapsed_ms),
            "peak_rss_kib": max(peak_rss_values, default=""),
            "correct": correct,
            "cache_clear": "; ".join(sorted(set(cache_states))),
            "notes": notes,
        }

    def ensure_clp_query_archive(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> Path:
        cache = self.query_cache / "CLP" / slug(case["dataset"])
        archive = cache / "archive"
        marker = cache / "READY"
        if marker.exists() and archive.is_dir():
            return archive
        cache.mkdir(parents=True, exist_ok=True)
        binary = self.method_root(method) / "build/core/clp"
        defaults = method["defaults"]
        cache_case = dict(case)
        cache_case["case_id"] = f"_query_prepare__CLP__{slug(case['dataset'])}"
        command = (
            f"rm -rf {q(archive)} && {q(binary)} c "
            f"--compression-level {int(defaults['compression_level'])} "
            f"--target-encoded-file-size {int(defaults['block_bytes'])} "
            f"--remove-path-prefix {q(input_file.parent)} {q(archive)} {q(input_file)}"
        )
        self.run_command(cache_case, "compress_for_query", command, cache)
        if total_size([archive]) <= 0:
            raise RuntimeError("CLP 查询准备返回成功，但压缩目录为空")
        marker.write_text(utc_now(), "utf-8")
        return archive

    def clp_query_command(
        self,
        binary: Path,
        archive: Path,
        query_spec: str | list[str] | dict[str, Any],
        work: Path,
    ) -> str:
        ignore_case = True
        options: list[str] = []
        wildcard_spec: str | list[str]

        if isinstance(query_spec, dict):
            wildcard_spec = query_spec.get("wildcards", query_spec.get("wildcard", "*"))
            ignore_case = bool(query_spec.get("ignore_case", True))
            if "start_epoch_s" in query_spec and "end_epoch_s" in query_spec:
                begin_ms = int(
                    (Decimal(str(query_spec["start_epoch_s"])) * 1000).to_integral_value(
                        rounding=ROUND_CEILING
                    )
                )
                end_exclusive_ms = int(
                    (Decimal(str(query_spec["end_epoch_s"])) * 1000).to_integral_value(
                        rounding=ROUND_CEILING
                    )
                )
                options.extend(
                    ["--tge", str(begin_ms), "--tlt", str(end_exclusive_ms)]
                )
            for option in query_spec.get("options", []):
                options.append(str(option))
        else:
            wildcard_spec = query_spec

        if ignore_case:
            options.append("-i")
        options.extend(["--output-method", "b"])
        if isinstance(wildcard_spec, list):
            if not wildcard_spec:
                raise Unsupported("CLP 查询配置中的 wildcard 列表为空")
            query_file = work / f"{slug(binary.name)}_{slug(archive.name)}_queries.txt"
            query_file.write_text(
                "\n".join(str(item) for item in wildcard_spec) + "\n",
                encoding="utf-8",
            )
            return f"{q(binary)} {' '.join(q(option) for option in options)} -f {q(query_file)} {q(archive)}"

        return f"{q(binary)} {' '.join(q(option) for option in options)} {q(archive)} {q(str(wildcard_spec))}"

    def run_clp_query(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        query = self.query_instance(case)["query"]
        query_id = case["query_id"]
        if query_id == "Q4" and case["dataset"] in CLP_Q4_UNSUPPORTED:
            raise Unsupported(
                "CLP Q4 support matrix: "
                f"{case['dataset']} is unsupported because "
                f"{CLP_Q4_UNSUPPORTED[case['dataset']]}"
            )
        if query_id in {"Q1", "Q6"}:
            native_spec: dict[str, Any] = {
                "wildcard": f"*{query['keyword']}*",
                "ignore_case": False,
            }
            if query_id == "Q1":
                native_spec["max_num_results"] = int(
                    self.defaults.get("query_top_k", 1000)
                )
        elif query_id == "Q2":
            native_spec = {
                "wildcard": f"*{query['token']}*",
                "ignore_case": False,
            }
        elif query_id == "Q3":
            native_spec = {
                "wildcard": f"*{query['needle']}*",
                "ignore_case": False,
            }
        elif query_id == "Q4":
            native_spec = {
                "wildcard": "*",
                "ignore_case": False,
                "start_epoch_s": query["start_epoch_s"],
                "end_epoch_s": query["end_epoch_s"],
            }
        else:
            raise Unsupported(
                f"CLP text CLI cannot implement frozen {query_id} ({query['kind']})"
            )
        archive = self.ensure_clp_query_archive(case, method, input_file)
        binary = self.method_root(method) / "build/core/clg"
        repetitions = int(self.defaults["query_repetitions"])
        warmups = int(self.defaults["query_warmups"])
        elapsed_ms: list[float] = []
        output_hashes: list[str] = []
        record_digests: list[str] = []
        observed_counts: list[int] = []
        peak_rss_values: list[int] = []
        cache_states: list[str] = []
        for index in range(warmups + repetitions):
            cleared, state = self.clear_cache()
            cache_states.append(state)
            if not cleared and not self.args.allow_warm_cache:
                raise Unsupported(
                    "无法按工作簿要求在每次查询前清空 OS page cache；可显式传 --allow-warm-cache 降级运行"
                )
            command = self.clp_query_command(binary, archive, native_spec, work)
            if query_id == "Q1":
                result = self.run_command_topk(
                    case,
                    f"query_{case['query_id']}_{index + 1}",
                    command,
                    work,
                    top_k=int(native_spec["max_num_results"]),
                    record_format="clp-binary",
                )
            else:
                result = self.run_command(
                    case,
                    f"query_{case['query_id']}_{index + 1}",
                    command,
                    work,
                )
            if index >= warmups:
                validation_started = time.perf_counter()
                messages = clp_binary_messages(result.stdout_path)
                if query_id == "Q2":
                    messages = [
                        message
                        for message in messages
                        if str(query["token"]) in ANY_TOKEN_RE.findall(message)
                    ]
                validation_elapsed_ms = (
                    time.perf_counter() - validation_started
                ) * 1000
                elapsed_ms.append(
                    clp_text_reported_latency_ms(
                        query_id,
                        result.elapsed_s * 1000,
                        validation_elapsed_ms,
                    )
                )
                output_hashes.append(sha256_file(result.stdout_path))
                observed_counts.append(len(messages))
                record_digests.append(records_digest(messages, "text"))
                if result.peak_rss_kib is not None:
                    peak_rss_values.append(result.peak_rss_kib)
        full_expected_count = int(query["baseline_count"])
        expected_count = (
            min(full_expected_count, int(native_spec["max_num_results"]))
            if query_id == "Q1"
            else full_expected_count
        )
        stable = (
            bool(observed_counts)
            and len(set(observed_counts)) == 1
            and len(set(output_hashes)) == 1
            and len(set(record_digests)) == 1
        )
        correct = (
            stable
            and observed_counts[0] == expected_count
            and (
                query_id != "Q2"
                or query.get("kind") != "point_lookup"
                or record_digests[0] == query["expected_record_digest"]
            )
        )
        return {
            "status": "FAILED_CORRECTNESS" if correct is False else "OK",
            "stage": "query",
            "raw_size_bytes": input_file.stat().st_size,
            "line_count": self.metadata(input_file)[1],
            "query_n": repetitions,
            **query_latency_metrics(elapsed_ms),
            "peak_rss_kib": max(peak_rss_values, default=""),
            "correct": correct,
            "cache_clear": "; ".join(sorted(set(cache_states))),
            "notes": (
                "使用 WSL 中已验证的 clg；"
                f"semantics={'driver-streamed-top-' + str(native_spec['max_num_results']) if query_id == 'Q1' else 'full-result'}; "
                f"matched_output_records={observed_counts[0] if observed_counts else 'unknown'}; "
                f"frozen raw baseline={full_expected_count}; "
                f"query_instance_id={query['query_instance_id']}."
            ),
        }

    def run_logarchive(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        binary = self.method_root(method) / "bin/Archiver"
        archive = work / "archive.bin"
        restored = work / "restored.log"
        defaults = method["defaults"]
        compress_cmd = (
            f"{q(binary)} -c --jhistory {int(defaults['jhistory'])} "
            f"--buckets {int(defaults['buckets'])} --{defaults['strategy']} "
            f"< {q(input_file)} > {q(archive)}"
        )
        compress = self.run_command(case, "compress", compress_cmd, work)
        decompress = self.run_command(
            case, "decompress", f"{q(binary)} -d < {q(archive)} > {q(restored)}", work
        )
        compressed_paths = [path for path in work.glob("*.bz2") if path.is_file()]
        return self.base_metrics(
            input_file,
            method,
            compressed_paths,
            compress,
            decompress,
            restored,
            notes="LogArchive writes its archive as index.bz2 plus log*.txt.bz2 files in the working directory.",
        )

    def pbc_zstd_cli(self, method: dict[str, Any]) -> Path:
        runtime_cli = self.method_root(method) / "third-party/install/bin/zstd"
        if runtime_cli.is_file():
            return runtime_cli
        system_cli = shutil.which("zstd")
        if system_cli:
            return Path(system_cli)
        raise MissingDependency(
            "PBC-Z requires the zstd CLI; neither the validated PBC runtime nor PATH provides it"
        )

    def pbc_record_helper(self, case: dict[str, Any], method: dict[str, Any]) -> Path:
        method_dir = self.method_root(method)
        cache = self.query_cache / "PBC-record-helper-v3" / slug(method["name"])
        helper = cache / "pbc_record_frames_v3"
        source = cache / "pbc_record_frames_v3.cc"
        if helper.is_file():
            return helper
        cache.mkdir(parents=True, exist_ok=True)
        source.write_text(
            r'''#include <algorithm>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iostream>
#include <iterator>
#include <limits>
#include <string>
#include <vector>

extern "C" {
#include "compress-c.h"
}

namespace {

constexpr char kMagic[] = "PBCR1";
constexpr size_t kMaxRecordSize = 8 * 1024 * 1024;
constexpr size_t kScratchSize = kMaxRecordSize * 4;
constexpr uint8_t kNotCompressed = 0x1b;
constexpr uint8_t kPbcOnly = 0x1c;
constexpr uint8_t kSecondaryOnly = 0x1d;
constexpr uint8_t kPbcCombined = 0x1e;

std::string GetArg(int argc, char** argv, const std::string& name) {
    for (int i = 1; i + 1 < argc; ++i) {
        if (argv[i] == name) {
            return argv[i + 1];
        }
    }
    return "";
}

bool ReadFile(const std::string& path, std::string& data) {
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        return false;
    }
    data.assign(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
    return true;
}

bool WriteVarint(std::ostream& output, uint64_t value) {
    while (value >= 0x80) {
        output.put(static_cast<char>((value & 0x7f) | 0x80));
        value >>= 7;
    }
    output.put(static_cast<char>(value));
    return static_cast<bool>(output);
}

bool ReadVarint(std::istream& input, uint64_t& value) {
    value = 0;
    for (unsigned shift = 0; shift < 64; shift += 7) {
        int next = input.get();
        if (next == std::char_traits<char>::eof()) {
            return false;
        }
        uint8_t byte = static_cast<uint8_t>(next);
        if (shift == 63 && (byte & 0xfe) != 0) {
            return false;
        }
        value |= static_cast<uint64_t>(byte & 0x7f) << shift;
        if ((byte & 0x80) == 0) {
            return true;
        }
    }
    return false;
}

CompressMethod ParseMethod(const std::string& method) {
    if (method == "pbc_only") {
        return PBC_ONLY;
    }
    if (method == "pbc_fse") {
        return PBC_FSE;
    }
    if (method == "pbc_fsst") {
        return PBC_FSST;
    }
    if (method == "pbc_zstd") {
        return PBC_ZSTD;
    }
    std::cerr << "Unsupported PBC method for record query: " << method << "\n";
    std::exit(2);
}

void* LoadContext(const std::string& pattern_path, const std::string& method) {
    std::string pattern;
    if (!ReadFile(pattern_path, pattern) || pattern.empty()) {
        std::cerr << "Cannot read pattern file: " << pattern_path << "\n";
        std::exit(1);
    }
    void* context = PBC_createCompressCtx(ParseMethod(method));
    if (context == nullptr ||
        !PBC_setPattern(context, const_cast<char*>(pattern.data()), pattern.size())) {
        std::cerr << "Cannot initialize PBC context.\n";
        std::exit(1);
    }
    return context;
}

int PrepareArchive(
    const std::string& input_path,
    const std::string& pattern_path,
    const std::string& archive_path,
    const std::string& method) {
    std::string input;
    if (!ReadFile(input_path, input)) {
        std::cerr << "Cannot read input file: " << input_path << "\n";
        return 1;
    }
    void* context = LoadContext(pattern_path, method);
    std::ofstream output(archive_path, std::ios::binary);
    if (!output) {
        std::cerr << "Cannot create archive: " << archive_path << "\n";
        return 1;
    }
    output.write(kMagic, sizeof(kMagic) - 1);

    size_t position = 0;
    size_t record_count = 0;
    uint64_t payload_bytes = 0;
    uint64_t not_compressed = 0;
    uint64_t pbc_only = 0;
    uint64_t secondary_only = 0;
    uint64_t pbc_combined = 0;
    uint64_t unknown_type = 0;
    std::vector<char> compressed(kScratchSize);
    while (position < input.size()) {
        size_t end = input.find('\n', position);
        bool has_newline = end != std::string::npos;
        if (!has_newline) {
            end = input.size();
        }
        size_t record_size = end - position;
        if (record_size > kMaxRecordSize) {
            std::cerr << "Record " << record_count << " exceeds " << kMaxRecordSize << " bytes.\n";
            return 1;
        }

        size_t required_scratch = std::max(kScratchSize, record_size * 8 + 1024);
        if (compressed.size() < required_scratch) {
            compressed.resize(required_scratch);
        }
        uint32_t compressed_size = 0;
        if (record_size != 0) {
            size_t result = PBC_compressUsingPattern(
                context,
                const_cast<char*>(input.data() + position),
                record_size,
                compressed.data());
            if (PBC_isError(result) || result > std::numeric_limits<uint32_t>::max()) {
                std::cerr << "Compression failed at record " << record_count << ".\n";
                return 1;
            }
            compressed_size = static_cast<uint32_t>(result);
            switch (static_cast<uint8_t>(compressed[0])) {
                case kNotCompressed:
                    not_compressed++;
                    break;
                case kPbcOnly:
                    pbc_only++;
                    break;
                case kSecondaryOnly:
                    secondary_only++;
                    break;
                case kPbcCombined:
                    pbc_combined++;
                    break;
                default:
                    unknown_type++;
                    break;
            }
        }

        uint64_t frame_header =
            (static_cast<uint64_t>(compressed_size) << 1) | (has_newline ? 1u : 0u);
        if (!WriteVarint(output, frame_header)) {
            std::cerr << "Writing frame header failed at record " << record_count << ".\n";
            return 1;
        }
        output.write(compressed.data(), compressed_size);
        if (!output) {
            std::cerr << "Writing archive failed.\n";
            return 1;
        }
        payload_bytes += compressed_size;
        record_count++;
        position = end + (has_newline ? 1 : 0);
    }

    PBC_freePBCDict(context);
    std::cerr << "records=" << record_count
              << " compressed_payload_bytes=" << payload_bytes
              << " not_compressed=" << not_compressed
              << " pbc_only=" << pbc_only
              << " secondary_only=" << secondary_only
              << " pbc_combined=" << pbc_combined
              << " unknown_type=" << unknown_type << "\n";
    return 0;
}

int DumpArchive(
    const std::string& archive_path,
    const std::string& pattern_path,
    const std::string& method) {
    std::ifstream input(archive_path, std::ios::binary);
    if (!input) {
        std::cerr << "Cannot read archive: " << archive_path << "\n";
        return 1;
    }
    char magic[sizeof(kMagic) - 1];
    input.read(magic, sizeof(magic));
    if (!input || std::memcmp(magic, kMagic, sizeof(magic)) != 0) {
        std::cerr << "Invalid PBC record archive.\n";
        return 1;
    }

    void* context = LoadContext(pattern_path, method);
    std::vector<char> decompressed(kMaxRecordSize);
    size_t record_count = 0;
    while (input.peek() != std::char_traits<char>::eof()) {
        uint64_t frame_header = 0;
        if (!ReadVarint(input, frame_header)) {
            std::cerr << "Invalid frame header at record " << record_count << ".\n";
            return 1;
        }
        uint64_t compressed_size_u64 = frame_header >> 1;
        uint8_t newline_flag = static_cast<uint8_t>(frame_header & 1);
        if (compressed_size_u64 > kScratchSize) {
            std::cerr << "Oversized frame at record " << record_count << ".\n";
            return 1;
        }
        size_t compressed_size = static_cast<size_t>(compressed_size_u64);
        std::vector<char> compressed(compressed_size);
        input.read(compressed.data(), compressed_size);
        if (!input) {
            std::cerr << "Truncated or invalid frame at record " << record_count << ".\n";
            return 1;
        }
        if (compressed_size != 0) {
            size_t result = PBC_decompressUsingPattern(
                context,
                compressed.data(),
                compressed_size,
                decompressed.data());
            if (PBC_isError(result) || result > decompressed.size()) {
                std::cerr << "Decompression failed at record " << record_count << ".\n";
                return 1;
            }
            std::cout.write(decompressed.data(), result);
        }
        if (newline_flag != 0) {
            std::cout.put('\n');
        }
        record_count++;
    }

    PBC_freePBCDict(context);
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    std::string mode = GetArg(argc, argv, "--mode");
    std::string archive = GetArg(argc, argv, "--archive");
    std::string pattern = GetArg(argc, argv, "--pattern");
    std::string method = GetArg(argc, argv, "--method");
    if (mode.empty() || archive.empty() || pattern.empty() || method.empty()) {
        std::cerr << "Usage: pbc_record_frames_v2 --mode <prepare|dump> --archive ARCHIVE --pattern PATTERN --method METHOD [--input INPUT]\n";
        return 2;
    }
    if (mode == "prepare") {
        std::string input = GetArg(argc, argv, "--input");
        if (input.empty()) {
            std::cerr << "--input is required for prepare mode.\n";
            return 2;
        }
        return PrepareArchive(input, pattern, archive, method);
    }
    if (mode == "dump") {
        return DumpArchive(archive, pattern, method);
    }
    std::cerr << "Unknown mode: " << mode << "\n";
    return 2;
}
''',
            encoding="utf-8",
        )
        libs = [
            method_dir / "build/src/libpbc.a",
            method_dir / "build/src/deps/fse/libpbc_fse.a",
            method_dir / "build/src/deps/fsst/libpbc_fsst.a",
        ]
        missing = [str(path) for path in libs if not path.is_file()]
        if missing:
            raise MissingDependency("Missing PBC static libraries for record helper: " + ", ".join(missing))
        configured_cxx = method.get("helper_cxx") or os.environ.get("CXX") or "g++"
        cxx_path = Path(configured_cxx)
        if cxx_path.is_absolute():
            if not cxx_path.is_file():
                raise MissingDependency(f"Missing configured PBC helper compiler: {cxx_path}")
            cxx = str(cxx_path)
        else:
            resolved_cxx = shutil.which(configured_cxx)
            if resolved_cxx is None:
                raise MissingDependency(f"Missing PBC helper compiler: {configured_cxx}")
            cxx = resolved_cxx
        lz4_link_arg = (
            "-llz4 " if archive_has_undefined_symbol(libs[0], "LZ4_", cxx) else ""
        )
        helper_runtime_lib = method.get("helper_runtime_lib")
        rpath_arg = (
            f"-Wl,-rpath,{q(Path(helper_runtime_lib))} "
            if helper_runtime_lib
            else ""
        )
        build_case = dict(case)
        build_case["case_id"] = f"_build__{slug(method['name'])}__pbc_record_helper_v3"
        compile_cmd = (
            f"{q(cxx)} -O3 -std=c++17 -I {q(method_dir / 'src')} {q(source)} "
            f"-L{q(method_dir / 'third-party/install/lib')} "
            f"-L{q(method_dir / 'third-party/install/lib64')} "
            f"-L{q(method_dir / 'third-party/build/zstd/source/lib')} "
            f"-L{q(method_dir / 'third-party/build/hyperscan/source/lib')} "
            f"{rpath_arg}"
            f"-Wl,--start-group {q(libs[0])} -Wl,-Bstatic -lzstd -lhs {lz4_link_arg}-Wl,-Bdynamic "
            f"-lpthread -ldl -lm {q(libs[1])} {q(libs[2])} -Wl,--end-group -o {q(helper)}"
        )
        self.run_command(build_case, "build_pbc_record_helper", compile_cmd, cache, timeout=max(self.timeout, 3600))
        return helper

    def ensure_pbc_query_archive(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> tuple[Path, Path]:
        defaults = method["defaults"]
        max_record_size = int(defaults.get("max_record_size", 1048576))
        observed_max = self.max_line_length(input_file)
        if observed_max > max_record_size:
            raise Unsupported(
                f"PBC file API max record size is {max_record_size} bytes, "
                f"but {case['dataset']} contains a {observed_max}-byte record"
            )
        cache = self.query_cache / "PBC" / slug(method["name"]) / slug(case["dataset"])
        pattern = cache / "patterns.pat"
        archive = cache / "archive.pbcq"
        marker = cache / "READY"
        cache.mkdir(parents=True, exist_ok=True)
        training_sample, training_records, training_bytes = self.prepare_pbc_training_sample(input_file, cache, defaults)
        cache_signature = {
            "record_archive_format": "PBCR1",
            "input": str(input_file),
            "input_sha256": sha256_file(input_file),
            "method": method["name"],
            "compress_method": defaults["compress_method"],
            "pattern_size": int(defaults["pattern_size"]),
            "train_threads": int(defaults["train_threads"]),
            "training_bytes_min": int(defaults["training_bytes_min"]),
            "training_records": training_records,
            "training_bytes": training_bytes,
            "training_sample_sha256": sha256_file(training_sample),
        }
        if marker.exists() and pattern.is_file() and archive.is_file():
            try:
                ready = json.loads(marker.read_text("utf-8"))
            except json.JSONDecodeError:
                ready = {}
            if all(ready.get(key) == value for key, value in cache_signature.items()):
                return archive, pattern
        for stale in (pattern, archive, marker):
            stale.unlink(missing_ok=True)
        helper = self.pbc_record_helper(case, method)
        binary = self.method_root(method) / "bin/pbc"
        cache_case = dict(case)
        cache_case["case_id"] = f"_query_prepare__{slug(method['name'])}__{slug(case['dataset'])}"
        train_cmd = (
            f"{q(binary)} --train-pattern -i {q(training_sample)} -p {q(pattern)} "
            f"--compress-method {q(defaults['compress_method'])} "
            f"--pattern-size {int(defaults['pattern_size'])} "
            f"--train-data-number {training_records} "
            f"--train-thread-num {int(defaults['train_threads'])}"
        )
        training = self.run_command(cache_case, "train", train_cmd, cache)
        prepare_cmd = (
            f"{q(helper)} --mode prepare --input {q(input_file)} --pattern {q(pattern)} "
            f"--archive {q(archive)} --method {q(defaults['compress_method'])}"
        )
        prepare = self.run_command(cache_case, "record_frame_compress", prepare_cmd, cache)
        marker.write_text(
            json.dumps(
                {
                    "created_at": utc_now(),
                    **cache_signature,
                    "training_time_s": training.elapsed_s,
                    "prepare_time_s": prepare.elapsed_s,
                    "archive_size_bytes": total_size([archive, pattern]),
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        return archive, pattern

    def run_pbc_query(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        archive, pattern = self.ensure_pbc_query_archive(case, method, input_file)
        helper = self.pbc_record_helper(case, method)
        defaults = method["defaults"]
        archive_size = total_size([archive, pattern])
        command = (
            "set -o pipefail && "
            f"{q(helper)} --mode dump --archive {q(archive)} --pattern {q(pattern)} "
            f"--method {q(defaults['compress_method'])} | "
            + self.text_query_command(
                "-",
                self.query_spec_path(case),
                backend="pbc-record-decompress-scan",
            )
        )
        return self.run_verified_query(
            case,
            input_file,
            work,
            command,
            (
                "PBC query mode uses record-level decompression scan over a framed PBC archive; "
                "this is not compressed-state predicate evaluation"
            ),
            archive_size,
        )

    def run_pbc(self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path) -> dict[str, Any]:
        if case["experiment"] == "query":
            return self.run_pbc_query(case, method, input_file, work)
        binary = self.method_root(method) / "bin/pbc"
        archive = work / "archive.pbc"
        restored = work / "restored.log"
        defaults = method["defaults"]
        max_record_size = int(defaults.get("max_record_size", 1048576))
        observed_max = self.max_line_length(input_file)
        if observed_max > max_record_size:
            raise Unsupported(
                f"PBC file API max record size is {max_record_size} bytes, "
                f"but {case['dataset']} contains a {observed_max}-byte record"
            )
        zstd_cli = self.pbc_zstd_cli(method) if "external_zstd_level" in defaults else None
        offline_training = case.get("_pbc_offline_training")
        if offline_training is None:
            offline_training = self.ensure_pbc_offline_pattern(
                case,
                method,
                input_file,
            )
        pattern = Path(offline_training["pattern"])
        count_pattern = (
            not case.get("_external_partition")
            or int(case.get("_external_partition_index", 0)) == 0
        )
        compress_method_arg = f"--compress-method {q(defaults['compress_method'])}"
        if "external_lzma_level" in defaults:
            pbc_archive = work / "archive.pbc_only"
            archive = work / "archive.pbc_only.lzma"
            decoded_archive = work / "archive.decoded.pbc_only"
            lzma_level = int(defaults["external_lzma_level"])
            compress = self.run_command(
                case,
                "compress",
                "set -o pipefail && "
                f"{q(binary)} --compress -i {q(input_file)} -p {q(pattern)} -o {q(pbc_archive)} "
                f"{compress_method_arg} && "
                f"xz --format=lzma -{lzma_level} -c {q(pbc_archive)} > {q(archive)}",
                work,
            )
            decompress = self.run_command(
                case,
                "decompress",
                "set -o pipefail && "
                f"xz --format=lzma -d -c {q(archive)} > {q(decoded_archive)} && "
                f"{q(binary)} --decompress -i {q(decoded_archive)} -p {q(pattern)} -o {q(restored)} "
                f"{compress_method_arg}",
                work,
            )
            adapter_note = (
                f"PBC_ONLY archive externally compressed with xz --format=lzma -{lzma_level}; "
                "compressed size includes pattern file and the LZMA-compressed PBC archive."
            )
        elif "external_zstd_level" in defaults:
            pbc_archive = work / "archive.pbc_only"
            archive = work / "archive.pbc_only.zst"
            decoded_archive = work / "archive.decoded.pbc_only"
            zstd_level = int(defaults["external_zstd_level"])
            compress = self.run_command(
                case,
                "compress",
                "set -o pipefail && "
                f"{q(binary)} --compress -i {q(input_file)} -p {q(pattern)} -o {q(pbc_archive)} "
                f"{compress_method_arg} && "
                f"{q(zstd_cli)} -q -{zstd_level} -c {q(pbc_archive)} > {q(archive)}",
                work,
            )
            decompress = self.run_command(
                case,
                "decompress",
                "set -o pipefail && "
                f"{q(zstd_cli)} -q -d -c {q(archive)} > {q(decoded_archive)} && "
                f"{q(binary)} --decompress -i {q(decoded_archive)} -p {q(pattern)} -o {q(restored)} "
                f"{compress_method_arg}",
                work,
            )
            adapter_note = (
                f"Paper-aligned PBC-Z file pipeline: PBC_ONLY archive followed by whole-file "
                f"Zstd level {zstd_level}; compressed size includes the pattern file and "
                "the Zstd-compressed PBC archive."
            )
        else:
            compress = self.run_command(
                case,
                "compress",
                f"{q(binary)} --compress -i {q(input_file)} -p {q(pattern)} -o {q(archive)} "
                f"{compress_method_arg}",
                work,
            )
            decompress = self.run_command(
                case,
                "decompress",
                f"{q(binary)} --decompress -i {q(archive)} -p {q(pattern)} -o {q(restored)} "
                f"{compress_method_arg}",
                work,
            )
            adapter_note = (
                f"Official PBC file CLI with {defaults['compress_method']} and PBCF2 "
                "varint-length record framing; both PBC and PBC-F use the same file I/O path, "
                "and compressed size includes the pattern file and PBC archive."
            )
        metrics = self.base_metrics(
            input_file,
            method,
            [archive],
            compress,
            decompress,
            restored,
            include_paths=[pattern] if count_pattern else [],
            notes=(
                f"{adapter_note} Shared offline PBC pattern profile="
                f"{offline_training['compress_method']} was trained once on the complete "
                f"effective dataset and reused across all external blocks and parameter "
                f"values; cache_hit={str(bool(offline_training['cache_hit'])).lower()}, "
                f"cache_signature={offline_training['signature_sha256']}, original training "
                f"time={float(offline_training['training_time_s']):.6f}s, training sample "
                f"{offline_training['training_records']} records/"
                f"{offline_training['training_bytes']} bytes, sample_sha256="
                f"{offline_training['training_sample_sha256']}. Compression throughput and "
                f"peak RSS exclude offline training; the shared pattern file is counted once "
                f"per parameter case."
            ),
        )
        metrics["training_time_s"] = float(offline_training["training_time_s"])
        metrics["training_peak_rss_kib"] = offline_training.get("training_peak_rss_kib", "")
        metrics["model_size_bytes"] = pattern.stat().st_size
        metrics["model_reused"] = True
        return metrics

    def run_elise(self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path) -> dict[str, Any]:
        script = self.method_root(method) / "elise_plain.py"
        python = method.get("python", "python3")
        if not script.is_file():
            raise MissingDependency(f"缺少 {script}")
        defaults = method["defaults"]
        model = work / "model.npz"
        archive = work / "archive.elise"
        restored = work / "restored.log"
        train_cmd = (
            f"{q(python)} {q(script)} train -i {q(input_file)} -m {q(model)} "
            f"--max-bytes {int(defaults['training_bytes'])} "
            f"--timesteps {int(defaults['timesteps'])} --hidden-size {int(defaults['hidden_size'])} "
            f"--batch-size {int(defaults['batch_size'])} --epochs {int(defaults['epochs'])} "
            f"--seed {int(defaults['seed'])}"
        )
        training = self.run_command(case, "train", train_cmd, work)
        compress = self.run_command(
            case,
            "compress",
            f"{q(python)} {q(script)} compress -i {q(input_file)} -m {q(model)} -o {q(archive)} "
            f"--streams {int(defaults['streams'])}",
            work,
        )
        decompress = self.run_command(
            case,
            "decompress",
            f"{q(python)} {q(script)} decompress -i {q(archive)} -m {q(model)} -o {q(restored)}",
            work,
        )
        metrics = self.base_metrics(
            input_file,
            method,
            [archive],
            compress,
            decompress,
            restored,
            include_paths=[model, Path(str(model) + ".json")],
            notes=f"模型训练时间 {training.elapsed_s:.6f}s；使用仓库现代纯文本入口，大小包含模型。",
        )
        metrics["peak_rss_kib"] = max(
            [x for x in [metrics["peak_rss_kib"] or None, training.peak_rss_kib] if x is not None],
            default="",
        )
        return metrics

    def run_logblock(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        method_dir = self.method_root(method)
        script = method_dir / "run_logblock_batch.py"
        if not script.is_file():
            raise MissingDependency(f"缺少 LogBlock 完整无损入口：{script}")
        python = self.method_python(method, method_dir)
        cli_name = self.datasets[case["dataset"]].get("cli_name", case["dataset"])
        block_bytes = int(method.get("defaults", {}).get("block_bytes", 16 * 1024))
        archive = work / "archive.logblock.lz4pack"
        restored = work / "restored.log"
        compress = self.run_command(
            case,
            "logblock_lossless_compress",
            f"{q(python)} {q(script)} compress --input {q(input_file)} "
            f"--output {q(archive)} --dataset {q(cli_name)} --block-bytes {block_bytes}",
            work,
        )
        decompress = self.run_command(
            case,
            "logblock_lossless_decompress",
            f"{q(python)} {q(script)} decompress --input {q(archive)} --output {q(restored)}",
            work,
        )
        if not restored.is_file():
            raise RuntimeError("LogBlock complete decompression produced no restored.log")
        stats = parse_json_object(compress.stdout_path, "LogBlock compression")
        required = {
            "processed_blocks": int,
            "oversize_blocks": int,
            "container_bytes": int,
            "backend": str,
        }
        for name, expected_type in required.items():
            if not isinstance(stats.get(name), expected_type):
                raise RuntimeError(
                    f"LogBlock compression output has invalid {name!r}: {stats.get(name)!r}"
                )
        metrics = self.base_metrics(
            input_file,
            method,
            [archive],
            compress,
            decompress,
            restored,
            notes=(
                "Full-input byte-exact LogBlock lossless-v1: whole-record blocks are "
                f"formed at target={block_bytes} bytes, transposed into delimiter/field "
                "columns, encoded with LogBlock constant/delta/dictionary/common-prefix "
                "heuristics, and independently compressed as raw LZ4 blocks in a versioned "
                "length-framed pack. Decompression time includes LZ4 decoding, inverse column "
                "transforms, record reconstruction and restored-file writes. Per-frame and "
                "complete-file SHA-256 checks are enforced by the codec; the experiment runner "
                "independently verifies restored.log against the effective input."
            ),
        )
        metrics["logblock_block_bytes"] = block_bytes
        metrics["logblock_candidate_blocks"] = int(stats["processed_blocks"])
        metrics["logblock_processed_blocks"] = int(stats["processed_blocks"])
        metrics["logblock_sampled_blocks"] = ""
        metrics["logblock_oversize_blocks"] = int(stats["oversize_blocks"])
        metrics["logblock_backend"] = str(stats["backend"])
        metrics["logblock_container_bytes"] = int(stats["container_bytes"])
        return metrics

    def split_loggrep(self, input_file: Path, chunks: Path, block_bytes: int) -> None:
        if chunks.exists() and any(chunks.iterdir()):
            return
        chunks.mkdir(parents=True, exist_ok=True)
        command = (
            f"split -C {block_bytes} -d -a 6 --additional-suffix=.log "
            f"{q(input_file)} {q(chunks / 'block-')}"
        )
        proc = subprocess.run(["bash", "-lc", command], text=True, capture_output=True)
        if proc.returncode:
            raise RuntimeError(f"LogGrep 分块失败: {proc.stderr}")

    def run_loggrep(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        if case["experiment"] == "query":
            return self.run_loggrep_query(case, method, input_file, work)
        block_bytes = int(
            case.get("parameter_value")
            if case.get("parameter") == "block_bytes"
            else method["defaults"]["block_bytes"]
        )
        chunks = work / "chunks"
        archive = work / "archive"
        script = self.method_root(method) / "compression/LogGrep-compression.py"
        compress_cmd = (
            f"mkdir -p {q(chunks)} && split -C {block_bytes} -d -a 6 "
            f"--additional-suffix=.log {q(input_file)} {q(chunks / 'block-')} "
            f"&& cd {q(script.parent)} && python3 {q(script.name)} -I {q(chunks)} -O {q(archive)}"
        )
        compress = self.run_command(case, "split_compress", compress_cmd, work)
        if total_size([archive]) <= 0:
            raise RuntimeError("LogGrep 命令返回成功，但压缩目录为空")
        return self.base_metrics(
            input_file,
            method,
            [archive],
            compress,
            notes="LogGrep 公开包不提供完整解压入口；分块时间计入压缩时间。",
        )

    def ensure_loggrep_query_archive(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> Path:
        cache = self.query_cache / "LogGrep" / slug(case["dataset"])
        archive = cache / "archive"
        marker = cache / "READY"
        if marker.exists() and archive.is_dir():
            return archive
        cache.mkdir(parents=True, exist_ok=True)
        chunks = cache / "chunks"
        normalized_input = cache / "input.final-newline.log"
        with input_file.open("rb") as source, normalized_input.open("wb") as target:
            shutil.copyfileobj(source, target, length=8 * 1024 * 1024)
            if input_file.stat().st_size:
                source.seek(-1, os.SEEK_END)
                if source.read(1) not in {b"\n", b"\r"}:
                    target.write(b"\n")
        script = self.method_root(method) / "compression/LogGrep-compression.py"
        block_bytes = int(method["defaults"]["block_bytes"])
        cache_case = dict(case)
        cache_case["case_id"] = f"_query_prepare__LogGrep__{slug(case['dataset'])}"
        command = (
            f"rm -rf {q(chunks)} {q(archive)} && mkdir -p {q(chunks)} "
            f"&& split -C {block_bytes} -d -a 6 --additional-suffix=.log "
            f"{q(normalized_input)} {q(chunks / 'block-')} "
            f"&& cd {q(script.parent)} && python3 {q(script.name)} -I {q(chunks)} -O {q(archive)}"
        )
        self.run_command(cache_case, "compress_for_query", command, cache)
        if total_size([archive]) <= 0:
            raise RuntimeError("LogGrep 查询准备返回成功，但压缩目录为空")
        marker.write_text(utc_now(), "utf-8")
        return archive

    def clear_cache(self) -> tuple[bool, str]:
        try:
            subprocess.run(["sync"], check=True, timeout=60)
            Path("/proc/sys/vm/drop_caches").write_text("3\n", encoding="ascii")
            return True, "cleared"
        except Exception as exc:
            return False, f"failed: {type(exc).__name__}: {exc}"

    def run_loggrep_query(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        instance = self.query_instance(case)
        query_spec = instance["query"]
        query_id = case["query_id"]
        if query_id in {"Q1", "Q6"}:
            query_commands = [str(query_spec["keyword"])]
        elif query_id == "Q2":
            query_commands = [str(query_spec["token"])]
        elif query_id == "Q3":
            query_commands = [str(query_spec["needle"])]
        else:
            raise Unsupported(
                f"LogGrep public CLI cannot implement frozen {query_id} "
                f"({query_spec['kind']}) exactly"
            )
        archive = self.ensure_loggrep_query_archive(case, method, input_file)
        binary = self.method_root(method) / "cmdline_loggrep/thulr_cmdline"
        repetitions = int(self.defaults["query_repetitions"])
        warmups = int(self.defaults["query_warmups"])
        top_k = int(self.defaults.get("query_top_k", 1000))
        is_point_lookup = query_spec.get("kind") == "point_lookup"
        return_limit = query_result_limit(
            query_id, str(query_spec.get("kind", "")), top_k
        )
        is_limited = return_limit is not None
        record_count = int(instance["record_count"])
        initial_material_limit = int(return_limit) if is_limited else record_count
        elapsed_ms: list[float] = []
        observed_counts: list[int] = []
        source_match_counts: list[int] = []
        materialized_counts: list[int] = []
        result_digests: list[str] = []
        material_limits_used: list[int] = []
        peak_rss_values: list[int] = []
        cache_states: list[str] = []
        expected_count = int(query_spec["baseline_count"])
        expected_returned = (
            min(expected_count, int(return_limit)) if is_limited else expected_count
        )
        for index in range(warmups + repetitions):
            cleared, state = self.clear_cache()
            cache_states.append(state)
            if not cleared and not self.args.allow_warm_cache:
                raise Unsupported(
                    "无法按工作簿要求在每次查询前清空 OS page cache；可显式传 --allow-warm-cache 降级运行"
                )
            started = time.perf_counter()
            counts: list[int] = []
            repetition_materialized: list[str] = []
            current_material_limit = min(record_count, initial_material_limit)
            for part, query_command in enumerate(query_commands, start=1):
                attempt = 0
                while True:
                    attempt += 1
                    stage = (
                        f"query_{case['query_id']}_{index + 1}_{part}_{attempt}"
                    )
                    if query_command.startswith("--"):
                        command = (
                            f"LOGGREP_MATERIAL_LIMIT={current_material_limit} "
                            f"{q(binary)} {q(archive)} {query_command}"
                        )
                    else:
                        command = (
                            f"LOGGREP_MATERIAL_LIMIT={current_material_limit} "
                            f"{q(binary)} {q(archive)} {q(query_command)}"
                        )
                    result = self.run_command(case, stage, command, work)
                    count = loggrep_match_count(result.stdout_path)
                    if count is None:
                        raise RuntimeError(
                            "LogGrep query did not emit SearchTotalEntriesNum: "
                            f"{result.stdout_path}"
                        )
                    materialized = loggrep_materialized_lines(result.stdout_path)
                    exact_materialized = [
                        line
                        for line in materialized
                        if frozen_text_line_matches(
                            query_id, query_spec, line
                        )
                    ]
                    if (
                        not is_limited
                        or len(exact_materialized) >= expected_returned
                        or current_material_limit >= min(record_count, count)
                    ):
                        counts.append(count)
                        repetition_materialized.extend(exact_materialized)
                        break
                    current_material_limit = min(
                        record_count,
                        max(current_material_limit + 1, current_material_limit * 2),
                    )
                if index >= warmups and result.peak_rss_kib is not None:
                    peak_rss_values.append(result.peak_rss_kib)
            if index >= warmups:
                elapsed_ms.append((time.perf_counter() - started) * 1000)
                source_match_count = sum(counts)
                source_match_counts.append(source_match_count)
                matched = (
                    repetition_materialized[: int(return_limit)]
                    if is_limited
                    else repetition_materialized
                )
                observed_counts.append(len(matched))
                materialized_counts.append(len(repetition_materialized))
                result_digests.append(text_records_digest(matched))
                material_limits_used.append(current_material_limit)
        if (
            is_point_lookup
            and source_match_counts
            and all(count == 0 for count in source_match_counts)
        ):
            raise Unsupported(
                "LogGrep's public compressed index cannot address the frozen "
                f"identifier {query_spec['token']!r} on {case['dataset']}; "
                "the raw point-query baseline is one record"
            )
        stable = bool(observed_counts) and len(set(observed_counts)) == 1
        stable = (
            stable
            and len(set(materialized_counts)) == 1
            and len(set(result_digests)) == 1
        )
        correct = (
            stable
            and observed_counts[0] == expected_returned
            and (
                not is_point_lookup
                or result_digests[0] == query_spec["expected_record_digest"]
            )
        )
        return {
            "status": "FAILED_CORRECTNESS" if correct is False else "OK",
            "stage": "query",
            "raw_size_bytes": input_file.stat().st_size,
            "line_count": self.metadata(input_file)[1],
            "query_n": repetitions,
            **query_latency_metrics(elapsed_ms),
            "peak_rss_kib": max(peak_rss_values, default=""),
            "correct": correct,
            "cache_clear": "; ".join(sorted(set(cache_states))),
            "notes": (
                "Native LogGrep compressed-state matcher with source materialization "
                f"restored; semantics={query_result_semantics(query_id, str(query_spec.get('kind', '')), top_k)}; "
                f"returned_count={observed_counts[0] if observed_counts else 'unknown'}; "
                f"materialized_candidates={materialized_counts[0] if materialized_counts else 'unknown'}; "
                f"source_match_count={source_match_counts[0] if source_match_counts else 'unknown'}; "
                f"frozen raw baseline={expected_count}; "
                f"initial_material_limit={initial_material_limit}; "
                f"material_limit_used={material_limits_used[0] if material_limits_used else 'unknown'}; "
                f"query_instance_id={query_spec['query_instance_id']}."
            ),
        }

    def ensure_logcrisp_query_archive(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path
    ) -> Path:
        cache = self.query_cache / "LogCrisp" / slug(case["dataset"])
        archive_dir = cache / "archive"
        model_dir = cache / "model"
        outer_archive = self.logcrisp_outer_archive_path(cache)
        marker = cache / "READY.systematic-outer-zstd-v3.json"
        sample_ratio = float(method["defaults"]["sample_ratio"])
        secondary_zstd_level = int(method["defaults"].get("secondary_zstd_level", 3))
        input_stat = input_file.stat()
        signature = {
            "input": str(input_file.resolve()),
            "input_size_bytes": input_stat.st_size,
            "input_mtime_ns": input_stat.st_mtime_ns,
            "sample_ratio": sample_ratio,
            "sample_method": "systematic_evenly_spaced",
            "archive_accounting": "outer_zstd_tar_v1",
            "secondary_zstd_level": secondary_zstd_level,
        }
        if marker.is_file() and archive_dir.is_dir() and model_dir.is_dir():
            try:
                cached = json.loads(marker.read_text("utf-8"))
            except (OSError, json.JSONDecodeError):
                cached = {}
            if all(cached.get(key) == value for key, value in signature.items()):
                return archive_dir

        cache.mkdir(parents=True, exist_ok=True)
        internal = cache / "internal_decompressed"
        outer_restored = cache / "outer_restored"
        for directory in (model_dir, archive_dir, internal, outer_restored):
            if directory.exists():
                shutil.rmtree(directory)
            directory.mkdir(parents=True, exist_ok=True)

        method_dir = self.method_root(method)
        trainer = method_dir / "LogCrisp_trainer_var/Trainer"
        compressor = method_dir / "LogCrisp_compression_var/Compressor"
        decompressor = method_dir / "LogCrisp_compression_var/decompressTest/DeCompressor"
        seed, sample_lines = self.prepare_logcrisp_training_sample(
            input_file,
            cache / "sample.log",
            sample_ratio,
        )
        model_prefix = model_dir / "template"
        output_prefix = archive_dir / "block0"
        cache_case = dict(case)
        cache_case["case_id"] = f"_query_prepare__LogCrisp__{slug(case['dataset'])}"
        training = self.run_command(
            cache_case,
            "train",
            f"{q(trainer)} -I {q(seed)} -O {q(model_prefix)}",
            cache,
        )
        inner_compress_command = (
            f"{q(compressor)} -I {q(input_file)} -O {q(output_prefix)} "
            f"-T {q(model_prefix)} -P 0"
        )
        outer_compress_command = self.logcrisp_outer_compress_command(
            cache,
            output_prefix,
            model_dir,
            outer_archive,
            secondary_zstd_level,
        )
        self.run_command(
            cache_case,
            "compress_for_query",
            f"{inner_compress_command} && ({outer_compress_command})",
            cache,
        )
        archive_profile = self.logcrisp_archive_profile(archive_dir, model_dir)
        if not archive_profile["zst_paths"]:
            raise RuntimeError("LogCrisp query preparation did not generate a .zst archive")
        zst = archive_profile["zst_paths"][0]
        if not outer_archive.is_file() or outer_archive.stat().st_size <= 0:
            raise RuntimeError("LogCrisp outer Zstd compression produced no archive")
        outer_decompress_command = self.logcrisp_outer_decompress_command(
            outer_archive, outer_restored
        )
        restored_zst = outer_restored / "archive" / zst.name
        self.run_command(
            cache_case,
            "internal_decompress",
            f"({outer_decompress_command}) && "
            f"{q(decompressor)} -I {q(restored_zst)} -O {q(internal)}/",
            cache,
        )
        marker.write_text(
            json.dumps(
                {
                    **signature,
                    "created_at": utc_now(),
                    "archive_size_bytes": outer_archive.stat().st_size,
                    "training_time_s": training.elapsed_s,
                    "logcrisp_sample_lines": sample_lines,
                    "logcrisp_zst_bytes": archive_profile["logcrisp_zst_bytes"],
                    "logcrisp_eid_bytes": archive_profile["logcrisp_eid_bytes"],
                    "logcrisp_model_bytes": archive_profile["logcrisp_model_bytes"],
                    "logcrisp_excluded_outlier_bytes": archive_profile[
                        "logcrisp_excluded_outlier_bytes"
                    ],
                    "logcrisp_excluded_debug_meta_bytes": archive_profile[
                        "logcrisp_excluded_debug_meta_bytes"
                    ],
                    "logcrisp_outer_zstd_bytes": outer_archive.stat().st_size,
                    "logcrisp_outer_zstd_level": secondary_zstd_level,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        return archive_dir

    def run_logcrisp_query(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        archive = self.ensure_logcrisp_query_archive(case, method, input_file)
        outer_archive = self.logcrisp_outer_archive_path(archive.parent)
        if not outer_archive.is_file():
            raise RuntimeError("LogCrisp query cache is missing its outer Zstd archive")
        archive_size = outer_archive.stat().st_size
        command = self.text_query_command(
            input_file,
            self.query_spec_path(case),
            backend="logcrisp-decoded-scan-fallback",
        )
        return self.run_verified_query(
            case,
            input_file,
            work,
            command,
            (
                "LogCrisp public code has no native query engine; this records a "
                "decompress-scan fallback over the effective input after preparing a real "
                "LogCrisp archive and is not comparable to native indexed query latency"
            ),
            archive_size,
        )

    def run_logcrisp(
        self, case: dict[str, Any], method: dict[str, Any], input_file: Path, work: Path
    ) -> dict[str, Any]:
        if case["experiment"] == "query":
            return self.run_logcrisp_query(case, method, input_file, work)
        method_dir = self.method_root(method)
        trainer = method_dir / "LogCrisp_trainer_var/Trainer"
        compressor = method_dir / "LogCrisp_compression_var/Compressor"
        decompressor = (
            method_dir / "LogCrisp_compression_var/decompressTest/DeCompressor"
        )
        secondary_zstd_level = int(method["defaults"].get("secondary_zstd_level", 3))
        seed, sample_lines = self.prepare_logcrisp_training_sample(
            input_file,
            work / "sample.log",
            float(method["defaults"]["sample_ratio"]),
        )
        model_dir = work / "model"
        archive_dir = work / "archive"
        internal = work / "internal_decompressed"
        outer_restored = work / "outer_restored"
        outer_archive = self.logcrisp_outer_archive_path(work)
        model_dir.mkdir()
        archive_dir.mkdir()
        internal.mkdir()
        outer_restored.mkdir()
        model_prefix = model_dir / "template"
        output_prefix = archive_dir / "block0"
        training = self.run_command(
            case, "train", f"{q(trainer)} -I {q(seed)} -O {q(model_prefix)}", work
        )
        inner_compress_command = (
            f"{q(compressor)} -I {q(input_file)} -O {q(output_prefix)} "
            f"-T {q(model_prefix)} -P 0"
        )
        outer_compress_command = self.logcrisp_outer_compress_command(
            work,
            output_prefix,
            model_dir,
            outer_archive,
            secondary_zstd_level,
        )
        compress = self.run_command(
            case,
            "compress",
            f"{inner_compress_command} && ({outer_compress_command})",
            work,
        )
        archive_profile = self.logcrisp_archive_profile(archive_dir, model_dir)
        if not archive_profile["zst_paths"]:
            raise RuntimeError("LogCrisp 没有生成 .zst 文件")
        zst = archive_profile["zst_paths"][0]
        if not outer_archive.is_file() or outer_archive.stat().st_size <= 0:
            raise RuntimeError("LogCrisp 外层 Zstd 二次压缩没有生成归档")
        outer_decompress_command = self.logcrisp_outer_decompress_command(
            outer_archive, outer_restored
        )
        restored_zst = outer_restored / "archive" / zst.name
        decompress = self.run_command(
            case,
            "internal_decompress",
            f"({outer_decompress_command}) && "
            f"{q(decompressor)} -I {q(restored_zst)} -O {q(internal)}/",
            work,
        )
        metrics = self.base_metrics(
            input_file,
            method,
            [outer_archive],
            compress,
            decompress,
            notes=(
                f"训练时间 {training.elapsed_s:.6f}s；使用覆盖全文件的确定性均匀采样 "
                f"({sample_lines} 行)。将内部 .zst、.eid 与模板打包后执行外层 Zstd -"
                f"{secondary_zstd_level} 二次压缩；压缩大小只统计外层归档，并排除 .zst 已包含的重复 "
                ".outlier 和调试 .zst.meta。公开包只输出内部单元，尚不具备完整日志重建。"
            ),
        )
        metrics.update(
            {
                key: value
                for key, value in archive_profile.items()
                if key.startswith("logcrisp_")
            }
        )
        metrics.update(
            {
                "training_time_s": training.elapsed_s,
                "training_peak_rss_kib": training.peak_rss_kib,
                "model_size_bytes": archive_profile["logcrisp_model_bytes"],
                "model_reused": False,
                "logcrisp_sample_method": "systematic_evenly_spaced",
                "logcrisp_sample_lines": sample_lines,
                "logcrisp_match_failure_rate": self.logcrisp_match_failure_rate(compress),
                "logcrisp_outer_zstd_bytes": outer_archive.stat().st_size,
                "logcrisp_outer_zstd_level": secondary_zstd_level,
            }
        )
        metrics["peak_rss_kib"] = max(
            [x for x in [metrics["peak_rss_kib"] or None, training.peak_rss_kib] if x is not None],
            default="",
        )
        return metrics

    def result_base(self, case: dict[str, Any], work: Path, started: str) -> dict[str, Any]:
        return {
            "case_id": case["case_id"],
            "experiment": case["experiment"],
            "method": case["method"],
            "dataset": case["dataset"],
            "query_id": case.get("query_id", ""),
            "parameter": case.get("parameter", ""),
            "parameter_value": case.get("parameter_value", ""),
            "parameter_condition": case.get("parameter_condition", ""),
            "started_at": started,
            "work_dir": str(work),
        }

    def cleanup_case_artifacts(self, case: dict[str, Any], work: Path, status: str) -> bool:
        retain_failure = status in {"FAILED", "TIMEOUT", "FAILED_CORRECTNESS"}
        if self.artifact_policy == "all" or (
            self.artifact_policy == "failures" and retain_failure
        ):
            return False

        shutil.rmtree(work, ignore_errors=True)
        ascii_work = self.ascii_stage_root() / f"{case['case_id']}-{os.getpid()}"
        shutil.rmtree(ascii_work, ignore_errors=True)
        log_prefix = f"{case['case_id']}.{self.process_tag}."
        if self.logs_root.exists():
            for path in self.logs_root.iterdir():
                if path.is_file() and path.name.startswith(log_prefix):
                    path.unlink(missing_ok=True)
        return True

    def run_case(
        self, case: dict[str, Any], *, record_result: bool = True
    ) -> dict[str, Any] | None:
        if record_result and case["case_id"] in self.completed:
            self.emit("case_resume_skip", case_id=case["case_id"])
            return None
        started = utc_now()
        work = self.stage_dir(case)
        base = self.result_base(case, work, started)
        self.emit("case_start", case_id=case["case_id"])
        try:
            method = self.methods[case["method"]]
            if method["adapter"] == "unavailable":
                raise MissingDependency(method["reason"])
            self.ensure_format_supported(case, method)
            self.ensure_ready(method, case)
            sample_limit = None if self.using_preexported_datasets else self.max_input_bytes
            source_file = self.dataset_file(
                case["dataset"],
                sample_limit if not case.get("parameter") == "raw_size_bytes" else None,
            )
            input_file = source_file
            if case.get("parameter") == "raw_size_bytes":
                if self.max_input_bytes > 0 and int(case["parameter_value"]) > self.max_input_bytes:
                    raise Unsupported(
                        f"raw_size_bytes={case['parameter_value']} exceeds --max-input-bytes={self.max_input_bytes}; "
                        "raise the cap or set --max-input-bytes 0 for full scale experiments"
                    )
                input_file = self.prefix_file(
                    input_file,
                    int(case["parameter_value"]),
                    case["dataset"],
                    int(self.defaults.get("scale_size_tolerance_bytes", 0)),
                )
            if self.args.smoke_test:
                input_file = self.smoke_file(input_file, case["dataset"])
            elif not self.using_preexported_datasets:
                input_file = self.sampled_input_file(input_file, case["dataset"])
            sampled_input_file = input_file
            input_file, method_input_transform = self.prepare_method_input(
                case,
                method,
                input_file,
            )
            if case["experiment"] == "query":
                self.frozen_query_instance(case, input_file, work)
            metrics = self.run_adapter(case, method, input_file, work)
            input_metrics = self.sample_metrics(
                source_file,
                sampled_input_file,
                case["dataset"],
            )
            if method_input_transform:
                existing_transform = str(input_metrics.get("input_transform") or "")
                transform_name = str(method_input_transform["transform"])
                input_metrics["input_path"] = str(input_file)
                input_metrics["input_transform"] = (
                    f"{existing_transform}+{transform_name}"
                    if existing_transform
                    else transform_name
                )
                previous_removed = input_metrics.get("input_transform_removed_bytes")
                removed_bytes = int(method_input_transform["removed_bytes"])
                if previous_removed not in ("", None):
                    removed_bytes += int(previous_removed)
                input_metrics["input_transform_removed_bytes"] = removed_bytes
                if input_metrics.get("input_transform_removed_records") in ("", None):
                    input_metrics["input_transform_removed_records"] = 0
                if not input_metrics.get("source_sha256"):
                    input_metrics["source_sha256"] = method_input_transform["source_sha256"]
                input_metrics["effective_input_sha256"] = method_input_transform[
                    "effective_sha256"
                ]
                transform_note = (
                    "PBC JSON author-described re-line preprocessing converted JSON string "
                    f"newline escapes into physical record boundaries: "
                    f"{method_input_transform['source_records']} source records -> "
                    f"{method_input_transform['effective_records']} PBC records "
                    f"({method_input_transform['embedded_newline_splits']} splits); "
                    f"maximum effective record size="
                    f"{method_input_transform['maximum_effective_record_size']} bytes. "
                    "Compression ratio uses the transformed input byte count; deterministic "
                    "preprocessing time is excluded from compression time."
                )
                metrics["notes"] = (
                    f"{metrics.get('notes', '')} {transform_note}".strip()
                )
            metrics.update(input_metrics)
            if metrics.get("status") == "OK" and metrics.get("correct") is False:
                metrics["status"] = "FAILED_CORRECTNESS"
                metrics["stage"] = "verify"
            if metrics.get("status") == "FAILED_CORRECTNESS":
                issue_message = (
                    "查询输出不稳定或结果计数与原始基线不一致"
                    if case["experiment"] == "query"
                    else "解压结果的 SHA-256 与原始输入不一致"
                )
                self.record_issue(
                    case,
                    "CorrectnessMismatch",
                    issue_message,
                    "verify",
                )
            row = {**base, **metrics, "finished_at": utc_now()}
        except Unsupported as exc:
            row = {
                **base,
                "status": "SKIPPED_UNSUPPORTED",
                "stage": "preflight",
                "error_type": type(exc).__name__,
                "error_message": str(exc),
                "finished_at": utc_now(),
            }
        except MissingDataset as exc:
            row = {
                **base,
                "status": "SKIPPED_MISSING_DATASET",
                "stage": "preflight",
                "error_type": type(exc).__name__,
                "error_message": str(exc),
                "finished_at": utc_now(),
            }
            self.record_exception(case, exc, "preflight")
        except MissingDependency as exc:
            row = {
                **base,
                "status": "SKIPPED_UNAVAILABLE",
                "stage": "preflight",
                "error_type": type(exc).__name__,
                "error_message": str(exc),
                "finished_at": utc_now(),
            }
            self.record_exception(case, exc, "preflight")
        except TimeoutError as exc:
            row = {
                **base,
                "status": "TIMEOUT",
                "stage": "run",
                "error_type": type(exc).__name__,
                "error_message": str(exc),
                "finished_at": utc_now(),
            }
            self.record_exception(case, exc, "run")
        except Exception as exc:
            row = {
                **base,
                "status": "FAILED",
                "stage": "run",
                "error_type": type(exc).__name__,
                "error_message": str(exc),
                "finished_at": utc_now(),
            }
            self.record_exception(case, exc, "run")
        if self.cleanup_case_artifacts(case, work, str(row["status"])):
            row["work_dir"] = ""
            row["stdout_log"] = ""
            row["stderr_log"] = ""
            cleanup_note = f"artifacts removed by policy={self.artifact_policy}"
            row["notes"] = "; ".join(filter(None, [str(row.get("notes", "")), cleanup_note]))
        if record_result:
            self.append_result(row)
            self.completed.add(case["case_id"])
        self.emit("case_finish", case_id=case["case_id"], status=row["status"])
        return row

    def run_repeated_main(self, cases: list[dict[str, Any]]) -> None:
        warmups = int(getattr(self.args, "main_warmups", 1))
        repetitions = int(getattr(self.args, "main_repetitions", 5))
        seed = int(getattr(self.args, "main_order_seed", 20260811))
        paired_loglite = bool(getattr(self.args, "paired_loglite_order", False))
        schedule = build_main_execution_schedule(
            cases,
            warmups=warmups,
            repetitions=repetitions,
            seed=seed,
            paired_loglite=paired_loglite,
        )
        self.emit(
            "main_schedule",
            message=(
                f"{len(cases)} cases; {warmups} warm-up + {repetitions} timed; "
                f"seed={seed}; paired_loglite={paired_loglite}"
            ),
        )
        for scheduled in schedule:
            if self.interrupted or (self.run_dir / "STOP").exists():
                break
            original_case_id = str(scheduled["original_case_id"])
            if original_case_id in self.completed:
                continue
            schedule_id = str(scheduled["schedule_id"])
            if schedule_id in self.completed_repetitions:
                self.emit("repetition_resume_skip", case_id=schedule_id)
                continue
            repetition_case = {
                key: value
                for key, value in scheduled.items()
                if key
                not in {
                    "original_case_id",
                    "phase",
                    "repetition",
                    "order_index",
                    "schedule_id",
                }
            }
            repetition_case["case_id"] = schedule_id
            self.emit(
                "repetition_start",
                case_id=schedule_id,
                original_case_id=original_case_id,
                phase=scheduled["phase"],
                repetition=scheduled["repetition"],
                order_index=scheduled["order_index"],
            )
            row = self.run_case(repetition_case, record_result=False)
            if row is None:
                raise RuntimeError(f"Repetition unexpectedly skipped: {schedule_id}")
            self.append_repetition(scheduled, row)
            self.emit(
                "repetition_finish",
                case_id=schedule_id,
                status=row["status"],
            )

        for case in cases:
            if case["case_id"] in self.completed:
                continue
            timed_rows: list[dict[str, Any]] = []
            for repetition in range(1, repetitions + 1):
                schedule_id = f"{case['case_id']}__timed_{repetition:02d}"
                row = self.completed_repetitions.get(schedule_id)
                if row is None:
                    break
                timed_rows.append(row)
            if len(timed_rows) != repetitions:
                continue
            aggregate = aggregate_main_repetitions(case, timed_rows, warmups, seed)
            self.append_result(aggregate)
            self.completed.add(case["case_id"])
            self.emit(
                "case_aggregate_finish",
                case_id=case["case_id"],
                status=aggregate["status"],
                successful_repetitions=aggregate["successful_repetitions"],
            )

    def summarize(self, cases: list[dict[str, Any]]) -> dict[str, Any]:
        counts: dict[str, int] = {}
        if self.results_path.exists():
            with self.results_path.open("r", encoding="utf-8-sig", newline="") as stream:
                for row in csv.DictReader(stream):
                    counts[row["status"]] = counts.get(row["status"], 0) + 1
        summary = {
            "finished_at": utc_now(),
            "planned_cases": len(cases),
            "recorded_cases": sum(counts.values()),
            "status_counts": counts,
            "results_csv": str(self.results_path),
            "repetitions_csv": str(self.repetitions_path),
            "exceptions_jsonl": str(self.exceptions_path),
            "events_jsonl": str(self.events_path),
            "stop_file": str(self.run_dir / "STOP"),
            "interrupted": self.interrupted,
        }
        self.summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), "utf-8")
        return summary

    def run(self) -> int:
        if self.args.dry_run:
            return self._run_unlocked()
        self.acquire_run_lock()
        try:
            return self._run_unlocked()
        finally:
            self.release_run_lock()

    def _run_unlocked(self) -> int:
        cases = self.plan()
        if self.args.dry_run:
            main_cases = [case for case in cases if case["experiment"] == "main"]
            schedule = build_main_execution_schedule(
                main_cases,
                warmups=int(getattr(self.args, "main_warmups", 1)),
                repetitions=int(getattr(self.args, "main_repetitions", 5)),
                seed=int(getattr(self.args, "main_order_seed", 20260811)),
                paired_loglite=bool(
                    getattr(self.args, "paired_loglite_order", False)
                ),
            ) if main_cases else []
            print(
                json.dumps(
                    {
                        "cases": len(cases),
                        "scheduled_main_executions": len(schedule),
                        "preview": cases[:20],
                        "schedule_preview": schedule[:20],
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0
        self.prepare_run(cases)
        self.emit(
            "run_start",
            message=f"{len(cases)} cases",
            run_dir=str(self.run_dir),
            pid=self.pid,
        )
        main_cases = [case for case in cases if case["experiment"] == "main"]
        if main_cases:
            self.run_repeated_main(main_cases)
        for case in cases:
            if case["experiment"] == "main":
                continue
            if self.interrupted or (self.run_dir / "STOP").exists():
                self.emit("run_stopped", message="检测到中断或 STOP 文件")
                break
            self.run_case(case)
        summary = self.summarize(cases)
        if self.artifact_policy != "all" and len(self.completed) >= len(cases):
            shutil.rmtree(self.query_cache, ignore_errors=True)
        self.emit("run_finish", message=json.dumps(summary["status_counts"], ensure_ascii=False))
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 130 if self.interrupted else 0


def create_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="根据日志压缩合并.xlsx的一致口径运行全部非消融实验。"
    )
    parser.add_argument("--root", required=True, help="工作区根目录（WSL/Linux 路径）")
    parser.add_argument("--code-root", default="", help="算法源码/二进制根目录；默认等于 --root")
    parser.add_argument("--experiments", default="main,sensitivity,query")
    parser.add_argument("--methods", default="", help="逗号分隔；空值表示全部")
    parser.add_argument(
        "--query-methods",
        default="",
        help="只限制 query 实验的方法；空值时沿用 --methods",
    )
    parser.add_argument("--datasets", default="", help="逗号分隔；空值表示全部")
    parser.add_argument(
        "--case-file",
        default="",
        help="JSON selector rules; only matching planned cases are executed",
    )
    parser.add_argument("--timeout-seconds", type=int, default=0)
    parser.add_argument("--resume", default="", help="继续已有 run-* 目录")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--smoke-test", action="store_true")
    parser.add_argument("--allow-warm-cache", action="store_true")
    parser.add_argument("--include-unavailable", action="store_true", help="Plan methods that are known to have no runnable adapter")
    parser.add_argument("--include-unsupported", action="store_true", help="Plan format/query combinations that will be recorded as unsupported")
    parser.add_argument("--max-input-bytes", type=int, default=None, help="Cap each effective input file; 0 disables sampling")
    parser.add_argument("--sample-chunks", type=int, default=0, help="Number of random whole-line chunks per sampled dataset")
    parser.add_argument("--sample-seed", type=int, default=None, help="Base seed for reproducible random sampling")
    parser.add_argument(
        "--main-warmups",
        type=int,
        default=1,
        help="Untimed warm-up executions per main-experiment case (default: 1)",
    )
    parser.add_argument(
        "--main-repetitions",
        type=int,
        default=5,
        help="Timed executions per main-experiment case (default: 5)",
    )
    parser.add_argument(
        "--main-order-seed",
        type=int,
        default=20260811,
        help="Seed for dataset-local method order randomization",
    )
    parser.add_argument(
        "--paired-loglite-order",
        action="store_true",
        help=(
            "Require exactly LogLite-b and LogLite-BZ and alternate AB/BA order; "
            "use an even --main-repetitions value"
        ),
    )
    parser.add_argument(
        "--artifact-policy",
        choices=("all", "failures", "metrics"),
        default="failures",
        help="all=保留全部产物；failures=仅保留失败现场（默认）；metrics=只保留指标和异常记录",
    )
    parser.add_argument("--build", action="store_true", help="兼容选项；默认即会构建缺失二进制")
    parser.add_argument("--no-build", action="store_true", help="不构建缺失二进制，只记录为不可用")
    return parser


def main() -> int:
    args = create_parser().parse_args()
    runner = ExperimentRunner(args)

    def handle_signal(signum: int, _frame: Any) -> None:
        runner.interrupted = True
        print(f"\n收到信号 {signum}，当前子进程结束后停止。", file=sys.stderr, flush=True)

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    try:
        return runner.run()
    except Exception as exc:
        print(f"启动失败: {type(exc).__name__}: {exc}", file=sys.stderr)
        traceback.print_exc()
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
