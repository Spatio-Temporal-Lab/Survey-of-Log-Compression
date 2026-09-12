#!/usr/bin/env python3
"""Execute one frozen query instance over a prepared LogCloud archive."""

from __future__ import annotations

import argparse
import json
import os
import re
import resource
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import pyarrow.parquet as pq

from rottnest.indices.logcloud_index import search_index_logcloud

from query_workload import ANY_TOKEN_RE, evaluate_rows, records_digest


LOG_COLUMN = "log"
ROW_ID_COLUMN = "__row_id__"


@contextmanager
def native_stdout_to_stderr() -> Iterator[None]:
    """Keep native/Python search diagnostics away from the JSONL protocol."""
    sys.stdout.flush()
    saved_stdout = os.dup(1)
    try:
        os.dup2(2, 1)
        yield
    finally:
        sys.stdout.flush()
        os.dup2(saved_stdout, 1)
        os.close(saved_stdout)


def load_rows(archive_dir: Path) -> list[tuple[int, str]]:
    rows: list[tuple[int, str]] = []
    for shard in sorted((archive_dir / "input_parts").glob("*.parquet")):
        table = pq.read_table(shard, columns=[LOG_COLUMN, ROW_ID_COLUMN])
        rows.extend(
            (int(row_id), str(line))
            for line, row_id in zip(
                table[LOG_COLUMN].to_pylist(),
                table[ROW_ID_COLUMN].to_pylist(),
                strict=True,
            )
        )
    if not rows:
        raise RuntimeError(f"No LogCloud Parquet rows found in {archive_dir}")
    return rows


def native_terms(instance: dict[str, object]) -> list[str]:
    query_id = instance["query_id"]
    query = instance["query"]
    if query_id in {"Q1", "Q6"}:
        return [str(query["keyword"])]
    if query_id == "Q2":
        token = str(query["token"])
        terms = [token]
        if ":" in token:
            terms.append(token.rsplit(":", 1)[0])
        terms.extend(
            part
            for part in re.split(r"[:/@\\]+", token)
            if len(part) >= 3
        )
        return list(dict.fromkeys(terms))
    if query_id == "Q3":
        return [str(query["needle"])]
    raise ValueError(f"LogCloud native literal search is not configured for {query_id}")


def native_candidates(
    archive_dir: Path,
    name: str,
    terms: list[str],
    limit: int,
    instance: dict[str, Any] | None = None,
    result_limit: int | None = None,
    quiet: bool = False,
) -> tuple[list[tuple[int, str]], float, list[str]]:
    previous = Path.cwd()
    rows_by_id: dict[int, str] = {}
    search_elapsed_ms = 0.0
    terms_tried: list[str] = []
    try:
        os.chdir(archive_dir)
        for term in terms:
            terms_tried.append(term)
            started = time.perf_counter()
            if quiet:
                with native_stdout_to_stderr():
                    result = search_index_logcloud(
                        [name],
                        term,
                        limit,
                        columns=[ROW_ID_COLUMN],
                    )
            else:
                result = search_index_logcloud(
                    [name],
                    term,
                    limit,
                    columns=[ROW_ID_COLUMN],
                )
            search_elapsed_ms += (time.perf_counter() - started) * 1000
            if result is None or not result.height:
                continue
            if ROW_ID_COLUMN not in result.columns:
                raise RuntimeError(
                    "LogCloud search did not return __row_id__. Use the patched "
                    "rottnest backend that forwards requested Parquet columns."
                )
            rows_by_id.update(
                {
                    int(row_id): str(line)
                    for row_id, line in zip(
                        result[ROW_ID_COLUMN].to_list(),
                        result[LOG_COLUMN].to_list(),
                        strict=True,
                    )
                }
            )
            if (
                instance is not None
                and result_limit is not None
                and len(matching_rows(rows_by_id.items(), instance, result_limit))
                >= result_limit
            ):
                break
            if instance is None:
                break
    finally:
        os.chdir(previous)
    rows = sorted(rows_by_id.items())
    if instance is not None:
        rows = matching_rows(rows, instance, result_limit)
    return rows, search_elapsed_ms, terms_tried


def row_matches(row: tuple[int, str], instance: dict[str, Any]) -> bool:
    _, line = row
    query_id = str(instance["query_id"])
    query = instance["query"]
    if query_id in {"Q1", "Q6"}:
        return str(query["keyword"]) in line
    if query_id == "Q2":
        return str(query["token"]) in ANY_TOKEN_RE.findall(line)
    if query_id == "Q3":
        return str(query["needle"]) in line
    raise ValueError(f"LogCloud native literal search is not configured for {query_id}")


def matching_rows(
    rows: Iterator[tuple[int, str]] | list[tuple[int, str]],
    instance: dict[str, Any],
    limit: int | None,
) -> list[tuple[int, str]]:
    matched: list[tuple[int, str]] = []
    for row in rows:
        if row_matches(row, instance):
            matched.append(row)
            if limit is not None and len(matched) >= limit:
                break
    return matched


def execute_native_request(
    archive_dir: Path,
    name: str,
    instance: dict[str, Any],
    result_limit: int | None,
    candidate_limit: int,
    max_candidate_limit: int,
    include_rows: bool,
    quiet: bool,
) -> dict[str, Any]:
    current_limit = max(1, min(candidate_limit, max_candidate_limit))
    search_elapsed_ms = 0.0
    terms_tried: list[str] = []
    rows: list[tuple[int, str]] = []
    while True:
        rows, attempt_elapsed_ms, attempt_terms = native_candidates(
            archive_dir,
            name,
            native_terms(instance),
            current_limit,
            instance=instance,
            result_limit=result_limit,
            quiet=quiet,
        )
        search_elapsed_ms += attempt_elapsed_ms
        terms_tried.extend(attempt_terms)
        if (
            result_limit is None
            or len(rows) >= result_limit
            or current_limit >= max_candidate_limit
        ):
            break
        current_limit = min(
            max_candidate_limit, max(current_limit + 1, current_limit * 2)
        )
    payload = evaluate_rows(rows, instance)
    payload["backend"] = "logcloud-native"
    payload["returned_count"] = len(rows)
    payload["record_digest"] = records_digest(
        (line for _, line in rows),
        str(instance["dataset_format"]),
    )
    payload["search_elapsed_ms"] = search_elapsed_ms
    payload["terms_tried"] = terms_tried
    payload["candidate_limit_used"] = current_limit
    payload["peak_rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if include_rows:
        payload["rows"] = rows
    return payload


def serve(archive_dir: Path, name: str) -> None:
    print(
        json.dumps(
            {"event": "ready", "pid": os.getpid(), "backend": "logcloud-native"},
            sort_keys=True,
        ),
        flush=True,
    )
    for request_line in sys.stdin:
        request_line = request_line.strip()
        if not request_line:
            continue
        request: dict[str, Any] = {}
        try:
            request = json.loads(request_line)
            if request.get("command") == "shutdown":
                print(json.dumps({"event": "shutdown"}), flush=True)
                return
            payload = execute_native_request(
                archive_dir,
                name,
                request["instance"],
                request.get("result_limit"),
                int(request["candidate_limit"]),
                int(request.get("max_candidate_limit", request["candidate_limit"])),
                bool(request.get("include_rows", True)),
                quiet=True,
            )
            payload["request_id"] = request.get("request_id")
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True), flush=True)
        except Exception as exc:
            print(
                json.dumps(
                    {
                        "request_id": request.get("request_id"),
                        "error_type": type(exc).__name__,
                        "error_message": str(exc),
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                ),
                flush=True,
            )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive-dir", type=Path, required=True)
    parser.add_argument("--name", default="archive")
    parser.add_argument("--query-spec", type=Path)
    parser.add_argument("--backend", choices=("native", "scan"), default="native")
    parser.add_argument("--limit", type=int)
    parser.add_argument("--server", action="store_true")
    args = parser.parse_args()

    archive_dir = args.archive_dir.resolve()
    if args.server:
        serve(archive_dir, args.name)
        return
    if args.query_spec is None or args.limit is None:
        parser.error("--query-spec and --limit are required outside --server mode")
    instance = json.loads(args.query_spec.read_text("utf-8"))
    if args.backend == "native":
        rows, search_elapsed_ms, terms_tried = native_candidates(
            archive_dir,
            args.name,
            native_terms(instance),
            args.limit,
            instance=instance,
        )
    else:
        rows = load_rows(archive_dir)
        search_elapsed_ms = 0.0
        terms_tried = []
    payload = evaluate_rows(rows, instance)
    payload["backend"] = f"logcloud-{args.backend}"
    payload["returned_count"] = len(rows)
    payload["record_digest"] = records_digest(
        (line for _, line in rows),
        str(instance["dataset_format"]),
    )
    payload["search_elapsed_ms"] = search_elapsed_ms
    payload["terms_tried"] = terms_tried
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
