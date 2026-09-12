#!/usr/bin/env python3
"""Evaluate Q1/Q2/Q3/Q5/Q7 over a CLP logging-library IR archive."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from clp_ffi_py.ir import ClpIrFileReader, FullStringWildcardQuery, QueryBuilder

from text_query_adapter import payload


TERMS = {
    "Q1": ("ERROR",),
    "Q2": ("Exception", "WARN"),
    "Q7": ("__CODEX_INTENTIONAL_NO_MATCH_7f93a1__",),
}


def event_row(event: object) -> tuple[int, str]:
    return int(event.get_index()), str(event.get_log_message())


def native_rows(archive: Path, query_id: str) -> list[tuple[int, str]]:
    candidates_by_id: dict[int, str] = {}
    for term in TERMS[query_id]:
        query = QueryBuilder()
        query.add_wildcard_query(
            FullStringWildcardQuery(f"*{term}*", case_sensitive=True)
        )
        with ClpIrFileReader(archive) as reader:
            for event in reader.search(query.build()):
                row_id, line = event_row(event)
                candidates_by_id[row_id] = line
    candidates = sorted(candidates_by_id.items())
    # Apply the experiment's exact, case-sensitive predicate after the native
    # compressed-state candidate search so counts match the raw baseline.
    if query_id == "Q1":
        return [row for row in candidates if "ERROR" in row[1]]
    if query_id == "Q2":
        return [row for row in candidates if "Exception" in row[1] or "WARN" in row[1]]
    return [row for row in candidates if TERMS[query_id][0] in row[1]]


def scan_rows(archive: Path) -> list[tuple[int, str]]:
    with ClpIrFileReader(archive) as reader:
        return [event_row(event) for event in reader]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--query-id", choices=("Q1", "Q2", "Q3", "Q5", "Q7"), required=True)
    parser.add_argument("--backend", choices=("native", "scan"), required=True)
    args = parser.parse_args()
    rows = native_rows(args.archive, args.query_id) if args.backend == "native" else scan_rows(args.archive)
    print(json.dumps(payload(args.query_id, rows, f"clp-ir-{args.backend}"), ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
