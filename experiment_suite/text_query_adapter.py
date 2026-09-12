#!/usr/bin/env python3
"""Evaluate one frozen Q1-Q8 instance over line-oriented input."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from query_workload import evaluate_stream


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Input file or - for stdin")
    parser.add_argument("--query-spec", type=Path, required=True)
    parser.add_argument("--backend", default="raw-scan")
    args = parser.parse_args()

    instance = json.loads(args.query_spec.read_text("utf-8"))
    if args.input == "-":
        payload = evaluate_stream(sys.stdin.buffer, instance)
    else:
        with Path(args.input).open("rb") as stream:
            payload = evaluate_stream(stream, instance)
    payload["backend"] = args.backend
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
