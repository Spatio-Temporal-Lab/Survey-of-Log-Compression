#!/usr/bin/env python3
"""Render and minimally validate dataset-specific Cowic column hints."""
from __future__ import annotations

import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re


MIN_SUCCESS_RATIO = 0.99
MIN_NUMBER_DISTINCT_RATIO = 0.10
UINT32_MAX = (1 << 32) - 1

# Conservative, schema-level hints only.  Columns are 1-based after Cowic's
# own space/bracket splitter.  Empty lists intentionally use PhraseDict for
# every column.
PROFILES = {
    "HDFS": [
        {"column": 3, "type": "Number", "semantic": "process identifier"},
    ],
    "Hadoop": [],
    "Spark": [],
    "Zookeeper": [],
    "OpenStack": [],
    "BGL": [
        {"column": 2, "type": "Number", "semantic": "epoch event identifier"},
    ],
    "HPC": [
        {"column": 1, "type": "Number", "semantic": "event identifier"},
    ],
    "Thunderbird": [
        {"column": 2, "type": "Number", "semantic": "epoch event identifier"},
    ],
    "Windows": [],
    "Linux": [],
    "Mac": [],
    "Android_v1": [],
    "HealthApp": [],
    "Apache": [],
    "OpenSSH": [],
    "Proxifier": [],
}

PROFILE_NOTES = {
    "HDFS": "Column 3 is a varying numeric process identifier; leading-zero date/time columns are excluded.",
    "Hadoop": "Date and time are split and lack a timezone; no stable numeric or IP key passed the rule.",
    "Spark": "Multiline stack-trace records do not expose a stable typed column under Cowic splitting.",
    "Zookeeper": "Date and time are split and lack a timezone; no stable numeric or IP key passed the rule.",
    "OpenStack": "The numeric PID column has only 8.11% distinct values, below the fixed 10% rule.",
    "BGL": "Column 2 is a varying numeric epoch event identifier.",
    "HPC": "Column 1 is a varying numeric event identifier; later numeric-looking columns change semantics.",
    "Thunderbird": "Column 2 is a varying numeric epoch event identifier; the day column is low-cardinality.",
    "Windows": "The timestamp is not a timezone-bearing Cowic timestamp column; no numeric or IP key passed.",
    "Linux": "The syslog timestamp is split and lacks a timezone; its day field is low-cardinality.",
    "Mac": "The syslog timestamp is split and lacks a timezone; its day field is low-cardinality.",
    "Android_v1": "Numeric PID/TID columns have fewer than 10% distinct values.",
    "HealthApp": "Pipe-delimited fields remain one column under Cowic's space-based splitter.",
    "Apache": "This is an Apache error log, not the access-log schema in Cowic's example; its timestamp lacks a timezone.",
    "OpenSSH": "The syslog timestamp is split and lacks a timezone; its day field is low-cardinality.",
    "Proxifier": "The bracketed timestamp lacks the timezone required by Cowic's Timestamp model.",
}

OPEN = b"([{'\""
CLOSE = b")]}'\""


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def split_cowic_columns(record: bytes) -> list[bytes]:
    """Faithful Python translation of Cowic src/model/spliter.cpp:52-76."""
    columns: list[bytes] = []
    last_open = None
    delimiter_found = False
    last_split = 0
    index = 0
    while index < len(record):
        value = record[index]
        if value == ord("\\"):
            index += 2
            continue
        if delimiter_found and value != ord(" "):
            columns.append(record[last_split:index])
            last_split = index
            delimiter_found = False
        if last_open is None:
            try:
                last_open = OPEN.index(value)
            except ValueError:
                pass
        elif value == CLOSE[last_open]:
            last_open = None
        if last_open is None and value == ord(" "):
            delimiter_found = True
        index += 1
    if last_split < len(record):
        columns.append(record[last_split:])
    return columns


def valid_number(value: bytes) -> bool:
    stripped = value.strip()
    if re.fullmatch(rb"[0-9]+", stripped) is None:
        return False
    # Cowic's unanchored POSIX expression parses a leading-zero value such as
    # 081109 as numeric 0 plus a string suffix.  Do not call that a validated
    # numerical column in the experiment profile.
    if len(stripped) > 1 and stripped.startswith(b"0"):
        return False
    number = int(stripped)
    if number > UINT32_MAX:
        return False
    # Cowic uses Number(0, "", "") as its illegal sentinel.  Leading or
    # trailing separators make zero distinguishable, as in non-first columns.
    return number != 0 or value != stripped


def valid_ip(value: bytes) -> bool:
    match = re.fullmatch(
        rb"\s*[\[/]?([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})"
        rb"(?::[0-9]+)?[\],;]?\s*",
        value,
    )
    return bool(match) and all(int(part) <= 255 for part in match.groups())


def validate(sample: Path, hints: list[dict]) -> dict:
    totals = 0
    column_counts: dict[int, int] = defaultdict(int)
    successes: dict[tuple[int, str], int] = defaultdict(int)
    examples: dict[tuple[int, str], list[str]] = defaultdict(list)
    distinct: dict[tuple[int, str], set[bytes]] = defaultdict(set)
    with sample.open("rb") as stream:
        for raw in stream:
            record = raw[:-1] if raw.endswith(b"\n") else raw
            totals += 1
            columns = split_cowic_columns(record)
            for hint in hints:
                column = int(hint["column"])
                kind = str(hint["type"])
                key = (column, kind)
                if column > len(columns):
                    continue
                column_counts[column] += 1
                value = columns[column - 1]
                ok = valid_number(value) if kind == "Number" else valid_ip(value)
                if ok:
                    successes[key] += 1
                    distinct[key].add(value.strip())
                elif len(examples[key]) < 3:
                    examples[key].append(value.decode("utf-8", errors="replace"))
    checks = []
    for hint in hints:
        column = int(hint["column"])
        kind = str(hint["type"])
        key = (column, kind)
        present = column_counts[column]
        success = successes[key]
        present_ratio = present / totals if totals else 0.0
        success_ratio = success / totals if totals else 0.0
        distinct_values = len(distinct[key])
        distinct_ratio = distinct_values / success if success else 0.0
        accepted = present_ratio >= MIN_SUCCESS_RATIO and success_ratio >= MIN_SUCCESS_RATIO
        if kind == "Number":
            accepted = accepted and distinct_ratio >= MIN_NUMBER_DISTINCT_RATIO
        checks.append(
            {
                **hint,
                "records": totals,
                "column_present": present,
                "present_ratio": present_ratio,
                "parse_success": success,
                "success_ratio": success_ratio,
                "distinct_values": distinct_values,
                "distinct_ratio": distinct_ratio,
                "failed_examples": examples[key],
                "accepted": accepted,
            }
        )
    return {
        "records": totals,
        "minimum_success_ratio": MIN_SUCCESS_RATIO,
        "minimum_number_distinct_ratio": MIN_NUMBER_DISTINCT_RATIO,
        "checks": checks,
        "accepted": all(check["accepted"] for check in checks),
    }


def render(base_config: Path, dataset: str, sample: Path, output: Path, report: Path) -> dict:
    if dataset not in PROFILES:
        raise ValueError(f"No Cowic profile declared for dataset: {dataset}")
    if dataset not in PROFILE_NOTES:
        raise ValueError(f"No Cowic profile decision note declared for dataset: {dataset}")
    hints = PROFILES[dataset]
    validation = validate(sample, hints)
    if not validation["accepted"]:
        raise ValueError(f"Cowic column validation failed for {dataset}: {validation['checks']}")

    source_lines = base_config.read_text("utf-8").splitlines()
    active = {
        line.strip()
        for line in source_lines
        if line.strip() and not line.lstrip().startswith(";")
    }
    if "Model=ColumnWised" not in active or "DictColumnModel=PhraseDict" not in active:
        raise ValueError("Cowic profile requires the official ColumnWised+PhraseDict base")
    lines = [
        line for line in source_lines
        if not line.strip().startswith("SpecifyColumnModel=")
    ]
    if hints:
        value = "|".join(
            f"{int(hint['column'])};{hint['type']}"
            + (f";{hint['arg']}" if hint.get("arg") else "")
            for hint in hints
        )
        lines.append(f"SpecifyColumnModel={value}")
    else:
        lines.append("; No validated special column for this dataset; default PhraseDict is used.")
    output.parent.mkdir(parents=True, exist_ok=True)
    report.parent.mkdir(parents=True, exist_ok=True)
    output.write_text("\n".join(lines) + "\n", "utf-8")
    payload = {
        "dataset": dataset,
        "base_config": str(base_config.resolve()),
        "sample": str(sample.resolve()),
        "sample_size_bytes": sample.stat().st_size,
        "sample_sha256": sha256_file(sample),
        "hints": hints,
        "decision_note": PROFILE_NOTES[dataset],
        **validation,
    }
    report.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", "utf-8")
    return payload


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-config", type=Path, required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--sample", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args(argv)
    payload = render(args.base_config, args.dataset, args.sample, args.output, args.report)
    print(json.dumps(payload, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
