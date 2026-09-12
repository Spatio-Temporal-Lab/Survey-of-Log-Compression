#!/usr/bin/env python3
"""Measure fresh offline training only, using the existing validated adapters.

Linux/WSL execution; --dry-run and plan inspection also work on Windows.
No compression, decompression, query, or automatic dependency build is run.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import statistics
import sys
import time
import traceback
import uuid
from datetime import datetime, timezone

TRAINING_ADAPTERS = {"logzip", "logreducer", "logshrink", "pbc", "cowic", "logcrisp"}
CACHE_ATTRIBUTES = ("pbc_training_cache", "logzip_template_cache", "logreducer_template_cache",
                    "logshrink_template_cache", "logcrisp_model_cache")
FIELDS = ["method", "dataset", "repetition", "status", "training_time_s"]


def now():
    return datetime.now(timezone.utc).isoformat()


def digest_file(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for b in iter(lambda: f.read(8 * 1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()


def record_count(path):
    with Path(path).open("rb") as f:
        return sum(1 for _ in f)


def training_provenance(runner, method):
    """Fingerprint local training code/binaries, outside measured time."""
    root = runner.method_root(method)
    adapter = method["adapter"]
    binaries = {"pbc": "bin/pbc", "cowic": "bin/compressor_cmd_tool",
                "logcrisp": "LogCrisp_trainer_var/Trainer"}
    files = [root / binaries[adapter]] if adapter in binaries else []
    if adapter not in binaries:
        excluded = {".git", ".venv", "venv", "site-packages", "__pycache__"}
        for directory, dirs, names in os.walk(root):
            dirs[:] = [d for d in dirs if d not in excluded]
            files.extend(Path(directory) / n for n in names if n.endswith(".py"))
    if (root / "config.ini").is_file():
        files.append(root / "config.ini")
    return {"method_root": str(root.resolve()), "files": {
        str(p.relative_to(root)): digest_file(p) if p.is_file() else "MISSING"
        for p in sorted(files)}}


def write_json(path, data):
    tmp = Path(str(path) + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str) + "\n", "utf-8")
    tmp.replace(path)


def append_row(path, row):
    exists = path.exists() and path.stat().st_size > 0
    with path.open("a", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        if not exists:
            w.writeheader()
        w.writerow(row)
        f.flush()
        os.fsync(f.fileno())


def append_jsonl(path, row):
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def sample_policy(adapter, uniform_training_bytes=0):
    if uniform_training_bytes:
        details = {
            "logzip": "Drain template extraction on every record in the shared sample",
            "logreducer": "training.py -m Sam on every record; internal sampler bypassed",
            "logshrink": "parser/training.py -m Sam on every record; internal sampler bypassed",
            "cowic": "every escaped record; prevalidated dataset-specific column profile",
            "logcrisp": "Trainer on every record; runner ratio sampling bypassed",
            "pbc": "official --train-pattern command on every record; internal sample preparation bypassed",
        }
        return (
            f"shared systematic whole-record sample >= {uniform_training_bytes} bytes; "
            + details[adapter]
        )
    return {
        "logzip": "Drain on effective input; existing template candidates disabled",
        "logreducer": "training.py internal 20-line block sampling; original defaults; RNG not fixed",
        "logshrink": "training.py internal 20-line block sampling; zero-header; RNG not fixed",
        "pbc": "systematic whole records reaching configured training_bytes_min",
        "cowic": "prefix ceil(record_count * sample_ratio) after reversible percent escaping",
        "logcrisp": "systematic evenly spaced ceil(record_count * sample_ratio) records",
    }[adapter]


def prepare_uniform_training_sample(source, destination, manifest, target_bytes):
    """Create one deterministic, full-span, whole-record sample near target_bytes.

    The sample is reproduced for every method/repetition and its construction is
    inside that observation's measured offline-training interval.
    """
    source = Path(source)
    destination = Path(destination)
    manifest = Path(manifest)
    if target_bytes <= 0:
        raise ValueError("uniform training target must be positive")
    source_size = source.stat().st_size
    source_hash = digest_file(source)
    cached = {}
    if destination.is_file() and manifest.is_file():
        try:
            cached = json.loads(manifest.read_text("utf-8"))
        except (OSError, json.JSONDecodeError):
            cached = {}
        if (
            cached.get("source") == str(source.resolve())
            and cached.get("source_size_bytes") == source_size
            and cached.get("source_sha256") == source_hash
            and cached.get("target_bytes") == target_bytes
            and cached.get("sample_method") == "systematic_full_span_whole_records_min_bytes"
            and cached.get("sample_sha256") == digest_file(destination)
        ):
            return destination, cached

    total_records = record_count(source)
    if total_records == 0 or source_size == 0:
        raise ValueError(f"cannot sample empty training input: {source}")
    destination.parent.mkdir(parents=True, exist_ok=True)

    def write_count(sample_count):
        selected_position = 0
        next_index = 0
        written_records = 0
        written_bytes = 0
        with source.open("rb") as input_stream, destination.open("wb") as output:
            for record_index, record in enumerate(input_stream):
                if selected_position >= sample_count:
                    break
                if record_index != next_index:
                    continue
                output.write(record)
                written_records += 1
                written_bytes += len(record)
                selected_position += 1
                if selected_position < sample_count:
                    if sample_count == 1:
                        next_index = 0
                    else:
                        next_index = (selected_position * (total_records - 1)) // (sample_count - 1)
        if written_records != sample_count:
            raise RuntimeError(
                f"uniform sample expected {sample_count} records but wrote {written_records}"
            )
        return written_records, written_bytes

    if source_size <= target_bytes:
        shutil.copyfile(source, destination)
        sample_records, sample_bytes = total_records, source_size
    else:
        average_record_bytes = source_size / total_records
        sample_count = min(total_records, max(1, math.ceil(target_bytes / average_record_bytes)))
        sample_records, sample_bytes = write_count(sample_count)
        while sample_bytes < target_bytes and sample_count < total_records:
            needed = (sample_count * target_bytes + max(sample_bytes, 1) - 1) // max(sample_bytes, 1)
            sample_count = min(total_records, max(sample_count + 1, needed))
            sample_records, sample_bytes = write_count(sample_count)

    metadata = {
        "created_at": now(),
        "source": str(source.resolve()),
        "source_size_bytes": source_size,
        "source_records": total_records,
        "source_sha256": source_hash,
        "target_bytes": target_bytes,
        "training_sample": str(destination.resolve()),
        "training_sample_size_bytes": sample_bytes,
        "training_sample_records": sample_records,
        "sample_method": "systematic_full_span_whole_records_min_bytes",
        "sample_sha256": digest_file(destination),
    }
    write_json(manifest, metadata)
    return destination, metadata


def select_names(value, available, label):
    names = [n.strip() for n in value.split(",") if n.strip()] if value else list(available)
    unknown = set(names) - set(available)
    if unknown:
        raise ValueError(f"Unknown/non-training {label}: {', '.join(sorted(unknown))}")
    return list(dict.fromkeys(names))


def plan_cases(config, methods, datasets, repetitions):
    all_methods = {m["name"]: m for m in config["methods"] if m["adapter"] in TRAINING_ADAPTERS}
    all_datasets = {d["name"]: d for d in config["datasets"]}
    selected_methods = select_names(methods, all_methods, "methods")
    selected_datasets = select_names(datasets, all_datasets, "datasets")
    cases, excluded = [], []
    for dataset in selected_datasets:
        for method in selected_methods:
            m, d = all_methods[method], all_datasets[dataset]
            reason = ""
            if dataset in m.get("unsupported_datasets", []):
                reason = "configured unsupported dataset"
            elif d["format"] == "json" and m["adapter"] != "pbc":
                reason = "existing training adapter is text-only"
            elif m["adapter"] == "logshrink" and d.get("cli_name", dataset) not in m.get("supported_datasets", []):
                reason = "no validated LogShrink dataset profile"
            if reason:
                excluded.append({"method": method, "dataset": dataset, "reason": reason})
                continue
            for repetition in range(1, repetitions + 1):
                cases.append({"method": method, "dataset": dataset, "repetition": repetition})
    return cases, excluded


def make_runner(base, args, config, output):
    class OfflineRunner(base):
        # Even an explicitly configured external template must not bypass training.
        def logzip_template_candidates(self, case, method):
            return []

        # Correct record counting for files without a terminal newline.
        def metadata(self, path):
            key = path.resolve()
            if key not in self.input_meta:
                self.input_meta[key] = (path.stat().st_size, record_count(path))
            return self.input_meta[key]

        def run_command(self, case, stage, command, cwd, **kwargs):
            allowed = {"train", "train_templates", "generate_templates", "generate_templates_drain"}
            if stage not in allowed:
                raise RuntimeError(f"Offline-only runner refuses stage: {stage}")
            result = super().run_command(case, stage, command, cwd, **kwargs)
            self.training_stages.append(result)
            return result

    ns = argparse.Namespace(root=str(args.root), code_root=str(args.code_root or args.root),
        timeout_seconds=args.timeout_seconds, max_input_bytes=args.max_input_bytes,
        sample_chunks=0, sample_seed=None, resume=str(output), artifact_policy="all",
        case_file="", experiments="main", methods="", datasets="", smoke_test=False,
        dry_run=False, allow_warm_cache=True, no_build=True, build=False,
        include_unavailable=False, include_unsupported=False)
    runner = OfflineRunner(ns)
    runner.config = config
    runner.methods = {m["name"]: m for m in config["methods"]}
    runner.datasets = {d["name"]: d for d in config["datasets"]}
    runner.defaults = config["defaults"]
    runner.sample_chunks = int(runner.defaults.get("sample_chunks", 16))
    runner.sample_seed = int(runner.defaults.get("sample_seed", 20260707))
    runner.timeout = args.timeout_seconds or int(runner.defaults.get("stage_timeout_seconds", 21600))
    runner.cache_root = output / "input_cache"
    for p in (runner.work_root, runner.logs_root, runner.cache_root):
        p.mkdir(parents=True, exist_ok=True)
    runner.training_stages = []
    return runner


def cowic_profile_provenance(suite, dataset):
    """Return the immutable dataset-profile files used by a uniform Cowic run."""
    directory = Path(suite) / "cowic_configs"
    config = directory / f"{dataset}.ini"
    report = directory / f"{dataset}.validation.json"
    for path in (config, report):
        if not path.is_file():
            raise FileNotFoundError(f"Missing prevalidated Cowic dataset profile: {path}")
    return {
        "config": str(config.resolve()),
        "config_sha256": digest_file(config),
        "validation_report": str(report.resolve()),
        "validation_report_sha256": digest_file(report),
    }


def install_cowic_dataset_config(suite, dataset, sample_metadata, destination):
    """Install a profile only when it was validated on this exact shared sample."""
    provenance = cowic_profile_provenance(suite, dataset)
    report_path = Path(provenance["validation_report"])
    report = json.loads(report_path.read_text("utf-8"))
    expected = {
        "dataset": dataset,
        "sample_size_bytes": int(sample_metadata["training_sample_size_bytes"]),
        "records": int(sample_metadata["training_sample_records"]),
        "sample_sha256": sample_metadata["sample_sha256"],
        "accepted": True,
    }
    actual = {key: report.get(key) for key in expected}
    if actual != expected:
        raise ValueError(
            "Cowic dataset profile does not match the current 2 MiB sample; "
            f"regenerate and validate it before timing ({dataset}: expected={expected}, actual={actual})"
        )
    config_path = Path(provenance["config"])
    shutil.copy2(config_path, destination)
    hints = report.get("hints", [])
    hint_text = ", ".join(f"column {h['column']}={h['type']}" for h in hints)
    return (
        f"ColumnWised+PhraseDict; {hint_text}"
        if hint_text else
        "ColumnWised+PhraseDict; no validated special column"
    )


def prepare_full_sample_alias(source, staged):
    """Create both the input name and the .sample name expected by -m Sam trainers."""
    source = Path(source).resolve()
    staged = Path(staged)
    for path in (staged, Path(str(staged) + ".sample")):
        if path.exists() or path.is_symlink():
            path.unlink()
        path.symlink_to(source)
    return staged


def fresh_training(runner, case, method, source, attempt, q, total_size, uniform_training_bytes=0):
    """Prepare and train in a brand-new namespace; no existing model reuse."""
    for attr in CACHE_ATTRIBUTES:
        setattr(runner, attr, attempt / attr)
    runner.cache_root = attempt / "input_cache"
    runner.cache_root.mkdir()
    runner.logs_root = attempt / "logs"
    runner.logs_root.mkdir()
    runner.file_sha256 = {}
    runner.input_meta = {}
    runner.training_stages = []
    started = time.perf_counter()
    training_source = Path(source)
    sample_metadata = {
        "training_sample": str(training_source.resolve()),
        "training_sample_size_bytes": training_source.stat().st_size,
        "training_sample_records": record_count(training_source),
        "sample_sha256": digest_file(training_source),
        "sample_method": "method-specific legacy policy",
    }
    if uniform_training_bytes:
        training_source, sample_metadata = prepare_uniform_training_sample(
            source,
            attempt / "training_sample.log",
            attempt / "training_sample.json",
            uniform_training_bytes,
        )
    effective, transform = runner.prepare_method_input(case, method, training_source)
    training_effective = effective
    adapter = method["adapter"]
    cowic_column_policy = ""
    if adapter == "logzip":
        model = runner.ensure_logzip_offline_templates(case, method, effective)
        model_path = Path(model["templates"])
    elif adapter == "logreducer" and uniform_training_bytes:
        method_dir = runner.method_root(method)
        template_dir = attempt / "templates"
        template_dir.mkdir()
        staged = prepare_full_sample_alias(effective, attempt / "uniform.log")
        python = runner.python_command(method, method_dir)
        env = runner.env_prefix(runner.method_pythonpath(method, method_dir))
        header_length = int(method.get("defaults", {}).get("header_length", 5))
        runner.run_command(
            case,
            "train_templates",
            f"{env}{python} training.py -I {q(staged)} -T {q(template_dir)} "
            f"-L {header_length} -m Sam",
            method_dir,
        )
        model = {"cache_hit": False}
        model_path = template_dir
    elif adapter == "logshrink" and uniform_training_bytes:
        method_dir = runner.method_root(method)
        python_dir = method_dir / "python_compression"
        cli_name = runner.datasets[case["dataset"]].get("cli_name", case["dataset"])
        template_dir = attempt / "templates" / cli_name
        template_dir.mkdir(parents=True)
        normalized = attempt / f"{cli_name}.log"
        sample_alias = Path(str(normalized) + ".sample")
        if sample_alias.exists() or sample_alias.is_symlink():
            sample_alias.unlink()
        sample_alias.symlink_to(normalized.name)
        python = runner.python_command(method, method_dir)
        pythonpath = runner.method_pythonpath(method, method_dir, [attempt])
        env = runner.env_prefix(pythonpath)
        configured_python = Path(runner.method_python(method, method_dir))
        if configured_python.is_absolute():
            env = f"{env}PATH={q(configured_python.parent)}:$PATH "
        training_script = python_dir / "parser" / "training.py"
        framing_metadata = attempt / "training-framing.json"
        command = (
            "set -o pipefail && "
            f"{q(sys.executable)} {q(runner.suite / 'logshrink_newline_adapter.py')} --capture "
            f"--reference {q(effective)} --target {q(normalized)} "
            f"--metadata {q(framing_metadata)} && "
            f"{env}{python} {q(training_script)} -I {q(normalized)} "
            f"-T {q(template_dir)} -L 0 -m Sam"
        )
        runner.run_command(case, "train_templates", command, python_dir)
        training_effective = normalized
        transform = {"transform": "logshrink-terminal-newline-adapter"}
        model = {"cache_hit": False}
        model_path = template_dir
    elif adapter in {"logreducer", "logshrink"}:
        model = getattr(runner, f"ensure_{adapter}_offline_templates")(case, method, effective)
        model_path = Path(model["templates"])
    elif adapter == "pbc" and uniform_training_bytes:
        defaults = method["defaults"]
        binary = runner.method_root(method) / "bin" / "pbc"
        model_path = attempt / "patterns.pat"
        runner.run_command(
            case,
            "train",
            f"{q(binary)} --train-pattern -i {q(effective)} -p {q(model_path)} "
            f"--compress-method {q(str(defaults['compress_method']))} "
            f"--pattern-size {int(defaults['pattern_size'])} "
            f"--train-data-number {record_count(effective)} "
            f"--train-thread-num {int(defaults['train_threads'])}",
            attempt,
        )
        model = {"cache_hit": False}
    elif adapter == "pbc":
        model = runner.ensure_pbc_offline_pattern(case, method, effective)
        model_path = Path(model["pattern"])
    elif adapter == "logcrisp" and uniform_training_bytes:
        method_dir = runner.method_root(method)
        model_path = attempt / "model"
        model_path.mkdir()
        trainer = method_dir / "LogCrisp_trainer_var" / "Trainer"
        runner.run_command(
            case,
            "train",
            f"{q(trainer)} -I {q(effective)} -O {q(model_path / 'template')}",
            attempt,
        )
        model = {"cache_hit": False}
    elif adapter == "logcrisp":
        model = runner.ensure_logcrisp_offline_model(case, method, effective)
        model_path = Path(model["model_dir"])
    elif adapter == "cowic":
        method_dir = runner.method_root(method)
        config_path = method_dir / "config.ini"
        if uniform_training_bytes:
            cowic_column_policy = install_cowic_dataset_config(
                runner.suite,
                case["dataset"],
                sample_metadata,
                attempt / "config.ini",
            )
        elif config_path.is_file():
            shutil.copy2(config_path, attempt / "config.ini")
            cowic_column_policy = "source config copied unchanged"
        escaped = runner.cowic_escape_file(effective, attempt / "escaped.log", attempt / "escape.json")
        sample = escaped if uniform_training_bytes else runner.sample_lines(
            escaped, attempt / "sample.log", float(method["defaults"]["sample_ratio"])
        )
        model_path = attempt / "model.mdl"
        runner.run_command(case, "train", f"{q(method_dir / 'bin/compressor_cmd_tool')} -t {q(sample)} -m {q(model_path)}", attempt)
        training_effective = sample
        transform = {"transform": "cowic-percent-v1"}
        model = {"cache_hit": False}
    else:
        raise ValueError(f"No offline training adapter: {adapter}")
    elapsed = time.perf_counter() - started
    stages = runner.training_stages
    if model.get("cache_hit") or not stages:
        raise RuntimeError("Fresh training was bypassed; refusing cached/zero-time observation")
    model_files = list(attempt.glob("model.mdl*")) if adapter == "cowic" else [model_path]
    size = total_size(model_files)
    if size <= 0:
        raise RuntimeError(f"Training returned no nonempty model: {model_path}")
    train_s = sum(s.elapsed_s for s in stages)
    rss = [s.peak_rss_kib for s in stages if s.peak_rss_kib is not None]
    return {"effective_size_bytes": training_effective.stat().st_size,
        "effective_records": record_count(training_effective), "effective_sha256": digest_file(training_effective),
        "input_transform": transform.get("transform", "none"),
        "training_command_wall_s": train_s, "offline_pipeline_wall_s": elapsed,
        "preparation_and_wrapper_wall_s": max(0.0, elapsed - train_s),
        "training_peak_rss_kib": max(rss) if rss else "", "model_size_bytes": size,
        "cache_hit": False, "model_path": str(model_path),
        "cowic_column_policy": cowic_column_policy,
        "training_sample_path": str(training_source),
        "training_sample_size_bytes": sample_metadata["training_sample_size_bytes"],
        "training_sample_records": sample_metadata["training_sample_records"],
        "training_sample_sha256": sample_metadata["sample_sha256"],
        "training_sample_method": sample_metadata["sample_method"],
        "training_time_s": elapsed}


def summarize(path, cases, signatures):
    latest = {}
    if path.exists():
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                if not line.strip():
                    continue
                r = json.loads(line)
                if r["status"] == "OK":
                    latest[(r["method"], r["dataset"], int(r["repetition"]), r["signature"])] = r
    groups = {}
    for c in cases:
        key = (c["method"], c["dataset"])
        item = groups.setdefault(key, {"method":key[0], "dataset":key[1], "requested_repetitions":0, "observations":[]})
        item["requested_repetitions"] += 1
        signature = signatures.get(key)
        row = latest.get((*key, c["repetition"], signature))
        if row:
            item["observations"].append(row)
    result = []
    for item in groups.values():
        observations = item.pop("observations")
        item["successful_repetitions"] = len(observations)
        item["complete"] = len(observations) == item["requested_repetitions"]
        # No mean from a partial success subset masquerading as a complete result.
        for field in ("training_time_s",):
            values = [float(r[field]) for r in observations]
            item[field+"_mean"] = statistics.mean(values) if values and item["complete"] else None
            item[field+"_std"] = statistics.stdev(values) if len(values)>1 and item["complete"] else None
        result.append(item)
    return result


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--code-root", type=Path)
    p.add_argument("--config", type=Path, default=Path(__file__).with_name("experiment_config.json"))
    p.add_argument("--output", type=Path, help="Reuse the same directory to resume or add repetitions")
    p.add_argument("--methods", default="", help="Comma-separated configured training methods; PBC-L alias accepted")
    p.add_argument("--datasets", default="")
    p.add_argument("--repetitions", type=int, default=1)
    p.add_argument("--max-input-bytes", type=int, default=0, help="0: use current exported input without resampling")
    p.add_argument(
        "--uniform-training-bytes",
        type=int,
        default=0,
        help=(
            "Prepare one deterministic whole-record sample of at least this many bytes per "
            "dataset and train every non-PBC method on all of those records"
        ),
    )
    p.add_argument("--timeout-seconds", type=int, default=0)
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args(argv)
    if (
        args.repetitions < 1
        or args.max_input_bytes < 0
        or args.uniform_training_bytes < 0
        or args.timeout_seconds < 0
    ):
        p.error("repetitions must be positive; byte limits and timeout must be nonnegative")
    if args.max_input_bytes and args.uniform_training_bytes:
        p.error("--max-input-bytes and --uniform-training-bytes cannot be combined")
    config = json.loads(args.config.read_text("utf-8"))
    names = {m["name"] for m in config["methods"]}
    if "PBC-L" not in names and "PBC-LZMA-9-external" in names:
        args.methods = ",".join("PBC-LZMA-9-external" if x.strip()=="PBC-L" else x.strip() for x in args.methods.split(","))
    cases, excluded = plan_cases(config, args.methods, args.datasets, args.repetitions)
    if not cases:
        p.error("No supported training cases selected")
    plan = {"created_at":now(), "root":str(args.root.resolve()), "code_root":str((args.code_root or args.root).resolve()),
        "config":config, "cases":cases, "excluded":excluded, "warmups":0,
        "max_input_bytes":args.max_input_bytes, "cache_policy":"fresh model per method/dataset/repetition; no OS cache clearing",
        "uniform_training_bytes":args.uniform_training_bytes,
        "timing":"training_time_s: shared sample construction + method-specific input transform + training preparation + training command; dataset export/merge, pre-run source hashing and post-run verification excluded",
        "command_timing":"full trainer command wall-clock; in uniform mode LogReducer/LogShrink internal sampling is bypassed",
        "seed_policy":(
            "each method/repetition deterministically reproduces the same full-span whole-record "
            "sample and consumes every sampled record; sample extraction is included in training_time_s"
            if args.uniform_training_bytes else
            "original training adapters retained; LogReducer/LogShrink internal sampling not seeded"
        ),
        "cowic_column_policy":(
            "prevalidated per-dataset ColumnWised+PhraseDict profile; selected Number hints only"
            if args.uniform_training_bytes else "source config copied unchanged"
        )}
    if args.dry_run:
        print(json.dumps(plan, ensure_ascii=False, indent=2))
        return 0
    if sys.platform != "linux":
        p.error("Actual training requires Linux/WSL; --dry-run works on Windows")
    from run_experiments import ExperimentRunner, q, total_size, slug
    import fcntl
    output = (args.output or args.root / "experiment_results" / ("offline-training-"+datetime.now().strftime("%Y%m%d-%H%M%S"))).resolve()
    output.mkdir(parents=True, exist_ok=True)
    with (output/".offline.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        write_json(output/"plan.json", plan)
        runner = make_runner(ExperimentRunner, args, config, output)
        runner_hash = digest_file(Path(__file__).with_name("run_experiments.py"))
        script_hash = digest_file(__file__)
        with (output/"invocations.jsonl").open("a",encoding="utf-8") as f:
            f.write(json.dumps({**plan,"runner_sha256":runner_hash,"script_sha256":script_hash},ensure_ascii=False)+"\n")
        results = output/"offline_results.csv"
        detailed_results = output/"offline_results.jsonl"
        prior = []
        if detailed_results.exists():
            with detailed_results.open(encoding="utf-8") as stream:
                prior = [json.loads(line) for line in stream if line.strip()]
        done = {(r["method"],r["dataset"],int(r["repetition"]),r["signature"]) for r in prior if r["status"]=="OK"}
        inputs, signatures, provenance = {}, {}, {}
        failed = False
        for c in cases:
            method = runner.methods[c["method"]]
            row = {**c,"started_at":now(),"sample_policy":sample_policy(
                method["adapter"], args.uniform_training_bytes
            )}
            try:
                dataset = c["dataset"]
                if dataset not in inputs:
                    runner.cache_root = output/"input_cache"
                    source = runner.dataset_file(dataset, None)
                    if args.max_input_bytes:
                        source = runner.sampled_input_file(source, dataset)
                    input_hash = digest_file(source)
                    input_records = record_count(source)
                    inputs[dataset] = (source, input_hash, input_records)
                source, input_hash, records = inputs[dataset]
                if c["method"] not in provenance:
                    provenance[c["method"]] = training_provenance(runner, method)
                cowic_profile = (
                    cowic_profile_provenance(runner.suite, dataset)
                    if method["adapter"] == "cowic" and args.uniform_training_bytes
                    else None
                )
                signature = hashlib.sha256(json.dumps({"input_sha256":input_hash,
                    "uniform_training_bytes":args.uniform_training_bytes,"method":method,
                    "dataset":runner.datasets[dataset],"runner_sha256":runner_hash,"script_sha256":script_hash,
                    "training_provenance":provenance[c["method"]], "defaults":runner.defaults,
                    "cowic_dataset_profile":cowic_profile,
                    "code_root":str(runner.code_root)},sort_keys=True).encode()).hexdigest()
                signatures[(c["method"],dataset)] = signature
                key = (c["method"],dataset,c["repetition"],signature)
                if key in done:
                    print(f"RESUME_SKIP {c['method']} {dataset} repetition={c['repetition']}",flush=True)
                    continue
                attempt = output/"work"/(slug(c["method"])+"__"+slug(dataset)+f"__r{c['repetition']:02d}__"+uuid.uuid4().hex[:12])
                attempt.mkdir(parents=True)
                row.update(signature=signature,input_path=str(source),input_size_bytes=source.stat().st_size,
                    input_records=records,input_sha256=input_hash,attempt_dir=str(attempt))
                case = {**c,"experiment":"main","case_id":attempt.name}
                write_json(attempt/"case.json",{**row,"method_config":method,"dataset_config":runner.datasets[dataset],
                    "training_provenance":provenance[c["method"]]})
                values = fresh_training(
                    runner, case, method, source, attempt, q, total_size,
                    args.uniform_training_bytes
                )
                row.update(values,status="OK")
                done.add(key)
            except Exception as exc:
                failed = True
                row.update(status="FAILED",error_type=type(exc).__name__,error_message=str(exc))
                with (output/"errors.log").open("a",encoding="utf-8") as f:
                    f.write(f"\n{c}\n"+traceback.format_exc())
            row["finished_at"] = now()
            append_jsonl(detailed_results, row)
            append_row(results, row)
            print(
                f"{row['status']} {c['method']} {c['dataset']} r={c['repetition']} "
                f"training={row.get('training_time_s', '')}s",
                flush=True,
            )
            write_json(output/"offline_summary.json",summarize(detailed_results,cases,signatures))
        summary = summarize(detailed_results,cases,signatures)
        write_json(output/"offline_summary.json",summary)
        return 1 if failed or not all(r["complete"] for r in summary) else 0


if __name__ == "__main__":
    raise SystemExit(main())
