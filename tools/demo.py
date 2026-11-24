"""Run, measure and verify the healthy and faulted queries on one immutable file."""

import argparse
import hashlib
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import psutil

from replay import read_events, render

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_SECONDS = 0.01


def options():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, help="Use an existing Parquet file.")
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--row-group-size", type=int, default=262144)
    parser.add_argument("--seed", type=int, default=42, help="Synthetic dataset seed.")
    parser.add_argument("--fail-seed", type=int, default=42, help="Worker failure seed.")
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--trials", type=int, default=1)
    parser.add_argument("--group-by", default="region_id")
    parser.add_argument("--sum", default="amount_cents")
    parser.add_argument("--out", type=Path, help="Create a new evidence directory.")
    parser.add_argument("--timeline", action="store_true", help="Stream the first faulted run to stderr.")
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/breakwater")
    args = parser.parse_args()
    if min(args.workers, args.trials, args.row_group_size) < 1 or args.rows < 0:
        parser.error("workers, trials and row-group size must be positive, and rows nonnegative")
    return args


class MemorySampler:
    """Track the parent and only its announced worker PIDs, using their live trace."""

    def __init__(self, pid, trace):
        self.processes = {pid: psutil.Process(pid)}
        self.trace = trace
        self.offset = 0
        self.pending = b""
        self.peak = 0

    def sample(self):
        if self.trace and self.trace.exists():
            with self.trace.open("rb") as stream:
                stream.seek(self.offset)
                chunk = stream.read()
                self.offset = stream.tell()
            *lines, self.pending = (self.pending + chunk).split(b"\n")
            for line in lines:
                event = json.loads(line)
                if event["event"] == "worker_started":
                    try:
                        self.processes[event["pid"]] = psutil.Process(event["pid"])
                    except psutil.NoSuchProcess:
                        pass
                elif event["event"] == "worker_lost":
                    self.processes.pop(event["pid"], None)
        rss = 0
        for process in self.processes.values():
            try:
                rss += process.memory_info().rss
            except psutil.NoSuchProcess:
                pass
        self.peak = max(self.peak, rss)


def measured(command, result_file, trace=None):
    with result_file.open("x") as stream:
        start = time.perf_counter()
        with subprocess.Popen(command, stdout=stream) as process:
            try:
                sampler = MemorySampler(process.pid, trace)
                while process.poll() is None:
                    sampler.sample()
                    try:
                        process.wait(timeout=SAMPLE_SECONDS)
                    except subprocess.TimeoutExpired:
                        pass
            except BaseException:
                process.kill()
                raise
            if process.returncode:
                raise subprocess.CalledProcessError(process.returncode, command)
        wall_ms = 1000 * (time.perf_counter() - start)
    report = json.loads(result_file.read_bytes())
    return report, {"wall_ms": round(wall_ms, 3), "sampled_peak_rss_bytes": sampler.peak or None}


def check_report(report, mode):
    stats = report["stats"]
    partitions = stats["partitions"]
    if stats["committed_partitions"] != partitions:
        raise ValueError(f"{mode}: incomplete commit ledger")
    expected_faults = int(mode == "recovered" and report["fault_plan"] is not None)
    if any(stats[k] != expected_faults for k in ("worker_losses", "faults_injected", "retries")):
        raise ValueError(f"{mode}: unexpected recovery statistics {stats}")
    if stats["attempts"] != partitions + expected_faults:
        raise ValueError(f"{mode}: unexpected number of attempts")
    if sum(row["count"] for row in report["groups"]) != stats["input_rows"]:
        raise ValueError(f"{mode}: row total differs from Parquet metadata")


def distribution(measurements):
    times = [m["engine_ms"] for m in measurements]
    memory = [m["sampled_peak_rss_bytes"] for m in measurements if m["sampled_peak_rss_bytes"]]
    return {
        "median_engine_ms": round(statistics.median(times), 3),
        "min_engine_ms": min(times),
        "max_engine_ms": max(times),
        "median_wall_ms": round(statistics.median(m["wall_ms"] for m in measurements), 3),
        "max_sampled_rss_bytes": max(memory, default=None),
        "trials": measurements,
    }


def run():
    args = options()
    if not args.binary.is_file():
        raise SystemExit("Build the release binary with cargo build --release --locked")
    if args.out:
        out = args.out.resolve()
        out.mkdir(parents=True, exist_ok=False)
    else:
        (ROOT / "runs").mkdir(exist_ok=True)
        out = Path(tempfile.mkdtemp(prefix="demo-", dir=ROOT / "runs"))
    path = args.input.resolve() if args.input else out / "shipments.parquet"
    generated = None
    if args.input is None:
        generated = {"seed": args.seed, "row_group_size": args.row_group_size, "rows": args.rows}
        subprocess.run([args.binary, "generate", path, "--rows", str(args.rows),
                        "--row-group-size", str(args.row_group_size), "--seed", str(args.seed)], check=True)
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    engine = [args.binary, "query", path, "--group-by", args.group_by, "--sum", args.sum,
              "--workers", str(args.workers)]
    oracle = [sys.executable, ROOT / "tools/reference.py", path, args.group_by, args.sum, str(args.workers)]
    if args.trials > 1:
        for command in (engine, oracle):
            subprocess.run(command, stdout=subprocess.DEVNULL, check=True)

    modes = ["healthy", "recovered", "duckdb"]
    samples = {mode: [] for mode in modes}
    canonical = None
    reference_version = None
    fault_plan = None
    partitions = None
    for trial in range(args.trials):
        shift = trial % len(modes)
        for mode in modes[shift:] + modes[:shift]:
            prefix = out / f"trial-{trial + 1}-{mode}"
            trace = None
            command = oracle
            if mode != "duckdb":
                trace = prefix.with_suffix(".jsonl")
                command = [*engine, "--trace", trace]
                if mode == "recovered":
                    command.extend(["--fail-seed", str(args.fail_seed)])
                    if args.timeline and trial == 0:
                        command.append("--timeline")
            report, metrics = measured(command, prefix.with_suffix(".json"), trace)
            if mode == "duckdb":
                reference_version = report["version"]
                elapsed_ms = report["elapsed_ms"]
            else:
                check_report(report, mode)
                elapsed_ms = report["stats"]["elapsed_ms"]
                partitions = report["stats"]["partitions"]
                metrics["attempts"] = report["stats"]["attempts"]
                metrics["retries"] = report["stats"]["retries"]
                if mode == "recovered":
                    if trial and fault_plan != report["fault_plan"]:
                        raise ValueError("failure plan changed on replay")
                    fault_plan = report["fault_plan"]
                    if fault_plan is not None:
                        events = read_events(trace)
                        killed, = (e for e in events if e["event"] == "worker_killed")
                        committed, = (e for e in events if e["event"] == "committed"
                                      and e["partition"] == killed["partition"])
                        metrics["discarded_rows"] = killed["rows"]
                        metrics["kill_to_recommit_ms"] = (committed["elapsed_us"] - killed["elapsed_us"]) / 1000
            if canonical is None:
                canonical = report["groups"]
            elif canonical != report["groups"]:
                raise ValueError(f"{mode} trial {trial + 1} has a different grouped result. See {prefix}.json")
            metrics["trial"] = trial + 1
            metrics["engine_ms"] = round(elapsed_ms, 3)
            samples[mode].append(metrics)
            print(f"Trial {trial + 1}  {mode:9}  {elapsed_ms:9.2f} ms", flush=True)

    rows = sum(group["count"] for group in canonical)
    result_hash = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    paired_delta = statistics.median(b["engine_ms"] - a["engine_ms"]
                                     for a, b in zip(samples["healthy"], samples["recovered"], strict=True))
    with args.binary.open("rb") as stream:
        binary_digest = hashlib.file_digest(stream, "sha256").hexdigest()
    evidence = {
        "verified_utc": datetime.now(timezone.utc).isoformat(),
        "host": {"os": platform.system(), "architecture": platform.machine(), "os_release": platform.release(),
                 "logical_cpus": os.cpu_count(), "physical_memory_bytes": psutil.virtual_memory().total},
        "breakwater": subprocess.check_output([args.binary, "--version"], text=True).strip(),
        "binary_sha256": binary_digest,
        "python": platform.python_version(),
        "psutil": psutil.__version__,
        "duckdb": reference_version,
        "input": {"file": path.name, "bytes": path.stat().st_size, "sha256": digest,
                  "generated": generated, "rows": rows, "partitions": partitions},
        "query": {"group_by": args.group_by, "sum": args.sum, "workers": args.workers},
        "correctness": {"all_groups_equal_to_duckdb": True, "groups": len(canonical), "result_sha256": result_hash},
        "fault_plan": fault_plan,
        "metrics": {mode: distribution(series) for mode, series in samples.items()},
        "median_paired_recovery_delta_ms": round(paired_delta, 3),
        "method": {"warm_up_each_engine": args.trials > 1, "rotating_order": modes, "rss_sample_interval_ms": 10,
                   "rss": "Sum of resident bytes across the coordinator and its known workers, or the DuckDB Python process. Sampling can miss spikes and shared pages can be counted multiple times.",
                   "engine_ms": "Breakwater includes worker lifecycle. DuckDB times SQL execution and fetching on an open connection. Wall times include process startup.",
                   "cache": "Input hashed before timing. OS page cache is warm."},
    }
    (out / "summary.json").write_text(json.dumps(evidence, indent=2) + "\n")
    replay = render(out)
    print(f"Verified {rows:,} rows in {len(canonical)} groups against DuckDB.\nEvidence: {out / 'summary.json'}\nReplay: {replay}")


if __name__ == "__main__":
    run()
