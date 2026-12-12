"""Kill a live coordinator, resume its checkpoint, and verify every result in DuckDB."""

import argparse
import hashlib
import json
import shutil
import signal
import sqlite3
import subprocess
import tempfile
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from reference import reference
from replay import read_events

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target/release/breakwater"


def interrupt(command, out, threshold):
    trace = out / "interrupted.jsonl"
    with (out / "interrupted.stdout").open("xb") as result, (out / "interrupted.stderr").open("xb") as errors:
        with subprocess.Popen([*command, "--trace", trace], stdout=result, stderr=errors) as process:
            deadline = time.monotonic() + 120
            try:
                while not trace.exists():
                    if process.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError("coordinator did not create a trace")
                    time.sleep(0.002)
                committed = 0
                with trace.open("rb") as stream:
                    pending = b""
                    while committed < threshold:
                        chunk = stream.read(65536)
                        if chunk:
                            *lines, pending = (pending + chunk).split(b"\n")
                            committed += sum(json.loads(line)["event"] == "committed" for line in lines)
                        elif process.poll() is not None or time.monotonic() > deadline:
                            raise RuntimeError("kill threshold was not reached during execution")
                        else:
                            time.sleep(0.002)
                process.kill()
                status = process.wait(timeout=10)
            finally:
                if process.poll() is None:
                    process.kill()
            if status != -signal.SIGKILL:
                raise RuntimeError(f"expected a coordinator SIGKILL, got exit status {status}")
    if (out / "interrupted.stdout").stat().st_size:
        raise RuntimeError("interrupted coordinator emitted a partial answer")
    return status


def verify_restart(path, out, threshold, workers=3, binary=BIN):
    journal = out / "checkpoint.sqlite"
    command = [binary, "query", path, "--workers", str(workers), "--checkpoint", journal]
    status = interrupt(command, out, threshold)
    # A kill can leave a hot rollback journal. Audit a copy so Breakwater has to
    # recover the original file itself, even when the kill landed inside SQLite.
    with tempfile.TemporaryDirectory(dir=out) as temp:
        audit = Path(temp) / journal.name
        shutil.copyfile(journal, audit)
        rollback = journal.with_name(journal.name + "-journal")
        if rollback.exists():
            shutil.copyfile(rollback, audit.with_name(rollback.name))
        with closing(sqlite3.connect(audit)) as db:
            saved = {row[0] for row in db.execute("SELECT id FROM partitions")}
    resumed_trace = out / "resumed.jsonl"
    resumed = json.loads(subprocess.check_output([*command, "--trace", resumed_trace]))
    cached = json.loads(subprocess.check_output(command))
    oracle = reference(path, "region_id", "amount_cents", workers)
    groups = resumed["groups"]
    stats = resumed["stats"]
    total = stats["partitions"]
    new_ids = [e["partition"] for e in read_events(resumed_trace) if e["event"] == "committed"]
    if not threshold <= len(saved) < total:
        raise ValueError("the interruption must leave both saved and unfinished row groups")
    if (set(new_ids) & saved or set(new_ids) | saved != set(range(total))
            or len(new_ids) != total - len(saved) or stats["attempts"] != len(new_ids)
            or stats["restored_partitions"] != len(saved) or stats["committed_partitions"] != total):
        raise ValueError("saved and newly committed partitions do not cover the input exactly once")
    if (cached["stats"]["attempts"] or cached["stats"]["workers_started"]
            or cached["stats"]["restored_partitions"] != total or cached["groups"] != groups
            or groups != oracle["groups"] or sum(row["count"] for row in groups) != stats["input_rows"]):
        raise ValueError("restored output failed the independent result check")
    with path.open("rb") as stream:
        input_hash = hashlib.file_digest(stream, "sha256").hexdigest()
    receipt = {
        "verified_utc": datetime.now(timezone.utc).isoformat(),
        "breakwater": subprocess.check_output([binary, "--version"], text=True).strip(),
        "duckdb": oracle["version"], "workers": workers, "input_sha256": input_hash,
        "rows": stats["input_rows"], "groups": len(groups), "partitions": total,
        "kill_threshold_commits": threshold, "coordinator_exit_status": status,
        "restored_partitions": len(saved), "newly_scanned_partitions": len(new_ids),
        "completed_checkpoint_scan_attempts": cached["stats"]["attempts"],
        "partition_sets_disjoint_and_complete": True, "all_groups_equal_to_duckdb": True,
        "result_sha256": hashlib.sha256(json.dumps(groups, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
    }
    (out / "summary.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, help="Existing shipment Parquet file.")
    parser.add_argument("--out", type=Path, help="A new directory for the checkpoint and traces.")
    parser.add_argument("--after", type=int, default=12, help="Minimum durable commits before the kill.")
    args = parser.parse_args()
    if args.after < 1:
        parser.error("--after must be positive")
    if args.out:
        out = args.out.resolve()
        out.mkdir(parents=True, exist_ok=False)
    else:
        (ROOT / "runs").mkdir(exist_ok=True)
        out = Path(tempfile.mkdtemp(prefix="restart-", dir=ROOT / "runs"))
    path = args.input.resolve() if args.input else out / "shipments.parquet"
    if not args.input:
        subprocess.run([BIN, "generate", path, "--rows", "1000000", "--row-group-size", "4096"], check=True)
    receipt = verify_restart(path, out, args.after)
    print(f"Coordinator killed. Restored {receipt['restored_partitions']} partitions and scanned "
          f"{receipt['newly_scanned_partitions']}. All {receipt['groups']} groups match DuckDB.\n"
          f"Evidence: {out / 'summary.json'}")


if __name__ == "__main__":
    main()
