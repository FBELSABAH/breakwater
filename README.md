# Breakwater

Breakwater is a Rust query engine for one machine. It splits a Parquet file across worker processes to compute grouped counts and sums. If a worker dies mid-scan, another picks up its row group. If the coordinator dies, a replacement can open the same checkpoint and finish the query.

[Replay a worker failure across one billion rows](https://fbelsabah.github.io/breakwater/) · [Explore the 100-million-row replay](https://fbelsabah.github.io/breakwater/benchmarks/100m/replay.html) · [Inspect the coordinator restart](benchmarks/restart/summary.json)

[![The recorded billion-row query, with the failed worker and its replacement on the execution timeline](assets/billion-row-replay.png)](https://fbelsabah.github.io/breakwater/)

## Measured on the M4 MacBook Air

The featured replay and table show the original v0.1 worker-failure benchmarks from November 24, 2026. Three concurrent workers read a warm file cache on a 24 GB machine. Every run returned the same 65 keys, counts and sums as DuckDB. Times are medians across trials. These runs used the in-memory ledger.

| Synthetic events | Trials | Healthy query | Query with one worker killed | DuckDB SQL | Kill to retry commit |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000,000 | 5 | 0.693 s | 0.698 s | 0.270 s | 9.15 ms |
| 1,000,000,000 | 3 | 7.535 s | 7.494 s | 2.893 s | 13.75 ms |

On the billion-row fixture the killed process had scanned 196,608 rows of partition 2,257. A new attempt read all 262,144 rows and committed them once. All 3,815 partitions contributed. The maximum sampled aggregate RSS in those three faulted runs was 103.2 MiB. The paired whole-query timing difference varied across runs. The median paired difference was +0.46 ms. [Billion-row measurements](benchmarks/1b/summary.json) · [100-million-row measurements](benchmarks/100m/summary.json)

On December 12, 2026, v0.2 repeated all eight trials on the same inputs while the Mac was also running other workloads. The billion-row worker-failure median was 17.396 s, with 27.176 ms from kill to retry commit. Every grouped result matched DuckDB and the original result hash. [Replay the v0.2 billion-row run](https://fbelsabah.github.io/breakwater/benchmarks/v0.2/replay.html) · [v0.2 billion-row measurements](benchmarks/v0.2/1b.json) · [v0.2 100-million-row measurements](benchmarks/v0.2/100m.json)

## Run the demo

The [GitHub release](https://github.com/FBELSABAH/breakwater/releases/latest) includes the CLI for Apple Silicon and x86-64 Linux. Extract the archive and run `./breakwater --help`. To build from source and run the verified demo, start in the repository root.

```sh
make demo
```

This builds the release binary, creates a local Python environment for verification, and generates one million synthetic shipment events. Watch the worker PIDs and row groups in the terminal. Open the printed `replay.html` to jump to the failure, scrub the timeline and inspect every grouped result. The HTML works directly from disk.

The tested toolchain is Rust 1.96 and Python 3.12 on Apple Silicon. The verifier uses Python 3.11 or newer. To choose an interpreter when creating the environment, use `make demo PYTHON=python3.11`. The initial build downloads the locked Rust crates and the two Python packages. The Rust CLI runs independently of Python and DuckDB.

## Resume after a coordinator crash

In the v0.2 release test, the coordinator received an external `SIGKILL` during a 100-million-row query. The replacement recovered 96 of 382 row groups from SQLite and scanned the other 286. Every group matched DuckDB. Opening the finished checkpoint a third time started zero workers. [Restart receipt](benchmarks/restart/summary.json) · [v0.2 worker-failure measurements](benchmarks/v0.2/100m.json)

```sh
make restart-demo
```

This command generates a one-million-row fixture, kills the coordinator, starts its replacement and compares the result with DuckDB. The output directory contains the checkpoint, both traces and a JSON receipt. To resume your own query, run the following command again with the same input, columns and checkpoint path.

```sh
cargo build --release --locked
target/release/breakwater generate runs/restart-input.parquet --rows 1000000
target/release/breakwater query runs/restart-input.parquet --checkpoint runs/query.sqlite
```

The checkpoint stores one complete contribution per row group. A single writer holds the database lock, and SQLite commits the contribution before the coordinator acknowledges it. On restart the coordinator verifies the input path, file identity, column names and partition sizes, then schedules the missing row groups. A completed checkpoint can reproduce the result with zero scans. The default query uses an in-memory ledger.

## Run a query

```sh
cargo build --release --locked
target/release/breakwater generate runs/shipments.parquet --rows 1000000 --seed 42
target/release/breakwater query runs/shipments.parquet \
  --group-by region_id --sum amount_cents --workers 3 \
  --fail-seed 42 --timeline --trace runs/query-trace.jsonl > runs/query.json
```

The generator streams event IDs, nullable region IDs, carrier IDs and nullable amounts in cents. Its seed determines each row independently of batch size. Both the generator and trace writer require a fresh output path.

The query accepts a signed integer or UTF-8 grouping column and a signed integer sum column. `COUNT(*)` counts every row. Null keys form one group. `SUM` skips null values and returns null for an all-null group. Accumulation uses signed 128-bit integers. Standard output contains sorted groups and execution statistics. The timeline goes to standard error.

- Omit `--fail-seed` for a healthy run. An unexpected OS kill of a listed worker takes the same recovery path.
- Supply `--fail-seed` to select a reproducible row group and decoded batch. Breakwater kills the actual child process after it acknowledges that boundary. With the same input and seed, worker assignment and wall-clock timing can vary.
- Add `--duplicate-results` to make workers send every successful result twice. The report counts retired deliveries in `ignored_results`.
- Set `--max-attempts` to control the per-partition retry budget for the current invocation. Exhaustion or a permanent read error fails the query before it publishes an answer.

## How a row group commits

1. The coordinator reads the Parquet footer, validates the selected columns and records the expected row count of every partition. Each worker opens the same file version, caches its footer and decodes only the required columns in batches of 8,192 rows.
2. Assignment gives a worker one lease identified by row group and attempt number. A worker keeps its partial sums private until its complete, newline-terminated result arrives.
3. One coordinator thread owns the commit ledger. It checks the worker and attempt against the active lease, verifies the row count, merges the contribution and marks the partition committed before processing another message.
4. A lost worker's active lease returns to the queue. If its result already committed, the ledger leaves it committed. Late or duplicate deliveries cannot add the same contribution again. The coordinator publishes the answer only after every partition commits.

The scheduler and commit rules live in [coordinator.rs](src/coordinator.rs) and [ledger.rs](src/ledger.rs). Apache Arrow provides the Parquet reader and writer. The independent verifier runs the equivalent SQL in DuckDB and compares every ordered key, count and sum. [Apache Parquet for Rust](https://docs.rs/parquet/57.3.3/parquet/) · [DuckDB Python](https://duckdb.org/docs/stable/clients/python/overview)

## Reproduce the measurements

```sh
make benchmark ROWS=100000000 TRIALS=5
make benchmark ROWS=1000000000 TRIALS=3
```

Each invocation makes a fresh directory under `runs/` with its synthetic Parquet file, results, JSON Lines traces, summary and standalone replay. The two fixtures occupy about 877 MiB and 8.56 GiB. To benchmark an existing file, run `.venv/bin/python tools/demo.py --input FILE --trials 5` and supply the group and sum columns as needed.

With multiple trials the harness warms both engines and rotates the run order. Breakwater times metadata, worker startup, execution and shutdown. DuckDB times SQL execution and fetching on an open connection. The JSON receipt also includes process wall time, the interval from worker kill to retry commit, and sampled peak RSS. RSS sums the coordinator and its workers at roughly 10 ms intervals. Shared pages can count more than once, and short spikes can fall between samples.

## Correctness checks

```sh
make test
cargo clippy --release --locked --all-targets -- -D warnings
```

The ledger tests exercise 5,040 orderings of seven labeled events across two partitions, including retries, stale messages and duplicate deliveries. A protocol test cuts a reply at every byte boundary. The process tests compare against DuckDB across six failure seeds and different pool sizes. They also cover signed sums beyond 64 bits, nullable string keys, all-null groups, empty inputs, torn-down workers, retry exhaustion and a damaged data page after an earlier partition committed.

## Release scope

Version 0.2 supports one immutable local Parquet file and one grouped count-and-sum query. The coordinator holds the final groups in memory. Checkpoint storage grows with the grouped contributions across partitions. Both fault demos run on macOS and Linux.

Faris Elsabah developed this project with Codex assistance on implementation and automated testing.
