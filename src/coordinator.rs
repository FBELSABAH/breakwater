use std::collections::BTreeMap;
use std::sync::mpsc;

use anyhow::{Context, Result, bail, ensure};
use serde::Serialize;

use crate::Query;
use crate::checkpoint::Checkpoint;
use crate::fixture::mix;
use crate::ledger::Ledger;
use crate::pool::{Notice, Worker};
use crate::protocol::{Reply, Request};
use crate::query::{BATCH_SIZE, Row, Source};
use crate::trace::Trace;

#[derive(Clone, Copy, Serialize)]
pub struct FaultPlan {
    seed: u64,
    partition: usize,
    after_batch: usize,
}

impl FaultPlan {
    fn choose(seed: u64, sizes: &[u64]) -> Option<Self> {
        let eligible: Vec<_> = (0..sizes.len()).filter(|&p| sizes[p] > 0).collect();
        if eligible.is_empty() {
            return None;
        }
        let partition = eligible[(mix(seed) % eligible.len() as u64) as usize];
        let batches = sizes[partition].div_ceil(BATCH_SIZE as u64);
        let after_batch = 1 + mix(seed ^ 0xa0761d6478bd642f) % batches.saturating_sub(1).max(1);
        Some(Self {
            seed,
            partition,
            after_batch: after_batch as usize,
        })
    }
}

#[derive(Default, Serialize)]
pub struct Stats {
    input_rows: u64,
    partitions: usize,
    committed_partitions: usize,
    restored_partitions: usize,
    workers_started: usize,
    attempts: u64,
    retries: u64,
    worker_losses: u64,
    faults_injected: u64,
    ignored_results: u64,
    elapsed_ms: f64,
}

#[derive(Serialize)]
pub struct Report<'a> {
    group_by: &'a str,
    sum_column: &'a str,
    pub groups: Vec<Row>,
    fault_plan: Option<FaultPlan>,
    stats: Stats,
}

pub fn query<'a>(args: &'a Query, trace: &mut Trace) -> Result<Report<'a>> {
    let path = args.input.canonicalize().context("locating Parquet file")?;
    let source = Source::open(&path, &args.group_by, &args.sum)?;
    let sizes = source.partitions()?;
    let n = sizes.len();
    let mut ledger = Ledger::new(&sizes);
    if let Some(checkpoint) = &args.checkpoint {
        ledger.restore(Checkpoint::open(
            checkpoint,
            &path,
            &source.identity,
            &args.group_by,
            &args.sum,
            &sizes,
        )?)?;
    }
    let pool_size = args.workers.get().min(n - ledger.committed);
    let input_rows = sizes
        .iter()
        .try_fold(0u64, |a, &b| a.checked_add(b))
        .context("row count overflow")?;
    let mut stats = Stats {
        input_rows,
        partitions: n,
        restored_partitions: ledger.committed,
        ..Stats::default()
    };
    let plan = args
        .fail_seed
        .and_then(|seed| FaultPlan::choose(seed, &sizes))
        .filter(|plan| ledger.is_pending(plan.partition));
    trace.event(
        "query_started",
        None,
        None,
        Some(input_rows),
        &format!("{n} partitions, {pool_size} workers"),
    )?;
    if args.checkpoint.is_some() {
        trace.event(
            "checkpoint_restored",
            None,
            None,
            None,
            &format!("{} of {n} partitions", ledger.committed),
        )?;
    }
    if let Some(p) = plan {
        trace.event(
            "fault_planned",
            None,
            None,
            None,
            &format!(
                "seed {} targets group {} after batch {}",
                p.seed, p.partition, p.after_batch
            ),
        )?;
    }
    let open = Request::Open {
        group_by: args.group_by.clone(),
        sum: args.sum.clone(),
        identity: source.identity.clone(),
    };
    let (tx, rx) = mpsc::channel();
    let mut pool = BTreeMap::<usize, Worker>::new();

    while ledger.committed < n || pool.values().any(|w| w.active.is_some()) {
        while pool.len() < pool_size && ledger.has_work() {
            let id = stats.workers_started;
            let worker = Worker::spawn(id, &path, &open, tx.clone())?;
            trace.event("worker_started", Some(worker.id), None, None, "")?;
            pool.insert(id, worker);
            stats.workers_started += 1;
        }
        for (&id, worker) in &mut pool {
            if worker.active.is_some() {
                continue;
            }
            let Some(lease) = ledger.assign(id) else {
                break;
            };
            worker.active = Some(lease);
            stats.attempts += 1;
            let pause_after = plan
                .filter(|p| p.partition == lease.partition && lease.attempt == 1)
                .map(|p| p.after_batch);
            trace.event("assigned", Some(worker.id), Some(lease), None, "")?;
            let request = Request::Scan {
                lease,
                pause_after,
                duplicate: args.duplicate_results,
            };
            if let Err(e) = worker.send(&request) {
                // The reader reports EOF even if a worker died just before this write.
                trace.event(
                    "dispatch_failed",
                    Some(worker.id),
                    Some(lease),
                    None,
                    &e.to_string(),
                )?;
                let _ = worker.kill();
            }
        }

        let (id, notice) = rx.recv().context("worker pool stopped")?;
        let worker = pool
            .get_mut(&id)
            .context("message from an unknown worker")?;
        let worker_id = Some(worker.id);
        match notice {
            Notice::Message(Reply::Paused {
                lease,
                rows_scanned,
            }) => {
                ensure!(
                    ledger.owns(id, lease)
                        && lease.attempt == 1
                        && plan.is_some_and(|p| p.partition == lease.partition),
                    "unexpected fault barrier"
                );
                worker.kill()?;
                stats.faults_injected += 1;
                trace.event(
                    "worker_killed",
                    worker_id,
                    Some(lease),
                    Some(rows_scanned as u64),
                    "seeded fault",
                )?;
            }
            Notice::Message(Reply::Result { lease, groups }) => {
                match ledger.commit(id, lease, groups)? {
                    Some(rows) => {
                        trace.event("committed", worker_id, Some(lease), Some(rows), "")?
                    }
                    None => {
                        stats.ignored_results += 1;
                        trace.event(
                            "result_ignored",
                            worker_id,
                            Some(lease),
                            None,
                            "lease already retired",
                        )?;
                    }
                }
            }
            Notice::Message(Reply::Ready { lease }) => {
                ensure!(
                    worker.active == Some(lease) && !ledger.owns(id, lease),
                    "worker finished before commit"
                );
                worker.active = None;
            }
            Notice::Message(Reply::Failed { message }) => bail!("worker {id}: {message}"),
            Notice::Disconnected(reason) => {
                let active = worker.active;
                let mut lost = pool.remove(&id).expect("worker present");
                // A torn message can also close the reader before the child exits.
                let _ = lost.kill();
                let status = lost.shutdown()?;
                stats.worker_losses += 1;
                trace.event(
                    "worker_lost",
                    worker_id,
                    active,
                    None,
                    &format!("{status}, {reason}"),
                )?;
                if let Some(lease) = active
                    && ledger.retry(id, lease, args.max_attempts.get())?
                {
                    stats.retries += 1;
                    trace.event("requeued", worker_id, Some(lease), None, "")?;
                }
            }
        }
    }
    for (_, worker) in pool {
        worker.shutdown()?;
    }
    stats.committed_partitions = ledger.committed;
    let groups = ledger.finish()?;
    trace.event(
        "query_finished",
        None,
        None,
        Some(input_rows),
        &format!("{} groups", groups.len()),
    )?;
    stats.elapsed_ms = trace.elapsed_ms();
    Ok(Report {
        group_by: &args.group_by,
        sum_column: &args.sum,
        groups,
        fault_plan: plan,
        stats,
    })
}
