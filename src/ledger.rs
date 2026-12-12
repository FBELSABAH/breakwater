use std::collections::VecDeque;

use anyhow::{Context, Result, ensure};

use crate::checkpoint::Checkpoint;
use crate::protocol::Lease;
use crate::query::{Aggregate, Groups, Row, into_rows};

#[derive(Clone, Copy, Eq, PartialEq)]
enum State {
    Pending,
    Running(usize),
    Committed,
}

struct Partition {
    state: State,
    attempt: u32,
    rows: u64,
}

pub struct Ledger {
    partitions: Vec<Partition>,
    queue: VecDeque<usize>,
    totals: Groups,
    checkpoint: Option<Checkpoint>,
    pub committed: usize,
}

impl Ledger {
    pub fn new(sizes: &[u64]) -> Self {
        Self {
            partitions: sizes
                .iter()
                .map(|&rows| Partition {
                    state: State::Pending,
                    attempt: 0,
                    rows,
                })
                .collect(),
            queue: (0..sizes.len()).collect(),
            totals: Groups::new(),
            checkpoint: None,
            committed: 0,
        }
    }

    pub fn restore(&mut self, checkpoint: Checkpoint) -> Result<()> {
        checkpoint.restore(|partition, rows| {
            self.validate(partition, &rows)?;
            self.apply(partition, rows);
            Ok(())
        })?;
        self.queue
            .retain(|&p| self.partitions[p].state == State::Pending);
        self.checkpoint = Some(checkpoint);
        Ok(())
    }

    pub fn is_pending(&self, partition: usize) -> bool {
        self.partitions[partition].state == State::Pending
    }

    pub fn has_work(&self) -> bool {
        !self.queue.is_empty()
    }

    pub fn assign(&mut self, worker: usize) -> Option<Lease> {
        let partition = self.queue.pop_front()?;
        let p = &mut self.partitions[partition];
        debug_assert!(p.state == State::Pending);
        p.attempt += 1;
        p.state = State::Running(worker);
        Some(Lease {
            partition,
            attempt: p.attempt,
        })
    }

    pub fn owns(&self, worker: usize, lease: Lease) -> bool {
        self.partitions
            .get(lease.partition)
            .is_some_and(|p| p.attempt == lease.attempt && p.state == State::Running(worker))
    }

    pub fn retry(&mut self, worker: usize, lease: Lease, max_attempts: u32) -> Result<bool> {
        if !self.owns(worker, lease) {
            return Ok(false);
        }
        ensure!(
            lease.attempt < max_attempts,
            "partition {} exhausted its {} allowed attempts",
            lease.partition,
            max_attempts
        );
        self.partitions[lease.partition].state = State::Pending;
        self.queue.push_front(lease.partition);
        Ok(true)
    }

    pub fn commit(&mut self, worker: usize, lease: Lease, rows: Vec<Row>) -> Result<Option<u64>> {
        if !self.owns(worker, lease) {
            return Ok(None);
        }
        let expected = self.validate(lease.partition, &rows)?;
        if let Some(checkpoint) = &self.checkpoint {
            checkpoint.save(lease.partition, &rows)?;
        }
        self.apply(lease.partition, rows);
        Ok(Some(expected))
    }

    fn validate(&self, partition: usize, rows: &[Row]) -> Result<u64> {
        let part = self
            .partitions
            .get(partition)
            .context("partition outside Parquet input")?;
        let expected = part.rows;
        let counted = rows.iter().try_fold(0u64, |n, r| n.checked_add(r.count));
        ensure!(
            counted == Some(expected),
            "partition {partition} expected {expected} rows, received {counted:?}"
        );
        Ok(expected)
    }

    fn apply(&mut self, partition: usize, rows: Vec<Row>) {
        for row in rows {
            self.totals.entry(row.key).or_default().merge(Aggregate {
                count: row.count,
                sum: row.sum,
            });
        }
        self.partitions[partition].state = State::Committed;
        self.committed += 1;
    }

    pub fn finish(self) -> Result<Vec<Row>> {
        ensure!(
            self.committed == self.partitions.len(),
            "query has uncommitted partitions"
        );
        let mut rows = into_rows(self.totals);
        rows.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn contribution() -> Vec<Row> {
        vec![Row {
            key: None,
            count: 1,
            sum: Some(17),
        }]
    }

    #[test]
    fn lost_stale_duplicate_and_post_commit_exit_only_count_once() -> Result<()> {
        let mut ledger = Ledger::new(&[1]);
        let first = ledger.assign(0).unwrap();
        assert!(ledger.retry(0, first, 2)?);
        let second = ledger.assign(1).unwrap();
        assert_eq!(ledger.commit(0, first, contribution())?, None);
        assert_eq!(ledger.commit(0, second, contribution())?, None);
        assert_eq!(ledger.commit(1, second, contribution())?, Some(1));
        assert_eq!(ledger.commit(1, second, contribution())?, None);
        assert!(!ledger.retry(1, second, 2)?);
        assert_eq!(ledger.finish()?, contribution());
        Ok(())
    }

    #[test]
    fn incomplete_results_and_exhausted_attempts_fail_closed() {
        let mut ledger = Ledger::new(&[2]);
        let lease = ledger.assign(0).unwrap();
        assert!(ledger.commit(0, lease, contribution()).is_err());
        assert!(ledger.retry(0, lease, 1).is_err());
        assert!(ledger.finish().is_err());
    }

    #[test]
    fn all_two_partition_delivery_orders_preserve_the_total() -> Result<()> {
        fn exercise(order: &mut [u8], index: usize) -> Result<()> {
            if index < order.len() {
                for i in index..order.len() {
                    order.swap(index, i);
                    exercise(order, index + 1)?;
                    order.swap(index, i);
                }
                return Ok(());
            }
            let mut ledger = Ledger::new(&[1, 1]);
            let first = ledger.assign(0).unwrap();
            let other = ledger.assign(1).unwrap();
            let replacement = Lease {
                partition: first.partition,
                attempt: 2,
            };
            for &event in order.iter() {
                match event {
                    0 | 1 => {
                        ledger.commit(0, first, contribution())?;
                    }
                    2 => {
                        if ledger.retry(0, first, 2)? {
                            assert_eq!(ledger.assign(2), Some(replacement));
                        }
                    }
                    3 | 4 => {
                        ledger.commit(2, replacement, contribution())?;
                    }
                    _ => {
                        ledger.commit(1, other, contribution())?;
                    }
                }
            }
            // If both replacement messages arrived too early, finish its current lease.
            ledger.commit(2, replacement, contribution())?;
            assert_eq!(
                ledger.finish()?,
                vec![Row {
                    key: None,
                    count: 2,
                    sum: Some(34)
                }]
            );
            Ok(())
        }
        exercise(&mut [0, 1, 2, 3, 4, 5, 6], 0)
    }
}
