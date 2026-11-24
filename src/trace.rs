use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::time::Instant;

use anyhow::{Context, Result};
use serde::Serialize;

use crate::protocol::{Lease, send};

#[derive(Clone, Copy, Serialize)]
pub struct WorkerId {
    pub worker: usize,
    pub pid: u32,
}

#[derive(Serialize)]
struct Entry<'a> {
    elapsed_us: u128,
    event: &'a str,
    #[serde(flatten)]
    worker: Option<WorkerId>,
    #[serde(flatten)]
    lease: Option<Lease>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows: Option<u64>,
    detail: &'a str,
}

pub struct Trace {
    start: Instant,
    file: Option<BufWriter<File>>,
    timeline: bool,
}

impl Trace {
    pub fn new(path: Option<&Path>, timeline: bool) -> Result<Self> {
        let file = path
            .map(|p| {
                File::create_new(p).with_context(|| format!("creating fresh trace {}", p.display()))
            })
            .transpose()?
            .map(BufWriter::new);
        Ok(Self {
            start: Instant::now(),
            file,
            timeline,
        })
    }

    pub fn elapsed_ms(&self) -> f64 {
        self.start.elapsed().as_secs_f64() * 1000.0
    }

    pub fn event(
        &mut self,
        event: &str,
        worker: Option<WorkerId>,
        lease: Option<Lease>,
        rows: Option<u64>,
        detail: &str,
    ) -> Result<()> {
        let elapsed_us = self.start.elapsed().as_micros();
        if let Some(file) = &mut self.file {
            send(
                file,
                &Entry {
                    elapsed_us,
                    event,
                    worker,
                    lease,
                    rows,
                    detail,
                },
            )?;
        }
        if self.timeline {
            let slot = worker.map_or_else(
                || "coordinator".to_owned(),
                |w| format!("w{} pid {}", w.worker, w.pid),
            );
            let job = lease.map_or_else(String::new, |l| {
                format!(" group {} try {}", l.partition, l.attempt)
            });
            let count = rows.map_or_else(String::new, |n| format!(" {n} rows"));
            writeln!(
                io::stderr().lock(),
                "{:>9.3} ms  {slot:<18} {event:<17}{job}{count} {detail}",
                elapsed_us as f64 / 1000.0
            )?;
        }
        Ok(())
    }
}
