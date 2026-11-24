use std::io::{BufReader, BufWriter};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::mpsc::Sender;
use std::thread;

use anyhow::{Context, Result};

use crate::protocol::{Lease, Reply, Request, receive, send};
use crate::trace::WorkerId;

pub enum Notice {
    Message(Reply),
    Disconnected(String),
}

pub struct Worker {
    pub id: WorkerId,
    pub active: Option<Lease>,
    child: Child,
    input: Option<BufWriter<ChildStdin>>,
}

impl Worker {
    pub fn spawn(
        id: usize,
        path: &Path,
        open: &Request,
        tx: Sender<(usize, Notice)>,
    ) -> Result<Self> {
        let mut child = Command::new(std::env::current_exe()?)
            .arg("__worker")
            .arg(path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .context("starting worker process")?;
        let output = child.stdout.take().expect("piped stdout");
        let input = child.stdin.take().expect("piped stdin");
        let mut worker = Self {
            id: WorkerId {
                worker: id,
                pid: child.id(),
            },
            active: None,
            child,
            input: Some(BufWriter::new(input)),
        };
        thread::Builder::new()
            .name(format!("worker-{id}"))
            .spawn(move || {
                let mut reader = BufReader::new(output);
                let reason = loop {
                    match receive(&mut reader) {
                        Ok(Some(reply)) => {
                            if tx.send((id, Notice::Message(reply))).is_err() {
                                return;
                            }
                        }
                        Ok(None) => break "worker closed its pipe".to_owned(),
                        Err(e) => break format!("{e:#}"),
                    }
                };
                let _ = tx.send((id, Notice::Disconnected(reason)));
            })?;
        worker.send(open)?;
        Ok(worker)
    }

    pub fn send(&mut self, request: &Request) -> Result<()> {
        send(
            self.input.as_mut().context("worker has shut down")?,
            request,
        )
    }

    pub fn kill(&mut self) -> Result<()> {
        self.child.kill().context("terminating worker process")
    }

    pub fn shutdown(mut self) -> Result<ExitStatus> {
        drop(self.input.take());
        Ok(self.child.wait()?)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}
