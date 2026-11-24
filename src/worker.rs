use std::io::{self, BufWriter};
use std::path::Path;

use anyhow::{Result, bail, ensure};

use crate::protocol::{Reply, Request, receive, send};
use crate::query::Source;

pub fn run(path: &Path) -> Result<()> {
    let mut input = io::stdin().lock();
    let mut output = BufWriter::new(io::stdout().lock());
    let result: Result<()> = (|| {
        let Some(Request::Open {
            group_by,
            sum,
            identity,
        }) = receive(&mut input)?
        else {
            bail!("worker requires a query");
        };
        let source = Source::open(path, &group_by, &sum)?;
        ensure!(
            source.identity == identity,
            "worker opened a different version of the input"
        );
        while let Some(request) = receive(&mut input)? {
            let Request::Scan {
                lease,
                pause_after,
                duplicate,
            } = request
            else {
                bail!("worker already has a query");
            };
            let groups = source.scan(lease.partition, pause_after, |rows_scanned| {
                send(
                    &mut output,
                    &Reply::Paused {
                        lease,
                        rows_scanned,
                    },
                )?;
                // The barrier keeps the chosen attempt inside the scan until the parent kills it.
                // Reading the same pipe also releases an orphan if the coordinator exits.
                let _: Option<Request> = receive(&mut input)?;
                bail!("coordinator disconnected or issued work at the fault barrier")
            })?;
            let reply = Reply::Result { lease, groups };
            send(&mut output, &reply)?;
            if duplicate {
                send(&mut output, &reply)?;
            }
            send(&mut output, &Reply::Ready { lease })?;
        }
        Ok(())
    })();
    if let Err(e) = &result {
        let _ = send(
            &mut output,
            &Reply::Failed {
                message: format!("{e:#}"),
            },
        );
    }
    result
}
