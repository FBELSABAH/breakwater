use std::io::{BufRead, Write};

use anyhow::{Context, Result, ensure};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::query::{FileIdentity, Row};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Lease {
    pub partition: usize,
    pub attempt: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Request {
    Open {
        group_by: String,
        sum: String,
        identity: FileIdentity,
    },
    Scan {
        lease: Lease,
        pause_after: Option<usize>,
        duplicate: bool,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reply {
    Paused { lease: Lease, rows_scanned: usize },
    Result { lease: Lease, groups: Vec<Row> },
    Ready { lease: Lease },
    Failed { message: String },
}

pub fn send(writer: &mut impl Write, value: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

pub fn receive<T: DeserializeOwned>(reader: &mut impl BufRead) -> Result<Option<T>> {
    let mut line = Vec::new();
    if reader.read_until(b'\n', &mut line)? == 0 {
        return Ok(None);
    }
    ensure!(
        line.last() == Some(&b'\n'),
        "worker pipe closed in the middle of a message"
    );
    Ok(Some(
        serde_json::from_slice(&line).context("invalid worker message")?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn a_torn_reply_never_reaches_the_ledger() {
        let mut complete = Vec::new();
        send(
            &mut complete,
            &Reply::Ready {
                lease: Lease {
                    partition: 1,
                    attempt: 2,
                },
            },
        )
        .unwrap();
        for n in 1..complete.len() {
            assert!(receive::<Reply>(&mut Cursor::new(&complete[..n])).is_err());
        }
        assert!(matches!(
            receive::<Reply>(&mut Cursor::new(complete)),
            Ok(Some(Reply::Ready { .. }))
        ));
    }
}
