use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, TransactionBehavior, params};

use crate::query::{FileIdentity, Row};

const APPLICATION_ID: i32 = i32::from_be_bytes(*b"BWCP");
const FORMAT: i32 = 1;

pub struct Checkpoint(Connection);

impl Checkpoint {
    pub fn open(
        path: &Path,
        input: &Path,
        identity: &FileIdentity,
        group_by: &str,
        sum: &str,
        sizes: &[u64],
    ) -> Result<Self> {
        let manifest = serde_json::to_vec(&(
            input.as_os_str().as_encoded_bytes(),
            identity,
            group_by,
            sum,
            sizes,
        ))?;
        let mut db = Connection::open(path)
            .with_context(|| format!("opening checkpoint {}", path.display()))?;
        db.busy_timeout(Duration::ZERO)?;
        db.execute_batch("PRAGMA locking_mode = EXCLUSIVE; PRAGMA synchronous = FULL;")?;
        // Exclusive locking mode retains the file lock between partition transactions.
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Exclusive)
            .context("locking checkpoint (one coordinator per checkpoint)")?;
        let app: i32 = tx.query_row("PRAGMA application_id", [], |r| r.get(0))?;
        let version: i32 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if app == 0 && version == 0 {
            let objects: i64 =
                tx.query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))?;
            ensure!(objects == 0, "existing file is not a Breakwater checkpoint");
            tx.execute_batch(
                "CREATE TABLE config (id INTEGER PRIMARY KEY CHECK (id = 1), manifest BLOB NOT NULL);
                 CREATE TABLE partitions (id INTEGER PRIMARY KEY, groups BLOB NOT NULL);",
            )?;
            tx.pragma_update(None, "application_id", APPLICATION_ID)?;
            tx.pragma_update(None, "user_version", FORMAT)?;
            tx.execute("INSERT INTO config VALUES (1, ?1)", [&manifest])?;
        } else {
            ensure!(
                app == APPLICATION_ID && version == FORMAT,
                "unrecognized checkpoint format"
            );
            let saved: Vec<u8> =
                tx.query_row("SELECT manifest FROM config WHERE id = 1", [], |r| r.get(0))?;
            ensure!(
                saved == manifest,
                "checkpoint belongs to a different input or query"
            );
        }
        tx.commit()?;
        Ok(Self(db))
    }

    pub fn restore(&self, mut apply: impl FnMut(usize, Vec<Row>) -> Result<()>) -> Result<()> {
        let mut stmt = self
            .0
            .prepare("SELECT id, groups FROM partitions ORDER BY id")?;
        let mut records = stmt.query([])?;
        while let Some(record) = records.next()? {
            let partition = record.get(0)?;
            let data: Vec<u8> = record.get(1)?;
            apply(partition, serde_json::from_slice(&data)?)?;
        }
        Ok(())
    }

    pub fn save(&self, partition: usize, rows: &[Row]) -> Result<()> {
        // This single statement is one synchronous SQLite transaction.
        self.0
            .execute(
                "INSERT INTO partitions (id, groups) VALUES (?1, ?2)",
                params![partition, serde_json::to_vec(rows)?],
            )
            .with_context(|| format!("saving partition {partition}"))?;
        Ok(())
    }
}
