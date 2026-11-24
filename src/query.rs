use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result, bail, ensure};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int8Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::DataType;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use serde::{Deserialize, Serialize};

pub const BATCH_SIZE: usize = 8192;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Key {
    Number(i64),
    Text(String),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Aggregate {
    pub count: u64,
    pub sum: Option<i128>,
}

impl Aggregate {
    pub fn merge(&mut self, other: Self) {
        self.count += other.count;
        if let Some(value) = other.sum {
            *self.sum.get_or_insert(0) += value;
        }
    }
}

pub type Groups = HashMap<Option<Key>, Aggregate>;

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Row {
    pub key: Option<Key>,
    pub count: u64,
    pub sum: Option<i128>,
}

pub fn into_rows(groups: Groups) -> Vec<Row> {
    groups
        .into_iter()
        .map(|(key, value)| Row {
            key,
            count: value.count,
            sum: value.sum,
        })
        .collect()
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileIdentity {
    bytes: u64,
    modified_ns: i128,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
}

impl FileIdentity {
    fn read(file: &File) -> Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        let m = file.metadata()?;
        let modified_ns = match m.modified()?.duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_nanos() as i128,
            Err(e) => -(e.duration().as_nanos() as i128),
        };
        Ok(Self {
            bytes: m.len(),
            modified_ns,
            #[cfg(unix)]
            device: m.dev(),
            #[cfg(unix)]
            inode: m.ino(),
        })
    }
}

pub struct Source {
    file: File,
    metadata: ArrowReaderMetadata,
    projection: ProjectionMask,
    key_index: usize,
    value_index: usize,
    pub identity: FileIdentity,
}

impl Source {
    pub fn open(path: &Path, group_by: &str, sum: &str) -> Result<Self> {
        let file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
        let identity = FileIdentity::read(&file)?;
        let metadata = ArrowReaderMetadata::load(&file, Default::default())
            .context("reading Parquet metadata")?;
        let schema = metadata.schema();
        let key = schema.index_of(group_by).context("group-by column")?;
        let val = schema.index_of(sum).context("sum column")?;
        let key_type = schema.field(key).data_type();
        ensure!(
            is_integer(key_type) || matches!(key_type, DataType::Utf8 | DataType::LargeUtf8),
            "unsupported group-by type {key_type}, expected a signed integer or UTF-8"
        );
        let value_type = schema.field(val).data_type();
        ensure!(
            is_integer(value_type),
            "unsupported sum type {value_type}, expected a signed integer"
        );
        let projection = ProjectionMask::roots(
            metadata.metadata().file_metadata().schema_descr(),
            [key, val],
        );
        // A projection preserves schema order, even when both operators use the same column.
        Ok(Self {
            file,
            metadata,
            projection,
            key_index: usize::from(val < key),
            value_index: usize::from(key < val),
            identity,
        })
    }

    pub fn partitions(&self) -> Result<Vec<u64>> {
        self.metadata
            .metadata()
            .row_groups()
            .iter()
            .map(|g| u64::try_from(g.num_rows()).context("negative row group size"))
            .collect()
    }

    pub fn scan(
        &self,
        partition: usize,
        pause_after: Option<usize>,
        mut pause: impl FnMut(usize) -> Result<()>,
    ) -> Result<Vec<Row>> {
        ensure!(
            partition < self.metadata.metadata().num_row_groups(),
            "row group {partition} out of range"
        );
        ensure!(
            FileIdentity::read(&self.file)? == self.identity,
            "input changed during query"
        );
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            self.file.try_clone()?,
            self.metadata.clone(),
        )
        .with_row_groups(vec![partition])
        .with_projection(self.projection.clone())
        .with_batch_size(BATCH_SIZE)
        .build()?;
        let mut groups = Groups::new();
        let mut scanned = 0;
        for (i, batch) in reader.enumerate() {
            let batch = batch?;
            self.aggregate(&batch, &mut groups)?;
            scanned += batch.num_rows();
            if pause_after == Some(i + 1) {
                pause(scanned)?;
            }
        }
        ensure!(
            FileIdentity::read(&self.file)? == self.identity,
            "input changed during query"
        );
        Ok(into_rows(groups))
    }

    fn aggregate(&self, batch: &RecordBatch, groups: &mut Groups) -> Result<()> {
        let keys = batch.column(self.key_index);
        let values = batch.column(self.value_index);
        macro_rules! aggregate_keys {
            ($keys:expr) => {{
                match values.data_type() {
                    DataType::Int8 => {
                        accumulate(groups, $keys, values.as_primitive::<Int8Type>().iter())
                    }
                    DataType::Int16 => {
                        accumulate(groups, $keys, values.as_primitive::<Int16Type>().iter())
                    }
                    DataType::Int32 => {
                        accumulate(groups, $keys, values.as_primitive::<Int32Type>().iter())
                    }
                    DataType::Int64 => {
                        accumulate(groups, $keys, values.as_primitive::<Int64Type>().iter())
                    }
                    other => bail!("unsupported sum type {other}"),
                }
            }};
        }
        match keys.data_type() {
            DataType::Int8 => aggregate_keys!(number_keys::<Int8Type>(keys)),
            DataType::Int16 => aggregate_keys!(number_keys::<Int16Type>(keys)),
            DataType::Int32 => aggregate_keys!(number_keys::<Int32Type>(keys)),
            DataType::Int64 => aggregate_keys!(number_keys::<Int64Type>(keys)),
            DataType::Utf8 => aggregate_keys!(
                keys.as_string::<i32>()
                    .iter()
                    .map(|v| v.map(|s| Key::Text(s.to_owned())))
            ),
            DataType::LargeUtf8 => aggregate_keys!(
                keys.as_string::<i64>()
                    .iter()
                    .map(|v| v.map(|s| Key::Text(s.to_owned())))
            ),
            other => bail!("unsupported group-by type {other}"),
        }
        Ok(())
    }
}

fn is_integer(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn number_keys<T: arrow_array::types::ArrowPrimitiveType>(
    array: &ArrayRef,
) -> impl Iterator<Item = Option<Key>> + '_
where
    T::Native: Into<i64>,
{
    array
        .as_primitive::<T>()
        .iter()
        .map(|v| v.map(|n| Key::Number(n.into())))
}

fn accumulate<N: Into<i128>>(
    groups: &mut Groups,
    keys: impl Iterator<Item = Option<Key>>,
    values: impl Iterator<Item = Option<N>>,
) {
    for (key, value) in keys.zip(values) {
        let entry = groups.entry(key).or_default();
        entry.count += 1;
        if let Some(value) = value {
            *entry.sum.get_or_insert(0) += value.into();
        }
    }
}
