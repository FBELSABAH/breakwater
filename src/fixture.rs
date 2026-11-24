use std::fs;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use arrow_array::{Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use tempfile::NamedTempFile;

// SplitMix64's mixing function. Each event depends only on its index and seed.
pub fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

pub fn generate(path: &Path, rows: u64, row_group_size: usize, seed: u64) -> Result<()> {
    ensure!(rows <= i64::MAX as u64, "event IDs must fit in INT64");
    ensure!(!path.exists(), "output already exists: {}", path.display());
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let mut temp = NamedTempFile::new_in(parent)?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Int64, false),
        Field::new("region_id", DataType::Int32, true),
        Field::new("carrier_id", DataType::Int32, false),
        Field::new("amount_cents", DataType::Int64, true),
    ]));
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_size(row_group_size)
        .build();
    let mut writer = ArrowWriter::try_new(temp.as_file_mut(), schema.clone(), Some(properties))?;
    for start in (0..rows).step_by(32768) {
        let end = (start + 32768).min(rows);
        let len = (end - start) as usize;
        let mut regions = Int32Array::builder(len);
        let mut carriers = Int32Array::builder(len);
        let mut amounts = Int64Array::builder(len);
        for id in start..end {
            let v = mix(id.wrapping_add(seed).wrapping_add(0x9e3779b97f4a7c15));
            regions.append_option(((v & 1023) != 0).then_some(((v >> 10) & 63) as i32));
            carriers.append_value(((v >> 16) & 15) as i32);
            amounts.append_option(
                (((v >> 20) & 127) != 0).then_some(((v >> 27) % 55001) as i64 - 5000),
            );
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(start as i64..end as i64)),
                Arc::new(regions.finish()),
                Arc::new(carriers.finish()),
                Arc::new(amounts.finish()),
            ],
        )?;
        writer.write(&batch)?;
    }
    writer.close()?;
    temp.as_file().sync_all()?;
    temp.persist_noclobber(path)
        .with_context(|| format!("publishing {}", path.display()))?;
    Ok(())
}
