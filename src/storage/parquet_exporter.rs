//! Parquet compaction: range-scan expired Fjall keys into ZSTD Parquet files.
//!
//! # Export schema (Arrow / Parquet consumption contract)
//!
//! | Column | Arrow type | Source |
//! |--------|-----------|--------|
//! | `ts` | `Timestamp(Microsecond)` | composite key (authoritative) |
//! | `name` | `Utf8` | composite key |
//! | `value` | `Float64` | value JSON `value` |
//! | `metric_type` | `Utf8` | value JSON `metric_type` |
//! | `labels` | `Utf8` (JSON object) | value JSON `labels` |
//!
//! Files are date-stamped (`metrics_cold_<UTC %Y%m%dT%H%M%S%6f>.parquet`, i.e.
//! microsecond precision), ZSTD-compressed, written to a temp file, synced and
//! atomically renamed. Only then are the exported keys removed from Fjall
//! (at-least-once cold delivery: a crash between Parquet rename and key
//! removal re-exports those rows on the next pass; a failed export removes
//! nothing).
//!
//! Memory is chunk-bounded: at most `ROWS_PER_BATCH` rows are buffered at
//! once. Keys are not retained; the removal step re-scans the same Fjall
//! snapshot, so it covers exactly the exported rows.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use arrow::array::{ArrayBuilder as _, Float64Builder, StringBuilder, TimestampMicrosecondBuilder};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use fjall::PersistMode;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

use crate::{
    config::FjallConfig,
    error::{Error, Result},
    storage::fjall_engine::{FjallHandles, cutoff_prefix, decode_key},
};

/// Filename prefix for cold exports (`<prefix><UTC stamp>.parquet`).
pub const PARQUET_FILE_PREFIX: &str = "metrics_cold_";

/// Rows buffered per Arrow `RecordBatch` (bounds compaction memory).
const ROWS_PER_BATCH: usize = 5_000;

/// Serializes passes: overlapping ones would export the same rows twice.
static PASS_LOCK: Mutex<()> = Mutex::new(());

/// Arrow schema of every cold export (see module docs).
#[must_use]
pub fn arrow_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("name", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("metric_type", DataType::Utf8, false),
        Field::new("labels", DataType::Utf8, false),
    ]))
}

/// Newest `metrics_cold_*.parquet` in `cold_dir`, if any.
#[must_use]
pub fn latest_cold_file(cold_dir: &Path) -> Option<PathBuf> {
    std::fs::read_dir(cold_dir)
        .ok()?
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with(PARQUET_FILE_PREFIX))
                && p.extension().is_some_and(|x| x == "parquet")
        })
        .max()
}

/// Run a single hot→cold pass synchronously. Returns rows exported.
///
/// On error nothing is removed from Fjall, so the next pass retries. Passes
/// are serialized within the process.
pub fn run_compaction_once_blocking(cfg: &FjallConfig, handles: &FjallHandles) -> Result<u64> {
    run_pass(cfg, handles, |tmp, dest| std::fs::rename(tmp, dest))
}

/// One pass with an injectable publish step (`tmp`, `dest`).
fn run_pass(
    cfg: &FjallConfig,
    handles: &FjallHandles,
    publish: impl FnOnce(&Path, &Path) -> std::io::Result<()>,
) -> Result<u64> {
    let _pass = PASS_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let retention = chrono::Duration::from_std(cfg.retention)
        .map_err(|e| Error::Storage(format!("invalid retention: {e}")))?;
    let cutoff_micros =
        u64::try_from((chrono::Utc::now() - retention).timestamp_micros()).unwrap_or(0);
    let bound = cutoff_prefix(cutoff_micros);

    let cold_dir = cfg.cold_dir();
    std::fs::create_dir_all(&cold_dir)?;

    // Both scans use one snapshot, so rows inserted meanwhile are never
    // removed without having been exported.
    let snapshot = handles.partition.snapshot();
    let (dest, tmp) = export_paths(&cold_dir);
    let exported = export_rows(&snapshot, &bound, &tmp).and_then(|rows| {
        if rows > 0 {
            publish(&tmp, &dest).map_err(|e| Error::Storage(format!("parquet rename: {e}")))?;
            sync_dir(&cold_dir)?;
        }
        Ok(rows)
    });
    if exported.is_err() {
        // Best effort: the file may not exist (never created, or published).
        let _ = std::fs::remove_file(&tmp);
    }
    let rows = exported?;

    let mut removed = false;
    for item in snapshot.range(..bound.as_str()) {
        let (key, _) = item.map_err(|e| Error::Storage(format!("fjall scan: {e}")))?;
        if let Err(e) = handles.partition.remove(key) {
            tracing::warn!(error = %e, "compaction: key removal failed");
        }
        removed = true;
    }
    if removed {
        if let Err(e) = handles.keyspace.persist(PersistMode::SyncAll) {
            tracing::warn!(error = %e, "compaction: persist failed");
        }
    }
    Ok(rows)
}

/// Write every decodable row below `bound` to `tmp` and sync it to disk.
/// Returns rows written; the file is only created when there is at least one.
fn export_rows(snapshot: &fjall::Snapshot, bound: &str, tmp: &Path) -> Result<u64> {
    let mut writer: Option<ArrowWriter<File>> = None;
    let mut pending = PendingBatch::new();
    let mut rows: u64 = 0;

    for item in snapshot.range(..bound) {
        let (key, value) = item.map_err(|e| Error::Storage(format!("fjall scan: {e}")))?;
        let Some((row_ts, row_name)) = decode_key(&key) else {
            tracing::debug!("compaction: dropping undecodable key");
            continue;
        };
        let (row_value, row_kind, row_labels) = decode_value(&value);
        pending.push(row_ts, row_name, row_value, row_kind, row_labels);
        if pending.len() >= ROWS_PER_BATCH {
            rows += pending.flush(&mut writer, tmp)?;
        }
    }
    rows += pending.flush(&mut writer, tmp)?;

    if let Some(writer) = writer {
        // `into_inner` writes the Parquet footer.
        let file = writer
            .into_inner()
            .map_err(|e| Error::Storage(format!("parquet close: {e}")))?;
        file.sync_all()?;
    }
    Ok(rows)
}

/// Chunk-bounded column builders.
struct PendingBatch {
    ts: TimestampMicrosecondBuilder,
    names: StringBuilder,
    values: Float64Builder,
    kinds: StringBuilder,
    labels: StringBuilder,
}

impl PendingBatch {
    fn new() -> Self {
        Self {
            ts: TimestampMicrosecondBuilder::new(),
            names: StringBuilder::new(),
            values: Float64Builder::new(),
            kinds: StringBuilder::new(),
            labels: StringBuilder::new(),
        }
    }

    fn len(&self) -> usize {
        self.ts.len()
    }

    fn push(&mut self, row_ts: u64, name: String, value: f64, kind: String, labels: String) {
        self.ts
            .append_value(i64::try_from(row_ts).unwrap_or(i64::MAX));
        self.names.append_value(name);
        self.values.append_value(value);
        self.kinds.append_value(kind);
        self.labels.append_value(labels);
    }

    /// Write buffered rows as one `RecordBatch`, opening the writer on first
    /// use. Returns rows written (0 when empty).
    fn flush(&mut self, writer: &mut Option<ArrowWriter<File>>, tmp: &Path) -> Result<u64> {
        if self.len() == 0 {
            return Ok(0);
        }
        let batch = RecordBatch::try_new(
            arrow_schema(),
            vec![
                Arc::new(self.ts.finish()),
                Arc::new(self.names.finish()),
                Arc::new(self.values.finish()),
                Arc::new(self.kinds.finish()),
                Arc::new(self.labels.finish()),
            ],
        )
        .map_err(|e| Error::Storage(format!("arrow batch: {e}")))?;
        let writer = match writer {
            Some(w) => w,
            None => writer.insert(open_export_writer(tmp)?),
        };
        writer
            .write(&batch)
            .map_err(|e| Error::Storage(format!("parquet write: {e}")))?;
        Ok(u64::try_from(batch.num_rows()).unwrap_or(u64::MAX))
    }
}

/// Unused `(final, temp)` paths for one export. Names sort chronologically.
fn export_paths(cold_dir: &Path) -> (PathBuf, PathBuf) {
    let mut now = chrono::Utc::now();
    loop {
        let name = format!(
            "{PARQUET_FILE_PREFIX}{}.parquet",
            now.format("%Y%m%dT%H%M%S%6f")
        );
        let dest = cold_dir.join(&name);
        if !dest.exists() {
            return (dest, cold_dir.join(format!(".{name}.tmp")));
        }
        now += chrono::Duration::microseconds(1);
    }
}

/// Create the temp-file ZSTD `ArrowWriter` for one export pass.
fn open_export_writer(tmp: &Path) -> Result<ArrowWriter<File>> {
    let file = File::create(tmp).map_err(|e| Error::Storage(format!("create tmp parquet: {e}")))?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    ArrowWriter::try_new(file, arrow_schema(), Some(props))
        .map_err(|e| Error::Storage(format!("parquet writer: {e}")))
}

/// Make a rename in `dir` durable. Directories can only be synced on Unix.
#[cfg_attr(not(unix), allow(clippy::unnecessary_wraps))]
fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Decode `(value, metric_type, labels_json)` from a value payload.
///
/// JSON has no NaN/infinity (they are stored as `null`), so a missing value
/// decodes to NaN rather than a plausible-looking zero.
fn decode_value(raw: &[u8]) -> (f64, String, String) {
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(raw) else {
        return (f64::NAN, "unknown".to_string(), "{}".to_string());
    };
    let value = v
        .get("value")
        .and_then(serde_json::Value::as_f64)
        .unwrap_or(f64::NAN);
    let kind = v
        .get("metric_type")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    let labels = v.get("labels").map_or_else(
        || "{}".to_string(),
        |l| {
            if l.is_object() {
                l.to_string()
            } else {
                "{}".to_string()
            }
        },
    );
    (value, kind, labels)
}

/// Tokio background loop. Sleeps `compaction_interval`, then runs one pass in
/// `spawn_blocking` (Fjall scans + Parquet writes are blocking).
pub(crate) async fn compaction_loop(cfg: FjallConfig, handles: FjallHandles) {
    if !cfg.enable_compaction {
        tracing::info!("compaction disabled");
        return;
    }
    tracing::info!(interval = ?cfg.compaction_interval, "compaction task started");
    loop {
        tokio::time::sleep(cfg.compaction_interval).await;
        let cfg_clone = cfg.clone();
        let handles_clone = handles.clone();
        let res = tokio::task::spawn_blocking(move || {
            run_compaction_once_blocking(&cfg_clone, &handles_clone)
        })
        .await;
        match res {
            Ok(Ok(moved)) => {
                if moved > 0 {
                    tracing::info!(moved, "compaction pass completed");
                }
            }
            Ok(Err(e)) => tracing::error!(error = %e, "compaction pass failed"),
            Err(e) => tracing::error!(error = %e, "compaction task join failed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::fjall_engine::{encode_key, open_handles};

    /// A failed export must leave every row in Fjall and no partial file.
    #[test]
    fn failed_export_keeps_rows() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = FjallConfig::new(dir.path().join("fjall"));
        let handles = open_handles(&cfg).unwrap();
        // More than one batch, so rows are written before the failure.
        let total = ROWS_PER_BATCH + 1_000;
        for ts in 0..total {
            let key = encode_key(ts as u64, 0, "stale");
            handles.partition.insert(key, r#"{"value":1.0}"#).unwrap();
        }

        run_pass(&cfg, &handles, |_, _| {
            Err(std::io::Error::other("disk gone"))
        })
        .unwrap_err();
        assert_eq!(handles.partition.len().unwrap(), total);
        let files = || {
            std::fs::read_dir(cfg.cold_dir())
                .unwrap()
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().contains("metrics_cold_"))
                .count()
        };
        assert_eq!(files(), 0);

        // The next pass exports everything.
        let moved = run_compaction_once_blocking(&cfg, &handles).unwrap();
        assert_eq!(moved, total as u64);
        assert_eq!(handles.partition.len().unwrap(), 0);
        assert_eq!(files(), 1);
    }

    /// Rows written while an export runs must not be removed by it.
    #[test]
    fn rows_inserted_during_export_survive() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = FjallConfig::new(dir.path().join("fjall"));
        let handles = open_handles(&cfg).unwrap();
        handles
            .partition
            .insert(encode_key(1, 0, "a"), "{}")
            .unwrap();

        let late = encode_key(0, 0, "late");
        let moved = run_pass(&cfg, &handles, |tmp, dest| {
            handles.partition.insert(&late, "{}").unwrap();
            std::fs::rename(tmp, dest)
        })
        .unwrap();
        assert_eq!(moved, 1);
        assert_eq!(handles.partition.len().unwrap(), 1);
        assert!(handles.partition.contains_key(&late).unwrap());
    }
}
