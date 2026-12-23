//! `hudi_meta`: query the metadata of Apache Hudi tables from DuckDB.

use duckdb::{
    core::{DataChunkHandle, Inserter, LogicalTypeHandle, LogicalTypeId},
    duckdb_entrypoint_c_api,
    vtab::{BindInfo, InitInfo, TableFunctionInfo, VTab},
    Connection, Result,
};
use hudi_rs::{
    metadata::commit::HoodieCommitMetadata,
    table::{builder::TableBuilder as HudiTableBuilder, Table as HudiTable},
};
use std::{
    error::Error,
    marker::PhantomData,
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        OnceLock,
    },
};
use tokio::runtime::Runtime;
use url::Url;

/// Shared tokio runtime. Creating a runtime per `bind`/`init` call is expensive and
/// spawns a fresh worker pool every time.
static RUNTIME: OnceLock<Runtime> = OnceLock::new();

fn runtime() -> Result<&'static Runtime, Box<dyn Error>> {
    if let Some(rt) = RUNTIME.get() {
        return Ok(rt);
    }
    let rt = Runtime::new()?;
    Ok(RUNTIME.get_or_init(|| rt))
}

fn normalize_table_uri(uri: &str) -> Result<String, Box<dyn Error>> {
    // A single-character "scheme" is a Windows drive letter (`C:\data\t`), not a URL.
    if let Ok(url) = Url::parse(uri) {
        if url.scheme().len() > 1 {
            return Ok(uri.to_owned());
        }
    }

    let path = Path::new(uri);
    let absolute_path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };

    Url::from_file_path(absolute_path)
        .map(|url| url.to_string())
        .map_err(|_| format!("hudi_meta: invalid table path: {uri}").into())
}

/// Runs `f`, converting a panic into an ordinary error.
///
/// duckdb-rs calls `bind`/`init`/`func` from `extern "C"` callbacks without catching panics, so
/// a panic in this crate or in hudi-rs/arrow would abort the entire DuckDB process. With this
/// guard it surfaces as a SQL error instead (the panic message is still printed to stderr by
/// Rust's default panic hook).
fn guard<T>(
    what: &str,
    f: impl FnOnce() -> Result<T, Box<dyn Error>>,
) -> Result<T, Box<dyn Error>> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(result) => result,
        Err(payload) => {
            let msg = payload
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| payload.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown panic".to_string());
            Err(format!("hudi_meta: internal error during {what}: {msg}").into())
        }
    }
}

/// One output cell. Every column is either VARCHAR or BIGINT.
enum Cell {
    Text(Option<String>),
    Int(Option<i64>),
}

use Cell::{Int, Text};

#[derive(Clone, Copy)]
enum ColType {
    Text,
    Int,
}

/// A metadata table function: a fixed set of columns and a way to produce all of its rows.
///
/// To add a function, implement this trait and register it in the entrypoint.
trait MetaTable: Send + Sync + 'static {
    const COLUMNS: &'static [(&'static str, ColType)];

    fn rows(table: &HudiTable) -> Result<Vec<Vec<Cell>>, Box<dyn Error>>;
}

struct Properties;

impl MetaTable for Properties {
    const COLUMNS: &'static [(&'static str, ColType)] =
        &[("key", ColType::Text), ("value", ColType::Text)];

    fn rows(table: &HudiTable) -> Result<Vec<Vec<Cell>>, Box<dyn Error>> {
        let mut options: Vec<(String, String)> = table.hudi_options().into_iter().collect();
        options.sort();
        Ok(options
            .into_iter()
            .map(|(k, v)| vec![Text(Some(k)), Text(Some(v))])
            .collect())
    }
}

/// One row per write stat (roughly: per file written) of each completed commit.
struct CommitStats;

impl MetaTable for CommitStats {
    const COLUMNS: &'static [(&'static str, ColType)] = &[
        ("instant_time", ColType::Text),
        ("completion_time", ColType::Text),
        ("action", ColType::Text),
        ("operation_type", ColType::Text),
        ("partition_path", ColType::Text),
        ("file_id", ColType::Text),
        ("file_path", ColType::Text),
        ("prev_commit", ColType::Text),
        ("num_writes", ColType::Int),
        ("num_inserts", ColType::Int),
        ("num_update_writes", ColType::Int),
        ("num_deletes", ColType::Int),
        ("total_write_bytes", ColType::Int),
        ("file_size_bytes", ColType::Int),
        ("total_log_records", ColType::Int),
        ("total_write_errors", ColType::Int),
    ];

    fn rows(table: &HudiTable) -> Result<Vec<Vec<Cell>>, Box<dyn Error>> {
        let timeline = table.get_timeline();
        runtime()?.block_on(async {
            let mut instants = timeline.get_completed_commits(false).await?;
            instants.extend(timeline.get_completed_deltacommits(false).await?);
            instants.extend(timeline.get_completed_replacecommits(false).await?);
            instants.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));

            let mut rows = Vec::new();
            for instant in instants {
                let context = |e: String| {
                    format!(
                        "hudi_meta: cannot read metadata of instant {}: {e}",
                        instant.timestamp
                    )
                };
                let json = timeline
                    .get_instant_metadata_in_json(&instant)
                    .await
                    .map_err(|e| context(e.to_string()))?;
                let metadata = HoodieCommitMetadata::from_json_bytes(json.as_bytes())
                    .map_err(|e| context(e.to_string()))?;

                let mut partitions: Vec<_> = metadata
                    .partition_to_write_stats
                    .unwrap_or_default()
                    .into_iter()
                    .collect();
                partitions.sort_by(|a, b| a.0.cmp(&b.0));

                for (partition, stats) in partitions {
                    for s in stats {
                        rows.push(vec![
                            Text(Some(instant.timestamp.clone())),
                            Text(instant.completion_timestamp.clone()),
                            Text(Some(instant.action.as_ref().to_string())),
                            Text(metadata.operation_type.clone()),
                            Text(Some(partition.clone())),
                            Text(s.file_id),
                            Text(s.path),
                            Text(s.prev_commit),
                            Int(s.num_writes),
                            Int(s.num_inserts),
                            Int(s.num_update_writes),
                            Int(s.num_deletes),
                            Int(s.total_write_bytes),
                            Int(s.file_size_in_bytes),
                            Int(s.total_log_records),
                            Int(s.total_write_errors),
                        ]);
                    }
                }
            }
            Ok(rows)
        })
    }
}

struct BindData {
    rows: Vec<Vec<Cell>>,
}

struct InitData {
    next_row: AtomicUsize,
}

struct MetaVTab<T>(PhantomData<T>);

impl<T: MetaTable> VTab for MetaVTab<T> {
    type InitData = InitData;
    type BindData = BindData;

    fn bind(bind: &BindInfo) -> Result<Self::BindData, Box<dyn Error>> {
        guard("bind", || {
            // Check for NULL before stringifying: asking DuckDB for the string form of a
            // NULL value is not safe from this FFI layer.
            let path_param = bind.get_parameter(0);
            if path_param.is_null() {
                return Err("hudi_meta: the table path must not be NULL".into());
            }
            let table_uri = normalize_table_uri(&path_param.to_string())?;
            let table = runtime()?.block_on(HudiTableBuilder::from_base_uri(&table_uri).build())?;

            for (name, col_type) in T::COLUMNS {
                let type_id = match col_type {
                    ColType::Text => LogicalTypeId::Varchar,
                    ColType::Int => LogicalTypeId::Bigint,
                };
                bind.add_result_column(name, LogicalTypeHandle::from(type_id));
            }
            Ok(BindData {
                rows: T::rows(&table)?,
            })
        })
    }

    fn init(_: &InitInfo) -> Result<Self::InitData, Box<dyn Error>> {
        Ok(InitData {
            next_row: AtomicUsize::new(0),
        })
    }

    fn func(
        func: &TableFunctionInfo<Self>,
        output: &mut DataChunkHandle,
    ) -> Result<(), Box<dyn Error>> {
        guard("scan", || {
            let rows = &func.get_bind_data().rows;
            // SAFETY: `duckdb_vector_size` has no preconditions once the extension is loaded.
            let vector_size = (unsafe { duckdb::ffi::duckdb_vector_size() }) as usize;
            let start = func
                .get_init_data()
                .next_row
                .fetch_add(vector_size, Ordering::Relaxed)
                .min(rows.len());
            let chunk = &rows[start..rows.len().min(start + vector_size)];

            for (col, (_, col_type)) in T::COLUMNS.iter().enumerate() {
                let mut vector = output.flat_vector(col);
                for (i, row) in chunk.iter().enumerate() {
                    match &row[col] {
                        Text(Some(v)) => vector.insert(i, v.as_str()),
                        Int(Some(v)) => {
                            debug_assert!(matches!(col_type, ColType::Int));
                            // SAFETY: the column was declared BIGINT and `i` is within
                            // the vector capacity.
                            unsafe { vector.as_mut_slice_with_len::<i64>(chunk.len())[i] = *v };
                        }
                        Text(None) | Int(None) => vector.set_null(i),
                    }
                }
            }
            output.set_len(chunk.len());
            Ok(())
        })
    }

    fn parameters() -> Option<Vec<LogicalTypeHandle>> {
        Some(vec![LogicalTypeHandle::from(LogicalTypeId::Varchar)])
    }
}

// `ext_name` must match the extension name in the Makefile, CI and description.yml.
#[duckdb_entrypoint_c_api(ext_name = "hudi_meta")]
pub unsafe fn extension_entrypoint(con: Connection) -> Result<(), Box<dyn Error>> {
    con.register_table_function::<MetaVTab<Properties>>("hudi_meta_properties")?;
    con.register_table_function::<MetaVTab<CommitStats>>("hudi_meta_commit_stats")?;
    Ok(())
}
