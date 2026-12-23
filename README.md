# hudi_meta

🚧 WORK IN PROGRESS 🚧

Query the metadata of [Apache Hudi](https://hudi.apache.org/) tables from DuckDB, with no JVM or
Spark. Written in Rust on [hudi-rs](https://github.com/apache/hudi-rs) and
[duckdb-rs](https://github.com/duckdb/duckdb-rs).

> **Status: early work in progress.** Not yet published to the community repository.

## Usage

Both functions take the table's base path or URI (the directory that contains `.hoodie/`).

```sql
-- Table configuration, one row per property
SELECT * FROM hudi_meta_properties('/path/to/table');

-- What each commit wrote, one row per write stat
SELECT instant_time, partition_path,
       sum(num_inserts) AS inserts,
       sum(num_update_writes) AS updates,
       sum(total_write_bytes) AS bytes
FROM hudi_meta_commit_stats('/path/to/table')
GROUP BY ALL
ORDER BY ALL;
```

`hudi_meta_commit_stats` columns: `instant_time`, `completion_time`, `action`, `operation_type`,
`partition_path`, `file_id`, `file_path`, `prev_commit`, `num_writes`, `num_inserts`,
`num_update_writes`, `num_deletes`, `total_write_bytes`, `file_size_bytes`, `total_log_records`,
`total_write_errors`. A value Hudi did not record is NULL.

## Limitations

- **Active timeline only.** Archived commits are not included, so totals may not cover the table's
  whole history.
- **Completed `commit`, `deltacommit` and `replacecommit` instants only.** Pending operations,
  rollbacks, cleans and instants with other action names are not listed.
- **Writes only.** Files removed by a `replacecommit` are not reported, and a commit that wrote
  nothing produces no rows.
- All rows are built in memory when the query is planned.
- Object storage is untested, and storage options cannot be set from SQL.

## Building

You need Rust (the version required by hudi-rs), Python 3 with `venv`, `make`, `git`, and `curl`/`unzip`
(the Makefile downloads `protoc` if it is not already installed).

```shell
git clone --recurse-submodules https://github.com/oglego/duckdb-hudi.git
cd duckdb-hudi
make configure
make debug      # or: make release
```

The loadable extension is written to `build/debug/extension/hudi_meta/hudi_meta.duckdb_extension`
(`build/release/...` for release builds). To try it, start DuckDB with `-unsigned`:

```shell
duckdb -unsigned
```

```sql
LOAD './build/debug/extension/hudi_meta/hudi_meta.duckdb_extension';
SELECT * FROM hudi_meta_commit_stats('fixtures/hudi_table');
```

### DuckDB version

Extensions built with the unstable C API only load into the exact DuckDB version they were built
for. The target version must be kept consistent between `TARGET_DUCKDB_VERSION` in the `Makefile`, the
`duckdb_version` in `.github/workflows/MainDistributionPipeline.yml`, and the `duckdb` crate version in
`Cargo.toml`.

## Testing

Tests are [SQLLogicTests](https://duckdb.org/dev/sqllogictest/intro) in `test/sql/`, run against the
Hudi tables in `fixtures/`:

```shell
make test_debug     # or: make test_release
```

See [`fixtures/README.md`](fixtures/README.md) for how to generate additional fixtures.

## License

MIT License, see [LICENSE](LICENSE). This extension statically links
[hudi-rs](https://github.com/apache/hudi-rs) (Apache-2.0) and other third-party crates; their licenses
apply to their respective code.
