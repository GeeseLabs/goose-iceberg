# goose-iceberg

Shared Apache Iceberg v2/v3 Rust crates for GeeseLabs projects ([GooseDB by GeeseLabs](https://goosedb.org), `Postberg`, `GooseFlow`).

## Architecture

`goose-iceberg` is structured into five crates so analytical engines, CDC pipelines, and incremental refresh runtimes share one spec-hardened Iceberg core and one `Goosefile.toml` / `goose.toml` contract without pulling in each other's runtimes:

1. **`goose-iceberg-spec`** *(sans-IO)*:
   - Iceberg v2 & v3 table metadata JSON parsing, validation (`current-snapshot-id` ↔ `refs.main` consistency, schema/partition-spec invariants), and serialization.
   - Avro manifest list & manifest encoding/decoding with strict Iceberg `field-id` validation, OCF header verification, and exact per-block decompressed datum consumption checks.
   - Iceberg v2 Position Deletes and Iceberg v3 Puffin Deletion Vectors (`deletion-vector-v1` Roaring64 blobs, CRC32, footer validation, multi-blob grouping).
   - 3-level Iceberg v3 Row Lineage allocation (snapshot `first-row-id`, manifest-list inheritance across v2→v3 upgrades, manifest-entry allocation, independent `_row_id` / `_last_updated_sequence_number` resolution).
   - Executable delete applicability (`data_seq <= delete_seq` for position deletes / DVs, strict `data_seq < delete_seq` for equality deletes), partition transforms (`identity`, `year`, `month`, `day`, `hour`, `bucket`, `truncate`), schema evolution with typed `initial-default`, and canonical `file:///` URI handling.
2. **`goose-iceberg-catalog`**:
   - Engine-neutral storage & catalog traits, atomic CAS metadata publication, optimistic conflict retry, and durability barriers.
   - The default `local` feature provides durable filesystem publication. Enable `rest` for Iceberg REST v1 or `s3-tables` for AWS S3 Tables with SigV4. Both remote adapters accept an `Arc<dyn ObjectIO>`.
   - Snapshot retention and reachability planning is available without any catalog features.
3. **`goose-iceberg-storage`** implements `ObjectIO` and `StorageOps` with OpenDAL. It shares the catalog layer and has no dependency on Arrow.
4. **`goose-iceberg-arrow`**:
   - Arrow/Parquet `field_id`-based projection, typed `initial-default` synthesis, and v2 Position Delete + v3 Puffin DV visibility filtering.
   - Data and equality-delete Parquet writers return exact byte and row counts, null counts and Iceberg binary bounds. The Puffin writer returns a v3 delete entry.
5. **`goose-iceberg-workspace`** *(lightweight SSOT: `serde`, `serde_json`, `toml` only)*:
   - Authoritative `Goosefile.toml` schema, strict TOML disk codec (plus `parse_embedded_or_wire` for in-memory TOML/JSON), recursive `include` composition with cycle detection and pluggable file reader, profile overlays (`remove = true`, `auth = "none"`, `dormant_auth`), and shared `~/.config/goose/goose.toml` (with `config.toml` fallback) client connection and env helpers.

## Usage

- Parse a metadata version with `TableMetadata::parse`. Inspect `fields()`, `historical_field(id)` and `current()`. The validated value keeps unknown metadata attributes for round trips.
- Call `goose_iceberg_catalog::entries` with a pinned snapshot, then `goose_iceberg_arrow::scan` with a byte loader and the desired field projection. Include `lineage_fields()` when compacting v3 files.
- Populate `Entry.partition` with typed `Literal` values from the partition transforms. For v3 deletes, merge new positions with the existing mask and write a replacement Puffin deletion vector. Retained v2 position files remain readable.
- Call `write_data_file` with the table fields and Arrow batches. Use `write_equality_deletes` with the key IDs for equality deletes. Both identify inputs by field ID or exact name when IDs are absent. For `write_puffin_dv_for_file`, fill in the returned entry's path, partition and spec ID before encoding the delete manifest.
- Stage immutable objects through `ObjectIO::put`. Encode manifests with `manifest::encode_manifest`, call `allocate_list` in final list order, then `encode_list` and `TableMetadata::with_snapshot`. Use `commit` or `update` for validated publication. On `DurabilityUncertain`, reload and reconcile the published snapshot before rebuilding the change.

The local catalog publishes a synced staging file under a new `vN.metadata.json` name without replacing existing versions. That name commits the version. Readers and writers recover the latest numbered file when `version-hint.text` is missing or stale. Writers repeat discovery under the commit lock and refresh the hint after publishing. Unnumbered staging files are ignored.

The writers support flat primitive schemas, Zstd, Snappy and uncompressed Parquet. Avro blocks support null and Deflate codecs. The workspace patches only the build-time `const_random!(u64)` interface used by ahash to comply with the license allowlist.

## Storage and remote publication

Create a table-scoped store with `OpendalObjectIO::fs(path)`, `OpendalObjectIO::s3(table_uri, builder)` or `MemoryObjectIO::memory(table_uri)`. Pass absolute locations, including the bucket and table prefix, to the store. `put_if_absent` returns true for a creation and false for a byte-identical retry. A collision with different bytes fails. The S3 endpoint must support conditional writes. Local writes use the catalog's durable no-clobber installation and reserve catalog-owned metadata names.

The APIs are synchronous. In an async engine, construct and call the HTTP clients on blocking workers. REST creation stages the initial table and commits the schema and snapshots together. Reload after creation to pick up the catalog-assigned UUID. REST versions are metadata locations, and the server checks Iceberg requirements on the table, refs, schema, partition spec and sort order. Concurrent changes to unrelated properties can merge. The S3 Tables adapter targets an existing table and compares its opaque version token. Provide separate control-plane credentials and object storage access. Keep managed compaction checks enabled unless the operator has verified exclusion.

## Retention

Call `RetentionPolicy::plan` with the parsed table, object store, current metadata file location and time in milliseconds. Use `retained_snapshots()` to build an expiration commit. The planner returns no plan if any manifest traversal fails. After a successful CAS, reload and recheck reachability against the published head. Supply an inventory with modification times to `orphan_candidates` and enforce reader leases and writer exclusion before sweeping. The planner never performs deletions.

## Development & Docker Build

The native test always runs. Set `DUCKDB_PYTHON` to a Python interpreter with `duckdb==2.0.1` and the matching Iceberg extension installed, or use the default `python3`. The workflow installs the extension before testing. See `crates/goose-iceberg-arrow/tests/duckdb.rs` for complete local write, scan and compaction examples.

```bash
# Memory-bounded local build via Docker
docker build -t goose-iceberg-build .
```

See [docs/rfc-0001-goose-iceberg-architecture.md](docs/rfc-0001-goose-iceberg-architecture.md) for the full design and migration plan across `GooseFlow`, `Postberg`, and `GooseDB`.

## License

Apache-2.0. See [LICENSE](LICENSE).
