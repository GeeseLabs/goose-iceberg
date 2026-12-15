# goose-iceberg

Shared Apache Iceberg v2/v3 Rust crates for GeeseLabs projects (`GooseDB`, `Postberg`, `GooseFlow`).

## Architecture

`goose-iceberg` is structured into three strictly layered crates so analytical engines, CDC pipelines, and incremental refresh runtimes share one spec-hardened Iceberg core without pulling in each other's runtimes:

1. **`goose-iceberg-spec`** *(sans-IO)*:
   - Iceberg v2 & v3 table metadata JSON parsing, validation (`current-snapshot-id` ↔ `refs.main` consistency, schema/partition-spec invariants), and serialization.
   - Avro manifest list & manifest encoding/decoding with strict Iceberg `field-id` validation, OCF header verification, and exact per-block decompressed datum consumption checks.
   - Iceberg v2 Position Deletes and Iceberg v3 Puffin Deletion Vectors (`deletion-vector-v1` Roaring64 blobs, CRC32, footer validation, multi-blob grouping).
   - 3-level Iceberg v3 Row Lineage allocation (snapshot `first-row-id`, manifest-list inheritance across v2→v3 upgrades, manifest-entry allocation, independent `_row_id` / `_last_updated_sequence_number` resolution).
   - Executable delete applicability (`data_seq <= delete_seq` for position deletes / DVs, strict `data_seq < delete_seq` for equality deletes), partition transforms (`identity`, `year`, `month`, `day`, `hour`, `bucket`, `truncate`), schema evolution with typed `initial-default`, and canonical `file:///` URI handling.
2. **`goose-iceberg-catalog`**:
   - Engine-neutral storage & catalog traits, atomic CAS metadata publication, optimistic conflict retry, and durability barriers.
   - Phase 1 ships the local filesystem adapter and S3 Tables governance checks. Remote catalog clients are planned.
3. **`goose-iceberg-arrow`**:
   - Arrow/Parquet `field_id`-based projection, typed `initial-default` synthesis, and v2 Position Delete + v3 Puffin DV visibility filtering.

## Phase 1 usage

- Parse a metadata version with `TableMetadata::parse`. Inspect `fields()`, `historical_field(id)` and `current()`. The validated value keeps unknown metadata attributes for round trips.
- Call `goose_iceberg_catalog::entries` with a pinned snapshot, then `goose_iceberg_arrow::scan` with a byte loader and the desired field projection. Include `lineage_fields()` when compacting v3 files.
- Populate `Entry.partition` with typed `Literal` values from the partition transforms. For v3 deletes, merge new positions with the existing mask and write a replacement Puffin deletion vector. Retained v2 position files remain readable.
- Stage immutable objects through `ObjectIO::put`. Encode manifests with `manifest::encode_manifest`, call `allocate_list` in final list order, then `encode_list` and `TableMetadata::with_snapshot`. Use `commit` or `update` for validated publication. On `DurabilityUncertain`, reload and reconcile the published snapshot before rebuilding the change.

The local catalog publishes a synced staging file under a new `vN.metadata.json` name without replacing existing versions. That name commits the version. Readers and writers recover the latest numbered file when `version-hint.text` is missing or stale. Writers repeat discovery under the commit lock and refresh the hint after publishing. Unnumbered staging files are ignored.

The bootstrap targets flat primitive schemas, uncompressed Parquet and null or Deflate Avro blocks. Nested fields and additional compression codecs are outside this implementation. The workspace patches only the build-time `const_random!(u64)` interface used by ahash to comply with the license allowlist.

## Development & Docker Build

The native test always runs. Set `DUCKDB_PYTHON` to a Python interpreter with `duckdb==2.0.1` and the matching Iceberg extension installed, or use the default `python3`. The workflow installs the extension before testing. See `crates/goose-iceberg-arrow/tests/duckdb.rs` for complete local write, scan and compaction examples.

```bash
# Memory-bounded local build via Docker
docker build -t goose-iceberg-build .
```

See [docs/rfc-0001-goose-iceberg-architecture.md](docs/rfc-0001-goose-iceberg-architecture.md) for the full design and migration plan across `GooseFlow`, `Postberg`, and `GooseDB`.

## License

Apache-2.0. See [LICENSE](LICENSE).
