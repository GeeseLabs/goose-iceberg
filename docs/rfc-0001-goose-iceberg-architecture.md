# RFC-0001: `goose-iceberg` — Shared Sans-IO Apache Iceberg v2/v3 Core for GeeseLabs

## 1. Motivation

Three GeeseLabs Rust projects currently maintain overlapping Iceberg v2/v3 implementations:

| Project | Current Module | Strengths | Gaps / Duplication |
|---|---|---|---|
| **GooseDB** | `crates/goose-io/src/iceberg/` | High-throughput parallel Parquet reader, directory catalog, REST/S3 Tables read/write, partition transforms, time travel & metadata tables | Duplicates v2/v3 metadata, manifest Avro, Puffin DV, and row-lineage logic |
| **Postberg** | `crates/postberg-iceberg/` | Hardened raw Iceberg reader, `DELETED` manifests, S3 Tables governance, lossless paths, durability & CAS publication | Duplicates Avro/Puffin/metadata codecs with GooseFlow and GooseDB |
| **GooseFlow** | `crates/gooseflow-iceberg/` | Exact v2/v3 net visibility-difference extraction, strict Avro per-block datum & field-ID validation, v2→v3 row-lineage upgrade allocation, DuckDB 2.0.1 parity | Duplicates metadata, Avro manifest, Puffin DV, and Parquet projection |

Extracting a shared, spec-hardened, strictly layered workspace (`GeeseLabs/goose-iceberg`) eliminates spec-drift bugs across all three repositories while keeping each project's execution runtime and async/IO model completely decoupled.

## 2. Three-Layer Crate Architecture

### Layer 1: `goose-iceberg-spec` (Pure Sans-IO)
- **Zero I/O, zero `tokio`, zero `reqwest`, zero `opendal`, zero `arrow` dependencies.**
- Owns:
  - Table metadata v2/v3 types, strict parser/validator (including `current-snapshot-id` ↔ `refs.main` agreement and `refs` shape checks), and deterministic serializer.
  - Avro OCF manifest list & manifest codecs with:
    - Iceberg `field-id` schema validation and OCF user-metadata validation (`schema-id`, `partition-spec-id`, `format-version`, `content`).
    - Exact decompressed per-block datum consumption validation (preventing silent record omission on underreported block counts).
    - `ADDED` / `EXISTING` / `DELETED` entry status semantics and independent `data_sequence_number` / `file_sequence_number` preservation.
  - Puffin v1 container & `deletion-vector-v1` Roaring64 codec (magic bytes, big-endian length + CRC32, little-endian Roaring64, footer validation, multi-vector single-read indexing).
  - Executable delete scan-planning rules:
    - Position deletes & Puffin DVs: `data_seq <= delete_seq` (with v3 DV precedence over v2 position deletes).
    - Equality deletes: strict `data_seq < delete_seq` with historical schema field resolution.
  - 3-level Iceberg v3 Row Lineage allocation across snapshots, manifest lists (including v2→v3 upgrades), and manifest entries, plus independent `_row_id` / `_last_updated_sequence_number` inheritance rules.
  - Schema evolution (`initial-default` typed literals), partition transforms (`identity`, `year`, `month`, `day`, `hour`, `bucket`, `truncate`), and lossless canonical URI helpers (preserving exact S3 keys like `data/a//b.parquet` and percent-encoded `file:///` local URIs).

### Layer 2: `goose-iceberg-catalog`
- Minimal trait boundaries (`ObjectIO`, `Catalog`, `CommitRequirement`, `CommitOutcome`) supporting both synchronous and async adapters via feature flags (`local`, `rest`, `s3-tables`).
- Crash-durable local catalog (parent directory sync chain, `DurabilityUncertain` distinction on failed post-rename barriers, CAS hint updates).
- Shared REST Catalog & AWS S3 Tables protocol codecs and governance guards (e.g., `fixed[16]` managed compaction exclusion, maintenance quiescence validation).

### Layer 3: `goose-iceberg-arrow`
- Arrow/Parquet `field_id`-based reader/writer, physical file readability validation (size, footer, record count, required `field_id`s), typed `initial-default` synthesis, and v2 Position Delete + v3 Puffin DV row filtering.
- Version-pinned Arrow/Parquet alignment across `GooseFlow`, `Postberg`, and `GooseDB`.

## 3. Staged Adoption Plan

1. **Phase 1 (Bootstrap — this repo)**:
   - Land `goose-iceberg-spec`, `goose-iceberg-catalog` (local + traits), and `goose-iceberg-arrow` distilled from the hardened `gooseflow-iceberg` + `postberg-iceberg` implementations.
   - Enforce all 9 CI gates + mandatory pinned **DuckDB 2.0.1 `iceberg_scan()`** v2/v3 interoperability suite + reproducible `Dockerfile`.
2. **Phase 2 (Adopt in `GooseFlow`)**:
   - Replace `gooseflow-iceberg`'s duplicated metadata/Avro/Puffin/lineage/Arrow code with `goose-iceberg-*`, keeping only GooseFlow's net visibility-difference extractor (`delta`) on top.
3. **Phase 3 (Adopt in `Postberg`)**:
   - Swap `postberg-iceberg`'s raw metadata/Avro/Puffin/v3-lineage codecs onto `goose-iceberg-spec` + `goose-iceberg-arrow` while keeping Postberg's sequenced publication, Fjall index, and `gc_epoch` leases intact.
4. **Phase 4 (Adopt in `GooseDB`)**:
   - Unify `goose-io/src/iceberg` spec/manifest/Puffin/lineage/transform codecs onto `goose-iceberg-spec` (keeping GooseDB's zero-copy `goose-parquet` / `goose-vector` execution path untouched — this is why Layer 1 MUST stay pure sans-IO with zero Arrow lock-in!).
