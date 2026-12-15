# AGENTS.md

Engineering rules for `GeeseLabs/goose-iceberg`:

1. **Purpose**: Shared Apache Iceberg v2/v3 Rust workspace for GeeseLabs projects (`GooseDB`, `Postberg`, `GooseFlow`).
2. **Strict Layering**:
   - `goose-iceberg-spec`: pure sans-IO Iceberg v2/v3 data model, metadata JSON parsing/serialization, Avro manifest list & manifest encoding/decoding with field-ID & block-consumption validation, Puffin Deletion Vector (v1 blob) encoding/decoding, Position Delete helpers, 3-level v3 Row Lineage allocation, schema/initial-default evolution, partition transforms, and canonical `file:///` URI handling. ZERO network, filesystem, tokio, or engine runtime dependencies.
   - `goose-iceberg-catalog`: minimal storage/catalog trait abstractions + atomic CAS commit helpers + Local, REST, and S3 Tables adapters. Must remain decoupled from engine-specific schedulers or SQL dialects.
   - `goose-iceberg-arrow`: Arrow/Parquet field-ID projection, schema-aware default filling, and v2 Position Delete + v3 Puffin DV visibility filtering.
3. **Quality Bar**:
   - Every source/config file carries the 13-line Apache-2.0 header (`Copyright 2026 GeeseLabs Developers`), verified by `hawkeye check`.
   - Zero warnings under `cargo clippy --workspace --all-targets -- -D warnings` and `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`.
   - `cargo +nightly fmt --all --check`, `taplo format --check`, `typos`, and `cargo deny check` must pass.
   - Native interoperability with pinned DuckDB 2.0.1 `iceberg_scan()` is mandatory in CI (never silently skipped).
4. **Local Build Safety (`leiysky-PC`)**:
   - Run all local `cargo` builds/tests via `/home/leiysky/.local/bin/cbuild` with `CARGO_INCREMENTAL=0`, `CARGO_PROFILE_DEV_DEBUG=0`, and `CARGO_TARGET_DIR=/home/leiysky/tmp/e0/goose-iceberg-target`.
