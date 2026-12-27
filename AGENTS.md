# AGENTS.md

Engineering rules for `GeeseLabs/goose-iceberg`:

1. **Purpose**: Shared Apache Iceberg v2/v3 Rust workspace for GeeseLabs projects (`GooseDB`, `Postberg`, `GooseFlow`).
2. **Strict Layering**:
   - `goose-iceberg-spec`: pure sans-IO Iceberg v2/v3 data model, metadata JSON parsing/serialization, Avro manifest list & manifest encoding/decoding with field-ID & block-consumption validation, Puffin Deletion Vector (v1 blob) encoding/decoding, Position Delete helpers, 3-level v3 Row Lineage allocation, schema/initial-default evolution, partition transforms, and canonical `file:///` URI handling. ZERO network, filesystem, tokio, or engine runtime dependencies.
   - `goose-iceberg-storage`: minimal OpenDAL-backed object I/O adapters.
   - `goose-iceberg-catalog`: minimal storage/catalog trait abstractions + atomic CAS commit helpers + Local, REST, and S3 Tables adapters. Must remain decoupled from engine-specific schedulers or SQL dialects.
   - `goose-iceberg-arrow`: Arrow/Parquet field-ID projection, schema-aware default filling, and v2 Position Delete + v3 Puffin DV visibility filtering.
   - `goose-iceberg-workspace`: zero-heavy-dependency (`serde`, `serde_json`, `toml` only) single-source-of-truth `Goosefile.toml` workspace specification (with recursive `include`, profile overlays, and client `goose.toml` connection helpers). ZERO `opendal`, `tokio`, `schemars`, `serde-saphyr`, or engine runtime dependencies.
3. **Toolchain & Crate Conventions**:
   - Edition `2024`, MSRV `1.98` (`resolver = "3"`), workspace lints enforced (`unsafe_op_in_unsafe_fn = "deny"`, `allow_attributes = "deny"`, `allow_attributes_without_reason = "deny"`, `dbg_macro = "deny"`, `disallowed_methods/types = "deny"`).
   - Never introduce `chrono`, `std::time::Instant`, or `tokio::sync::*` (enforced by `clippy.toml`); prefer `jiff` for calendar/timestamp logic and `fastant::Instant` if monotonic timing is ever needed.
   - Keep `Cargo.lock` locked in CI (`--locked`) and avoid duplicate crate versions where feasible.
4. **Quality Bar**:
   - Every source/config file carries the 13-line Apache-2.0 header (`Copyright 2026 GeeseLabs Developers`), verified by `hawkeye check`.
   - Zero warnings under `cargo clippy --locked --workspace --all-targets -- -D warnings`, `cargo clippy --locked --workspace --all-features --all-targets -- -D warnings`, and `RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps`.
   - `cargo +nightly fmt --all -- --check`, `taplo format --check`, `typos`, `cargo deny --all-features check`, and MSRV `cargo +1.98.0 check --locked --workspace --all-targets` must pass.
   - Native interoperability with pinned DuckDB 2.0.1 `iceberg_scan()` is mandatory in CI (never silently skipped).
