# Contributing to goose-iceberg

Thank you for your interest in contributing to `goose-iceberg`!

## Development Prerequisites

- Rust toolchain (Edition 2024, MSRV `1.98`; `stable` for builds/tests, `nightly` for `rustfmt`)
- Python 3.12+ with `duckdb==2.0.1` and the DuckDB `iceberg` extension (for native interoperability tests)
- See [AGENTS.md](AGENTS.md) for strict crate layering, toolchain conventions, and quality rules.
- Optional for local lint parity with CI:
  - `taplo-cli` (`taplo format --check`)
  - `hawkeye` (`hawkeye check` for Apache-2.0 license headers)
  - `typos-cli` (`typos`)
  - `cargo-deny` (`cargo deny --all-features check`)

## Local Quality Gates

Run these checks before opening a pull request:

```bash
bash .github/scripts/check-build-flags.sh
hawkeye check
taplo format --check
typos
cargo +nightly fmt --all -- --check
cargo deny --all-features check
cargo +stable clippy --locked --workspace --all-targets -- -D warnings
cargo +stable clippy --locked --workspace --all-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo +stable doc --locked --workspace --no-deps
RUSTDOCFLAGS="-D warnings" cargo +stable doc --locked --workspace --all-features --no-deps
cargo +1.98.0 check --locked --workspace --all-targets
cargo +stable test --locked --workspace --all-targets
cargo +stable test --locked --workspace --all-features --all-targets
cargo +stable test --locked --workspace --doc
cargo +stable test --locked --workspace --all-features --doc
```

## Pull Request Conventions

- Use Conventional Commits for PR titles (`feat:`, `fix:`, `docs:`, `refactor:`, `perf:`, `test:`, `ci:`, `chore:`).
- Keep changes focused, preserve the sans-IO boundary of `goose-iceberg-spec`, and back behavioral changes with unit or interoperability tests.
- All source and config files matched by `licenserc.toml` require the 13-line Apache-2.0 license header (`Copyright 2026 GeeseLabs Developers`); run `hawkeye format` to apply it automatically.
