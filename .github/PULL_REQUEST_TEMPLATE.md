## Summary

<!-- Describe what this change does and why. -->

## Verification

- [ ] `cargo +nightly fmt --all -- --check`
- [ ] `cargo clippy --locked --workspace --all-targets -- -D warnings`
- [ ] `cargo clippy --locked --workspace --all-features --all-targets -- -D warnings`
- [ ] `cargo test --locked --workspace`
- [ ] `taplo format --check`
- [ ] `hawkeye check`
