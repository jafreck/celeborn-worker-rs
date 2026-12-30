## Summary

<!-- Describe what changed and why. -->

## Wire Compatibility

<!-- Note any impact on Celeborn 0.7.0 RPC, transport framing, REST /api/v1/*, or storage layouts. -->

## Checklist

- [ ] `cargo fmt --all --check`
- [ ] `cargo clippy --all-targets --locked -- -D warnings`
- [ ] `cargo test --locked`
- [ ] `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked`
- [ ] `cargo package --locked`
- [ ] Zero `unsafe` code introduced (`unsafe_code = "forbid"`)
