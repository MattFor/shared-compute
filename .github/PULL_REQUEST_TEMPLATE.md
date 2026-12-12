## What and why

<!-- What the change does and the problem it solves. Link the issue if there is one. -->

## Checklist

- [ ] `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings` pass
- [ ] `cargo test --workspace` passes, with tests for new behaviour
- [ ] No new C code or `unsafe` anywhere in the dependency tree
- [ ] `docs/DESIGN.md` and the other docs changed with the interfaces and behaviour they describe
- [ ] User-visible changes noted under `## [Unreleased]` in `CHANGELOG.md`
