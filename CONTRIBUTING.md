# Contributing

## Build and test

```sh
cargo build
cargo test
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
scripts/build-release        # the static musl binaries CI builds
```

Shell scripts pass `shellcheck` and `shfmt -d -i 4 -ci -bn`.

## Layout

A Cargo workspace: one crate per concern under `crates/`, each depending only on crates below it. The crate map,
the wire format and every interface between crates are in [docs/DESIGN.md](docs/DESIGN.md); change it first when
an interface changes. The extension points (a new agent, probe, environment, transport or kind of traffic) are
listed there under Extending.

## Rules

- Pure Rust. No C code anywhere in the dependency tree: release builds are static musl binaries linked by
  `rust-lld` with no C cross-compiler. Before adding a dependency, check that it compiles nothing (no `cc`,
  `bindgen` or `*-sys` crates), and that `scripts/build-release` still builds both targets.
- No `unsafe`: use a safe wrapper crate or an external command instead.
- Nothing machine-specific: no host names, user names, addresses, home paths or keys in code, tests or examples.
  Paths come from `sc-config`.
- Public items have doc comments. Secrets and message bodies stay out of logs above `trace`.
