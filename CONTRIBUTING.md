# Contributing

## Build and test

```sh
cargo build
cargo test
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
scripts/build-release        # the static musl binaries CI builds
```

Pushing a `vX.Y.Z` tag runs `.github/workflows/release.yml`. It checks the tag against the workspace version and
attaches archives and SHA-256 checksums to a GitHub release. It does not publish crates.

macOS and Windows code compiles from Linux too: `rustup target add x86_64-apple-darwin x86_64-pc-windows-gnu`,
then `cargo clippy --workspace --all-targets --target TARGET -- -D warnings` for each. The `Ports` workflow builds
and tests natively on both; it runs only when started by hand.

No C toolchain is needed: `rust-lld` links the static binaries. On macOS `cargo build` needs Xcode's command line
tools (for the linker). On Windows the MSVC toolchain needs nothing more; the GNU one (`x86_64-pc-windows-gnu`) also
needs MinGW's `dlltool` and `as` on `PATH` (MSYS2's `ucrt64\bin`, last) for the import libraries of the `windows`
crates, and `RUSTFLAGS=-Clink-self-contained=yes` so Rust's own linker is used.

Shell scripts pass `shellcheck` and `shfmt -d -i 4 -ci -bn`.

## Layout

A Cargo workspace: one crate per concern under `crates/`, each depending only on crates below it (`sc-daemon` also uses `sc-client`). The crate map,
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
- What differs between operating systems goes in the per-OS modules (`sc-config::os`, `sc-transport::local`,
  `sc-caps::sys`), chosen with `#[cfg]` at module level.
- Public items have doc comments. Secrets and message bodies stay out of logs above `trace`.
