# Post-quantum TLS and SQLite store upgrade (2026-12-18)

## Both outbound channels prefer X25519MLKEM768

`matrix-sdk` moved from `0.7.1` to `0.20` (`rustls-aws-lc-rs`) and `tokio-tungstenite` moved from `0.21` to `0.29` (`rustls-tls-webpki-roots`), removing the separate `tungstenite 0.21` dependency. Both channels now share `rustls 0.23.49` backed by `aws-lc-rs 1.20.0`.

- From `rustls 0.23.49`, `aws_lc_rs::default_provider()` puts `X25519MLKEM768` first by default; the older `prefer-post-quantum` feature is a no-op and is not enabled.
- `main()` installs `rustls::crypto::aws_lc_rs::default_provider().install_default()` at startup so `tokio-tungstenite::connect_async` uses `aws-lc-rs` without panicking.
- `main.rs` sets `#![recursion_limit = "256"]` because `matrix-sdk 0.20`'s E2EE async state machines exceed the default limit of 128.
- `Cargo.toml` keeps `rustls >= 0.23.49` and pins `rcgen` (dev-only) to `aws_lc_rs` so `ring` is not compiled for this target.

## Verification

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo tree -i ring
cargo tree -i rustls --depth 1
```

Expected: 16 unit tests + 2 TLS integration tests pass (`matrix_https_requests_negotiate_x25519mlkem768` and `gotify_wss_stream_negotiates_x25519mlkem768`), clippy prints no warnings, `cargo tree -i ring` prints `nothing to print`, and `cargo tree -i rustls` lists only `rustls v0.23.49`.

## Docker and toolchain notes

- `rust-toolchain.toml` pins `1.100.1` (`matrix-sdk 0.20.0` requires Rust `>= 1.96`).
- `Dockerfile` uses `rust:1.100.1-alpine` and `alpine:3.25` and does not copy `rust-toolchain.toml` into the container (avoids downloading `clippy`/`rustfmt` during Docker builds).
- `aws-lc-sys 0.48.0` compiles from bundled sources via `cc_builder` on both `x86_64-unknown-linux-musl` and `aarch64-unknown-linux-musl` with `build-base` + `musl-dev` alone (no `cmake` needed).

## Existing SQLite store upgrade (0.7.1 -> 0.20)

Based on reading `matrix-sdk-sqlite` migration code (not yet run against a live 0.7.1 store):

- On first startup, `matrix-sdk-sqlite 0.20` migrates state schema `v3 -> v16` and crypto schema `v8 -> v19` in place using the same filenames inside `.gotify-matrix-bridge-store`, preserving device identity and E2EE keys.
- `0.20` adds `matrix-sdk-event-cache.sqlite3` and `matrix-sdk-media.sqlite3` in the store directory and drops the old cached media table from the state DB.
- The migration is one-way; `0.7.1` will not reject a migrated DB. Back up the store directory before deploying an upgrade:

```bash
cp -a .gotify-matrix-bridge-store .gotify-matrix-bridge-store.bak-0.7.1
```

## What remains classical

- Matrix E2EE still uses `vodozemac`'s Olm X25519/Ed25519 until upstream Matrix ships PQ-Olm/MLS.
- WebPKI server certificates still use classical signatures; this upgrade protects the TLS 1.3 key exchange against harvest-now-decrypt-later.
