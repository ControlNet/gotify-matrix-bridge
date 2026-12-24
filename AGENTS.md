# Working Notes (gotify-matrix-bridge, Rust)

## Purpose
Bridge that forwards Gotify WebSocket notifications into Matrix rooms. Supports multi-stream routing (many apps -> many rooms), per-stream templates, optional end-to-end encryption via `matrix-sdk 0.20` (`rustls 0.23.49` + `aws-lc-rs`, bundled SQLite store), interactive device verification, and file-based Docker/CLI healthchecks. First run writes the default config/template files and exits.

## Key Files
- `Cargo.toml` & `Cargo.lock` — crate metadata/version and dependencies (`matrix-sdk 0.20` with `rustls-aws-lc-rs`, `tokio-tungstenite 0.29`, `rustls >= 0.23.49`).
- `rust-toolchain.toml` — pins Rust `1.100.1` (`rustfmt`, `clippy`) for `matrix-sdk 0.20` MSRV (`>= 1.96`).
- `src/config.rs` — YAML config loader (`gotify`, `matrix`, `streams`). `username`, `matrixDomain`, `deviceID`, `recoveryKey` are optional. Validates `homeserverURL`, room refs, and non-empty `apps`/`rooms` per stream; resolves relative `storePath`/template paths against the config dir.
- `src/delivery.rs` — one bounded queue (100) and worker per room; drops new messages when full. 30s send timeout (counted as transient), worker panic supervision, 10s drain on shutdown.
- `src/gotify.rs` — Gotify WebSocket `/stream` with `X-Gotify-Key` header auth (no query token); 30s connect / 10s write timeouts; reconnect backoff 2–60s, reset after 60s stable; 15s PING / 60s activity timeout; envelope/bare message parsing; token redaction in errors.
- `src/health.rs` — atomic `health.json` writer (`<stem>.health.json` unless the config is named `config.yaml`) and `--healthcheck`: joined rooms, Gotify connection/activity, Matrix auth/sync/send failures (a successful sync clears a streak of only transient send failures), delivery workers, file freshness, clock skew.
- `src/matrix.rs` — Matrix client and sending:
  - Calls `/account/whoami` before opening the store to check or auto-detect the identity; creates the store dir as `0700`.
  - If the store belongs to another user/device, warns and resets the state/crypto/event-cache SQLite files (nothing else), then restores once more.
  - `encrypted: false` sends plaintext `m.room.message` directly, even in encrypted rooms.
  - `encrypted: true` runs a background `sync_once` loop with backoff, signs the device using `recoveryKey` if set, and warns once per unencrypted room.
  - Escapes raw HTML in markdown; joins aliases by room ID with the alias's servers as federation hints.
- `src/router.rs` — `app_id` -> routes (room fan-out), fallback to `matrix.roomID` only when no stream matches; supports per-stream `template` override.
- `src/template.rs` — single-pass rendering of `[TITLE]`, `[MESSAGE]`, `[APP_ID]`, `[MESSAGE_ID]`, `[PRIORITY]`, capped at 64 KiB. A missing/unreadable template is an error, with no built-in fallback.
- `src/verify.rs` — `--verify [--user <MXID>]` over a local `0600` Unix socket (`verify.sock` / `<stem>.verify.sock`), or standalone when no bridge is running. Stage 1 signs the device (`recoveryKey`, or UIAA cross-signing bootstrap with an optional new recovery key); stage 2 is 7-emoji SAS verification using temporary event handlers.
- `src/main.rs` — runs `--healthcheck` synchronously before the `aws-lc-rs` provider and Tokio runtime are set up; logs `matrix_sdk*`/`vodozemac` (via `tracing`'s `log` feature) from `Warn` unless `RUST_LOG` opts in; `CappedLogger` drops `tungstenite`/`tokio_tungstenite` logs above `Info`, which would expose the token; CLI (`-c`, `--log-level`, `--healthcheck`, `--verify`, `--user`); default files, template check, room status table; retries unjoined rooms and refreshes `joined_rooms` every 30s; graceful `SIGINT`/`SIGTERM` shutdown.
- `tests/tls_post_quantum.rs` — local TLS 1.3 integration tests verifying both Matrix HTTPS (`matrix_sdk::reqwest`) and Gotify WSS (`tokio-tungstenite`) negotiate `X25519MLKEM768` first.
- `example.config.yaml` — sample config with `streams` and `templatePath`.
- `messageTamplate.default.md` — shipped default; copied to `messageTamplate.md` on first run.
- `Dockerfile` — `rust:1.100.1-alpine` builder and `alpine:3.25` runtime; ships defaults under `/usr/local/share/gotify-matrix-bridge`; runtime uses `/data` volume, defaults to `-c config.yaml`, and sets `HEALTHCHECK` (15s timeout) via `--healthcheck`.

## Runtime & Verification Notes
- Local run: `cargo run -- -c config.yaml --log-level info|debug`. If `config.yaml` is missing, it writes `example.config.yaml` and exits.
- Healthcheck: `gotify-matrix-bridge -c config.yaml --healthcheck` reads the health file beside the config, prints the failure cause to stderr, and exits `0` (healthy) or `1` (unhealthy).
- Verify the device: `gotify-matrix-bridge -c config.yaml --verify [--user @you:example.com]`; needs `encrypted: true` and works while the bridge runs.
- Checks:
  - `cargo test --locked` (unit tests + `tests/tls_post_quantum.rs`)
  - `cargo clippy --locked --all-targets -- -D warnings`
  - `cargo tree -i ring` (expect `nothing to print`)
  - `cargo tree -i rustls --depth 1` (expect only `rustls v0.23.49+`)
- Templates:
  - `messageTamplate.default.md` is the repo-shipped default.
  - `messageTamplate.md` is the runtime template file (created from the default on first run only).
  - Config keys: top-level `templatePath`, per-stream `template`.
- Rooms can be `!roomid:server` or `#alias:server`. Aliases resolve at startup and cache in memory; sending requires the room to be joined.
- Matrix store: SQLite DB at `matrix.storePath` (default `.gotify-matrix-bridge-store`) holding sync state and (if enabled) E2E crypto state. Upgrading from `matrix-sdk 0.7.1` to `0.20` migrates schemas one-way in place — back up the store directory before deploying an upgrade. Deleting it, or a token for another user/device (automatic reset), forces a fresh sync and loses local encryption/trust state.

## CI/CD
- `.github/workflows/test.yml` runs `cargo test --locked` and clippy on all pushes and PRs.
- `.github/workflows/docker-publish.yml` (pushes to `master` and manual dispatch):
  - Reads crate version via `cargo metadata`.
  - Skips publishing on push if Docker Hub already has a tag for that version; manual dispatch always builds.
  - Builds `linux/amd64` on `ubuntu-latest` and `linux/arm64` on `ubuntu-24.04-arm` natively, then merges them into `controlnet/gotify-matrix-bridge:{latest,<version>}` with `docker buildx imagetools create`.
  - Creates a draft GitHub release `v<version>` via `gh release` using `GITHUB_TOKEN`, unless it exists.
  - Required secrets: `DOCKERHUB_USERNAME`, `DOCKERHUB_TOKEN`.

## Caveats
- `Dockerfile` intentionally does not copy `rust-toolchain.toml` (to avoid downloading `clippy`/`rustfmt` during image builds); keep the `FROM rust:<version>-alpine` tag aligned with `rust-toolchain.toml`.
- E2E encryption depends on `matrix-sdk` (`vodozemac` Olm, currently classical until upstream PQ-Olm/MLS); devices/keys must be trusted for encrypted rooms.
