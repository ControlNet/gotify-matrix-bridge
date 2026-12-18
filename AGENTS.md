# Working Notes (gotify-matrix-bridge, Rust)

## Purpose
Bridge that forwards Gotify WebSocket notifications into Matrix rooms. Supports multi-stream routing (many apps -> many rooms), per-stream templates, optional end-to-end encryption via `matrix-sdk 0.20` (`rustls 0.23.49` + `aws-lc-rs`, bundled SQLite store), Gotify WebSocket keepalive, and file-based Docker/CLI healthchecks. First run auto-writes default config/template files and exits.

## Key Files
- `Cargo.toml` & `Cargo.lock` — crate metadata/version and dependencies (`matrix-sdk 0.20` with `rustls-aws-lc-rs`, `tokio-tungstenite 0.29`, `rustls >= 0.23.49`).
- `rust-toolchain.toml` — pins Rust `1.100.1` (`rustfmt`, `clippy`) for `matrix-sdk 0.20` MSRV (`>= 1.96`).
- `src/config.rs` — YAML config loader (`gotify`, `matrix`, `streams`); resolves relative paths; default store path `.gotify-matrix-bridge-store`.
- `src/gotify.rs` — Gotify WebSocket `/stream?token=...`, reconnect with backoff, 15s PING / 60s activity timeout keepalive, bounded async dispatch queue (100), envelope/bare message parsing, and token redaction in logs/errors.
- `src/health.rs` — atomic `health.json` writer (`HealthReporter`) and `--healthcheck` check (verifies joined rooms, Gotify connection, file freshness, and recent pong/message activity).
- `src/matrix.rs` — restores Matrix session via access token (`matrix-sdk 0.20`); background sync with exponential backoff retry when encrypted; startup room prepare (alias -> resolve -> join by room ID); in-memory alias cache.
- `src/router.rs` — `app_id` -> routes (room fan-out), fallback to top-level `matrix.roomID`; supports per-stream `template` override.
- `src/template.rs` — renders markdown placeholders `[TITLE]`, `[MESSAGE]`, `[APP_ID]`, `[MESSAGE_ID]`, `[PRIORITY]`.
- `src/main.rs` — installs `aws-lc-rs` default `rustls` crypto provider, parses CLI (`-c config.yaml`, `--log-level`, `--healthcheck`), creates default files, prints room join status table, refreshes `joined_rooms` in health state every 30s, and starts the Gotify listener.
- `tests/tls_post_quantum.rs` — local TLS 1.3 integration tests verifying both Matrix HTTPS (`matrix_sdk::reqwest`) and Gotify WSS (`tokio-tungstenite`) negotiate `X25519MLKEM768` first.
- `example.config.yaml` — sample config with `streams` and `templatePath`.
- `messageTamplate.default.md` — shipped default; copied to `messageTamplate.md` if missing.
- `Dockerfile` — `rust:1.100.1-alpine` builder and `alpine:3.25` runtime; ships defaults under `/usr/local/share/gotify-matrix-bridge`; runtime uses `/data` volume, defaults to `-c config.yaml`, and sets `HEALTHCHECK` via `--healthcheck`.

## Runtime & Verification Notes
- Local run: `cargo run -- -c config.yaml --log-level info|debug`. If `config.yaml` is missing, it writes `example.config.yaml` and exits.
- Healthcheck: `gotify-matrix-bridge -c config.yaml --healthcheck` reads sibling `health.json`, prints the failure cause to stderr on failure, and exits `0` (healthy) or `1` (unhealthy).
- Checks:
  - `cargo test` (unit tests + `tests/tls_post_quantum.rs`)
  - `cargo clippy --all-targets -- -D warnings`
  - `cargo tree -i ring` (expect `nothing to print`)
  - `cargo tree -i rustls --depth 1` (expect only `rustls v0.23.49+`)
- Templates:
  - `messageTamplate.default.md` is the repo-shipped default.
  - `messageTamplate.md` is the runtime template file (auto-created from the default if missing).
  - Config keys: top-level `templatePath`, per-stream `template`.
- Rooms can be `!roomid:server` or `#alias:server`. Aliases resolve at startup and cache in memory; sending requires the room to be joined.
- Matrix store: SQLite DB at `matrix.storePath` (default `.gotify-matrix-bridge-store`) holding sync state and (if enabled) E2E crypto state. Upgrading from `matrix-sdk 0.7.1` to `0.20` migrates schemas one-way in place — back up the store directory before deploying an upgrade. Deleting it forces a fresh sync and loses local encryption/trust state.

## CI/CD
- `.github/workflows/test.yml` runs `cargo build` on PRs and on pushes to non-`master` branches.
- `.github/workflows/docker-publish.yml` (pushes to `master` and manual dispatch):
  - Reads crate version via `cargo metadata`.
  - Skips the Docker publish if Docker Hub already has a tag for that version.
  - Builds/pushes multi-arch image `controlnet/gotify-matrix-bridge:{latest,<version>}` for `linux/amd64,linux/arm64`.
  - Uses runner fallback (self-hosted preferred) and creates a draft GitHub release/tag via `marvinpinto/action-automatic-releases`.
  - Required secrets: `DOCKERHUB_USERNAME`, `DOCKERHUB_TOKEN`, `ADMIN_PAT`.

## Caveats
- No background retry loop for joining rooms; join happens once at startup (though `joined_rooms` in `health.json` refreshes every 30s). Ensure the bot is invited/joined before starting.
- `Dockerfile` intentionally does not copy `rust-toolchain.toml` (to avoid downloading `clippy`/`rustfmt` during image builds); keep the `FROM rust:<version>-alpine` tag aligned with `rust-toolchain.toml`.
- E2E encryption depends on `matrix-sdk` (`vodozemac` Olm, currently classical until upstream PQ-Olm/MLS); devices/keys must be trusted for encrypted rooms.
