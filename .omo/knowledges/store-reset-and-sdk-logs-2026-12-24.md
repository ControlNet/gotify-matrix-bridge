# Store reset, SDK logs and send-failure recovery (2026-12-24)

## Store of another user or device (matrix-sdk 0.20.1)

- `restore_session` reports the mismatch as `Error::OlmError(OlmError::Store(MismatchedAccount))`,
  not as `Error::CryptoStoreError`. `mismatched_store_owner` accepts both.
- The SDK docs for `MismatchedAccount` have the fields the wrong way round: the code
  puts the stored account in `expected` and the session's account in `got`.
- Dropping a `Client` closes SQLite on a background thread. `Client::pause()` waits for
  the connections, so call it before deleting the files.
- `matrix-sdk-media.sqlite3` is not reset; the bridge does not download media.

## SDK logs

- `tracing` with the `log` feature forwards records to `env_logger` only while no
  `tracing` subscriber is installed.
- Spans without fields are logged under the target `tracing::span`, not under the
  crate's own name, so that target is held at `Warn` too.
- Level precedence: config `debug`, then `RUST_LOG`, then `--log-level`.

## Send failures

Only `encrypted: true` keeps a sync loop running. With `encrypted: false` a transient
streak still ends only with the next successful send.
