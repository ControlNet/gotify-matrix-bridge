# `--verify`, `recoveryKey` and matrix-sdk 0.20 verification (2026-12-22)

## One process owns the Matrix store

`--verify` connects to `verify.sock` beside the config and only acts as a terminal;
the session runs inside the bridge. It opens the store itself only when the socket
is missing or refuses connections. The bridge binds the socket with
`encrypted: false` too, so the client gets the reason instead of a second store owner.

## SDK behaviour that shaped `src/verify.rs`

- Both sides calling `start_sas()` at the same moment can cancel both: `insert_sas`
  cancels any SAS the peer's start just put in the cache. The side that sent the
  request starts at once; the side that accepted waits 3 s for the peer first.
- A second request from the same user cancels the old and the new one
  (`cancelled_by_us()` is true), so the session keeps listening after that.
- `SasVerification::we_started()` of a peer-started SAS repeats who sent the
  *request*. Use `SasState::Started` to decide whether to `accept()`.
- In-room requests from a user whose devices are unknown are dropped silently. The
  session queries the inviter's keys before joining the direct room.
- After `Done`, the signature upload may still be queued for the sync loop. The
  session polls `/keys/query` until the signature is visible before it returns.
- `request_user_identity` (server) decides whether to bootstrap cross-signing. A
  stale local "none" would replace the account's existing keys.
- `Recovery::recover` can fail on the key backup after it has signed the device.
  Check `is_verified_with_cross_signing()` before calling it a failure.

## Tests

`src/verify.rs` has a stateful in-process homeserver (key upload/query/claim,
signatures, to-device, account data, rooms), so real clients verify each other
without a network or new crates.

`tokio`'s `io-std` feature is not enabled; terminal input is read on a std thread.
