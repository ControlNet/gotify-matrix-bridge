# Manual `encrypted` switch and whoami-based identity (2026-12-20)

## `Room::send` always encrypts in encrypted rooms

With `matrix-sdk` built with `e2e-encryption`, `Room::send` encrypts whenever the
room has `m.room.encryption`, regardless of the bridge's `matrix.encrypted`.
To send plaintext on purpose, `MatrixBridge::send_markdown` sends
`send_message_event::v3::Request` through `Client::send` when `encrypted: false`.
Errors from `Client::send` are `matrix_sdk::HttpError`, which `is_auth_error`
already downcasts, so 401 / `M_UNKNOWN_TOKEN` still mark the token as rejected.

## whoami runs before the store exists

`MatrixBridge::new` calls `GET {homeserver}/_matrix/client/v3/account/whoami`
with a plain `matrix_sdk::reqwest` client (10s timeout) before
`create_store_dir` / `Client::builder()`. A bad token therefore fails fast and
leaves no SQLite store behind.

- Omitted `username` / `deviceID` come from whoami; an explicit `deviceID` is kept
  (existing stores stay valid) and only warns if it differs.
- whoami without `device_id` (appservice-style tokens) falls back to `MGBRIDGE`.
- `matrix_sdk` does not re-export the `http` crate (only `matrix_sdk_base` does),
  so ruma's `IncomingResponse` parsing is not usable without a new dependency;
  the error body is parsed as `StandardErrorBody` instead.

## Mock homeserver notes (tests in `src/matrix.rs`)

- A `tokio::net::TcpListener` answering one request per connection with
  `Connection: close` is enough for `matrix-sdk 0.20`: it needs `/versions`,
  whoami, `/v3/sync`; unknown endpoints (keys upload etc.) can return 404.
- ruma does not percent-encode `!` and `:` in the room ID path segment:
  `/_matrix/client/v3/rooms/!enc:example.com/send/m.room.message/<txn>`.
