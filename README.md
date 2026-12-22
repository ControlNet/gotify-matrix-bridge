# Gotify-Matrix Bridge

<div align="center">
    <img src="https://img.shields.io/github/stars/ControlNet/gotify-matrix-bridge?style=flat-square">
    <img src="https://img.shields.io/github/forks/ControlNet/gotify-matrix-bridge?style=flat-square">
    <a href="https://github.com/ControlNet/gotify-matrix-bridge/issues"><img src="https://img.shields.io/github/issues/ControlNet/gotify-matrix-bridge?style=flat-square"></a>
    <img src="https://img.shields.io/github/license/ControlNet/gotify-matrix-bridge?style=flat-square">
    <a href="https://hub.docker.com/r/controlnet/gotify-matrix-bridge">
        <img src="https://img.shields.io/docker/image-size/controlnet/gotify-matrix-bridge?style=flat-square&logo=docker&label=Docker">
    </a>
</div>

Bridge bot that forwards Gotify notifications to Matrix rooms. Compared with [Ondolin/gotify-matrix-bot](https://github.com/Ondolin/gotify-matrix-bot), it supports multi-stream routing (map app IDs to one or many rooms), optional per-stream templates, and optional end-to-end encryption.

## Quick start
### Docker

```bash
docker run -d -v <data-path>:/data --name gotify-matrix-bridge controlnet/gotify-matrix-bridge   # first run writes /data/config.yaml then exits
```

You may need `docker restart gotify-matrix-bridge` to apply changes of the config file.

### Native

```bash
cargo build --release
cp example.config.yaml config.yaml   # fill Gotify URL/token, Matrix creds, rooms, streams
cargo run --release -- -c config.yaml
```

## Config

See [example.config.yaml](/example.config.yaml) for a full sample.

`username`, `matrixDomain` and `deviceID` are optional. When omitted, they are resolved from `matrix.token` via `/account/whoami`.

Notes: Currently still not in production.

## End-to-end encryption

- `matrix.encrypted: false` (default) always sends plaintext, even into encrypted rooms.
- `matrix.encrypted: true` encrypts messages in encrypted rooms. Plain rooms still receive plaintext.

To clear Element's unverified-device warning (needs `encrypted: true`), either set `matrix.recoveryKey` to the bot account's recovery key, or verify interactively while the container is running:

```bash
docker exec -it gotify-matrix-bridge gotify-matrix-bridge -c config.yaml --verify
docker exec -it gotify-matrix-bridge gotify-matrix-bridge -c config.yaml --verify --user @you:example.com   # sends the request to you
```
