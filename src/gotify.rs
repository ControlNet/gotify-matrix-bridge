use anyhow::Context;
use futures::{Sink, SinkExt, StreamExt};
use log::{info, warn};
use serde::Deserialize;
use std::future::Future;
use std::time::Instant;
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout, Duration};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{Bytes, Message};
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

use crate::config::Config;
use crate::health::HealthReporter;

/// Limit for the TCP + TLS + WebSocket handshake.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Limit for a single frame write (ping, pong, close).
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// A connection that lasted this long resets the reconnect backoff.
const STABLE_CONNECTION: Duration = Duration::from_secs(60);

type GotifyStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Debug, Clone, Deserialize)]
pub struct GotifyEnvelope {
    #[serde(default)]
    pub message: Option<GotifyMessageRaw>,
    #[serde(flatten)]
    #[allow(dead_code)]
    pub other: serde_json::Value,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GotifyMessageRaw {
    pub appid: i64,
    pub id: i64,
    pub title: Option<String>,
    pub message: Option<String>,
    pub priority: Option<i64>,
    #[serde(default)]
    pub extras: serde_json::Value,
}

#[derive(Debug, Clone)]
pub struct GotifyMessage {
    pub app_id: i64,
    pub id: i64,
    pub title: Option<String>,
    pub message: Option<String>,
    pub priority: i64,
    #[allow(dead_code)]
    pub extras: serde_json::Value,
    #[allow(dead_code)]
    pub raw: serde_json::Value,
}

impl GotifyMessage {
    fn from_value(val: serde_json::Value) -> anyhow::Result<Self> {
        // handle envelope or bare message
        if let Ok(env) = serde_json::from_value::<GotifyEnvelope>(val.clone()) {
            if let Some(msg) = env.message {
                return GotifyMessage::from_raw(msg, val);
            }
        }
        let raw: GotifyMessageRaw = serde_json::from_value(val.clone())
            .context("parsing gotify message")?;
        GotifyMessage::from_raw(raw, val)
    }

    fn from_raw(raw: GotifyMessageRaw, val: serde_json::Value) -> anyhow::Result<Self> {
        Ok(Self {
            app_id: raw.appid,
            id: raw.id,
            title: raw.title,
            message: raw.message,
            priority: raw.priority.unwrap_or(0),
            extras: raw.extras,
            raw: val,
        })
    }
}

/// Builds the `/stream` upgrade request. The token goes in the `X-Gotify-Key`
/// header, never the URL, so it cannot leak through logged or echoed URLs.
pub(crate) fn stream_request(gotify_url: &str, token: &str) -> anyhow::Result<Request> {
    let url = format!("{}/stream", gotify_url.trim_end_matches('/'));
    let mut request = url
        .as_str()
        .into_client_request()
        .with_context(|| format!("invalid Gotify stream URL {url}"))?;
    let mut key = HeaderValue::from_str(token)
        .map_err(|_| anyhow::anyhow!("gotify.apiToken contains characters not allowed in an HTTP header"))?;
    key.set_sensitive(true);
    request.headers_mut().insert("X-Gotify-Key", key);
    Ok(request)
}

/// Opens the WebSocket, failing if the whole handshake takes longer than `limit`.
async fn connect(request: Request, limit: Duration) -> anyhow::Result<GotifyStream> {
    match timeout(limit, connect_async(request)).await {
        Ok(result) => Ok(result?.0),
        Err(_) => anyhow::bail!("handshake timed out after {}s", limit.as_secs_f32()),
    }
}

async fn send_frame<W>(write: &mut W, frame: Message) -> anyhow::Result<()>
where
    W: Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    timeout(WRITE_TIMEOUT, write.send(frame))
        .await
        .map_err(|_| anyhow::anyhow!("write timed out after {}s", WRITE_TIMEOUT.as_secs()))??;
    Ok(())
}

/// Streams Gotify messages to `on_message` until `shutdown` completes, reconnecting
/// with backoff. `on_message` must not block: it runs on the connection's task.
pub async fn listen<F, S>(
    cfg: &Config,
    mut on_message: F,
    health: HealthReporter,
    shutdown: S,
) -> anyhow::Result<()>
where
    F: FnMut(GotifyMessage),
    S: Future<Output = ()>,
{
    tokio::pin!(shutdown);
    let display_url = format!("{}/stream", cfg.gotify_url.trim_end_matches('/'));
    let mut backoff = 2u64;
    loop {
        let request = stream_request(&cfg.gotify_url, &cfg.gotify_token)?;
        info!("Connecting to Gotify at {}", display_url);
        let connected = tokio::select! {
            res = connect(request, CONNECT_TIMEOUT) => res,
            _ = shutdown.as_mut() => return Ok(()),
        };
        match connected {
            Ok(ws_stream) => {
                info!("Connected to Gotify stream");
                let connected_at = Instant::now();
                health.set_gotify_connected(true);

                // Keepalive: send PING periodically and consider the connection dead if the server
                // goes quiet. This lets healthchecks reflect "silent" network drops.
                let (mut write, mut read) = ws_stream.split();
                let mut ping = tokio::time::interval(Duration::from_secs(15));
                ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let mut last_activity = Instant::now();

                loop {
                    tokio::select! {
                        _ = shutdown.as_mut() => {
                            info!("Closing Gotify stream");
                            if let Err(err) = send_frame(&mut write, Message::Close(None)).await {
                                warn!("Websocket close error: {}", err);
                            }
                            health.set_gotify_connected(false);
                            return Ok(());
                        }
                        _ = ping.tick() => {
                            if last_activity.elapsed() > Duration::from_secs(60) {
                                warn!("No Gotify activity for 60s; reconnecting");
                                break;
                            }
                            if let Err(err) = send_frame(&mut write, Message::Ping(Bytes::new())).await {
                                warn!("Websocket ping error: {}", err);
                                break;
                            }
                        }
                        msg = read.next() => {
                            match msg {
                                Some(Ok(ws_msg)) => {
                                    match ws_msg {
                                        Message::Text(txt) => {
                                            // Any message from the server implies the connection is alive.
                                            last_activity = Instant::now();
                                            health.mark_gotify_message();
                                            match serde_json::from_str::<serde_json::Value>(&txt)
                                                .map_err(|e| anyhow::anyhow!(e))
                                                .and_then(GotifyMessage::from_value)
                                            {
                                                Ok(parsed) => on_message(parsed),
                                                Err(err) => warn!("Failed to parse gotify message: {}", err),
                                            }
                                        }
                                        Message::Pong(_) => {
                                            last_activity = Instant::now();
                                            health.mark_gotify_pong();
                                        }
                                        Message::Ping(payload) => {
                                            // Reply to keep the connection healthy with servers/proxies that expect it.
                                            if let Err(err) = send_frame(&mut write, Message::Pong(payload)).await {
                                                warn!("Websocket pong error: {}", err);
                                                break;
                                            }
                                        }
                                        Message::Close(_) => break,
                                        _ => {}
                                    }
                                }
                                Some(Err(err)) => {
                                    warn!("Websocket read error: {}", err);
                                    break;
                                }
                                None => break,
                            }
                        }
                    }
                }

                health.set_gotify_connected(false);
                // Only a connection that stayed up resets the backoff, so a server
                // that accepts and then drops us right away is not hammered.
                if connected_at.elapsed() >= STABLE_CONNECTION {
                    backoff = 2;
                }
            }
            Err(err) => {
                warn!(
                    "Failed to connect to Gotify: {}",
                    redact_token(&format!("{err:#}"), &cfg.gotify_token)
                );
                health.set_gotify_connected(false);
            }
        }
        warn!("Disconnected from Gotify, reconnecting in {}s", backoff);
        tokio::select! {
            _ = sleep(Duration::from_secs(backoff)) => {}
            _ = shutdown.as_mut() => return Ok(()),
        }
        backoff = (backoff * 2).min(60);
    }
}

/// Replace every occurrence of `token` in `text` with a fixed marker.
pub(crate) fn redact_token(text: &str, token: &str) -> String {
    if token.is_empty() {
        return text.to_owned();
    }
    text.replace(token, "<redacted>")
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "AbC.secret-Token_123";

    #[test]
    fn redact_token_masks_stream_url() {
        let url = format!("wss://gotify.example.com/stream?token={TOKEN}");
        let redacted = redact_token(&url, TOKEN);
        assert!(!redacted.contains(TOKEN));
        assert_eq!(redacted, "wss://gotify.example.com/stream?token=<redacted>");
    }

    #[test]
    fn redact_token_masks_every_occurrence_in_errors() {
        let error = format!("URL error: wss://h/stream?token={TOKEN} (retrying {TOKEN})");
        let redacted = redact_token(&error, TOKEN);
        assert!(!redacted.contains(TOKEN));
        assert_eq!(redacted.matches("<redacted>").count(), 2);
    }

    #[test]
    fn redact_token_leaves_text_alone_for_empty_token() {
        assert_eq!(redact_token("wss://h/stream?token=", ""), "wss://h/stream?token=");
    }

    #[test]
    fn from_value_parses_enveloped_message() {
        let val = serde_json::json!({
            "type": "message",
            "message": {"appid": 3, "id": 42, "title": "T", "message": "body", "priority": 5}
        });
        let msg = GotifyMessage::from_value(val.clone()).unwrap();
        assert_eq!(msg.app_id, 3);
        assert_eq!(msg.id, 42);
        assert_eq!(msg.title.as_deref(), Some("T"));
        assert_eq!(msg.message.as_deref(), Some("body"));
        assert_eq!(msg.priority, 5);
        assert_eq!(msg.raw, val);
    }

    #[test]
    fn from_value_parses_bare_message() {
        // Gotify's /stream sends bare messages whose "message" field is a string.
        let val = serde_json::json!({
            "appid": 7,
            "id": 9,
            "title": "Hello",
            "message": "world",
            "extras": {"client::display": {"contentType": "text/markdown"}}
        });
        let msg = GotifyMessage::from_value(val).unwrap();
        assert_eq!(msg.app_id, 7);
        assert_eq!(msg.id, 9);
        assert_eq!(msg.message.as_deref(), Some("world"));
        assert_eq!(msg.priority, 0);
        assert_eq!(msg.extras["client::display"]["contentType"], "text/markdown");
    }

    #[test]
    fn from_value_rejects_invalid_payload() {
        assert!(GotifyMessage::from_value(serde_json::json!({"foo": 1})).is_err());
    }

    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::handshake::server::{Request as ServerRequest, Response};

    /// Accepts one WebSocket upgrade and returns the request's path+query and
    /// its `X-Gotify-Key` header.
    async fn capture_upgrade(listener: TcpListener) -> (String, Option<String>) {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut seen = None;
        let ws = tokio_tungstenite::accept_hdr_async(tcp, |req: &ServerRequest, resp: Response| {
            let key = req
                .headers()
                .get("X-Gotify-Key")
                .map(|v| v.to_str().unwrap().to_owned());
            seen = Some((req.uri().to_string(), key));
            Ok(resp)
        })
        .await
        .unwrap();
        drop(ws);
        seen.unwrap()
    }

    #[test]
    fn stream_request_keeps_token_out_of_url() {
        let request = stream_request("wss://gotify.example.com/", TOKEN).unwrap();
        assert_eq!(request.uri().to_string(), "wss://gotify.example.com/stream");
        assert_eq!(request.headers()["X-Gotify-Key"], TOKEN);
        assert!(request.headers()["X-Gotify-Key"].is_sensitive());
    }

    #[test]
    fn stream_request_rejects_header_unsafe_token() {
        let err = stream_request("wss://h", "bad\ntoken").unwrap_err();
        assert!(!format!("{err:#}").contains("bad"));
    }

    #[tokio::test]
    async fn handshake_sends_key_header_and_no_query_token() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(capture_upgrade(listener));

        let request = stream_request(&format!("ws://{addr}"), TOKEN).unwrap();
        connect(request, Duration::from_secs(5)).await.unwrap();

        let (uri, key) = server.await.unwrap();
        assert_eq!(uri, "/stream");
        assert!(!uri.contains("token"));
        assert_eq!(key.as_deref(), Some(TOKEN));
    }

    #[tokio::test]
    async fn handshake_times_out_when_server_never_answers() {
        // Accepts TCP but never completes the WebSocket upgrade.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            sleep(Duration::from_secs(10)).await;
            drop(tcp);
        });

        let request = stream_request(&format!("ws://{addr}"), TOKEN).unwrap();
        let started = Instant::now();
        let err = connect(request, Duration::from_millis(200)).await.unwrap_err();
        assert!(err.to_string().contains("timed out"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(2));
        server.abort();
    }

    fn test_config(gotify_url: String) -> Config {
        Config {
            gotify_url,
            gotify_token: TOKEN.into(),
            matrix_homeserver: "https://matrix.example.com".into(),
            matrix_domain: None,
            matrix_user_id: Some("@bot:example.com".into()),
            matrix_token: "t".into(),
            matrix_room: Some("!room:example.com".into()),
            encrypted: false,
            device_id: None,
            recovery_key: None,
            store_path: "store".into(),
            streams: Vec::new(),
            debug: false,
            template_path: "t.md".into(),
        }
    }

    #[tokio::test]
    async fn listen_delivers_messages_and_closes_on_shutdown() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // The server sends one message, then reports whether the client sent a Close frame.
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let body = r#"{"appid": 1, "id": 7, "title": "T", "message": "m"}"#;
            ws.send(Message::text(body)).await.unwrap();
            while let Some(Ok(frame)) = ws.next().await {
                if frame.is_close() {
                    return true;
                }
            }
            false
        });

        let health = HealthReporter::new("unused/config.yaml");
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let mut stop_tx = Some(stop_tx);
        let mut received = Vec::new();
        timeout(
            Duration::from_secs(5),
            listen(
                &test_config(format!("ws://{addr}")),
                |msg| {
                    received.push(msg.id);
                    if let Some(tx) = stop_tx.take() {
                        tx.send(()).unwrap();
                    }
                },
                health,
                async {
                    stop_rx.await.ok();
                },
            ),
        )
        .await
        .expect("listen should stop on shutdown")
        .unwrap();

        assert_eq!(received, [7]);
        assert!(server.await.unwrap(), "client should send a Close frame");
    }
}
