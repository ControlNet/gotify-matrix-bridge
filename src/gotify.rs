use anyhow::Context;
use futures::{SinkExt, StreamExt};
use log::{info, warn};
use serde::Deserialize;
use tokio::time::{sleep, Duration};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::{Bytes, Message};

use crate::config::Config;
use crate::health::HealthReporter;

/// Messages waiting for Matrix delivery; beyond this, new messages are dropped with a warning.
const DISPATCH_QUEUE_SIZE: usize = 100;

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

pub async fn listen<F>(cfg: &Config, mut handler: F, health: HealthReporter) -> anyhow::Result<()>
where
    F: FnMut(GotifyMessage) -> futures::future::BoxFuture<'static, ()> + Send + 'static,
{
    // Deliver messages on a separate task so slow Matrix sends never block PING/PONG handling.
    // One worker keeps messages in order; the bounded queue caps memory if Matrix stalls.
    let (tx, mut rx) = tokio::sync::mpsc::channel::<GotifyMessage>(DISPATCH_QUEUE_SIZE);
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            handler(msg).await;
        }
    });

    let stream_url = format!("{}/stream?token={}", cfg.gotify_url.trim_end_matches('/'), cfg.gotify_token);
    // The API token is a credential: only ever log the URL with it masked.
    let display_url = redact_token(&stream_url, &cfg.gotify_token);
    let mut backoff = 2u64;
    loop {
        info!("Connecting to Gotify at {}", display_url);
        match connect_async(&stream_url).await {
            Ok((ws_stream, _)) => {
                backoff = 2;
                info!("Connected to Gotify stream");
                health.set_gotify_connected(true);

                // Keepalive: send PING periodically and consider the connection dead if the server
                // goes quiet. This lets healthchecks reflect "silent" network drops.
                let (mut write, mut read) = ws_stream.split();
                let mut ping = tokio::time::interval(Duration::from_secs(15));
                ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let mut last_activity = std::time::Instant::now();

                loop {
                    tokio::select! {
                        _ = ping.tick() => {
                            if last_activity.elapsed() > Duration::from_secs(60) {
                                warn!("No Gotify activity for 60s; reconnecting");
                                break;
                            }
                            if let Err(err) = write.send(Message::Ping(Bytes::new())).await {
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
                                            last_activity = std::time::Instant::now();
                                            health.mark_gotify_message();
                                            match serde_json::from_str::<serde_json::Value>(&txt)
                                                .map_err(|e| anyhow::anyhow!(e))
                                                .and_then(GotifyMessage::from_value)
                                            {
                                                Ok(parsed) => {
                                                    if let Err(err) = tx.try_send(parsed) {
                                                        warn!("Dropping gotify message, delivery queue unavailable: {}", err);
                                                    }
                                                }
                                                Err(err) => warn!("Failed to parse gotify message: {}", err),
                                            }
                                        }
                                        Message::Pong(_) => {
                                            last_activity = std::time::Instant::now();
                                            health.mark_gotify_pong();
                                        }
                                        Message::Ping(payload) => {
                                            // Reply to keep the connection healthy with servers/proxies that expect it.
                                            if let Err(err) = write.send(Message::Pong(payload)).await {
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
            }
            Err(err) => {
                warn!(
                    "Failed to connect to Gotify: {}",
                    redact_token(&err.to_string(), &cfg.gotify_token)
                );
                health.set_gotify_connected(false);
            }
        }
        warn!("Disconnected from Gotify, reconnecting in {}s", backoff);
        sleep(Duration::from_secs(backoff)).await;
        backoff = (backoff * 2).min(60);
    }
}

/// Replace every occurrence of `token` in `text` with a fixed marker.
fn redact_token(text: &str, token: &str) -> String {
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
}
