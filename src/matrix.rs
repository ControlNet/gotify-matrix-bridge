use anyhow::Context;
use log::{debug, error, info, warn};
use matrix_sdk::{
    authentication::matrix::MatrixSession,
    config::{RequestConfig, SyncSettings},
    room::Room,
    ruma::{
        api::client::filter::FilterDefinition,
        api::error::{Error as ClientApiError, ErrorKind},
        events::room::message::RoomMessageEventContent,
        OwnedDeviceId, OwnedRoomAliasId, OwnedRoomId, OwnedUserId, RoomOrAliasId,
    },
    store::RoomLoadSettings,
    Client, RoomState, SessionMeta, SessionTokens,
};
use pulldown_cmark::{html, Event, Parser};
use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::config::Config;
use crate::gotify::redact_token;
use crate::health::HealthReporter;

#[derive(Clone)]
pub struct MatrixBridge {
    client: Client,
    alias_cache: Arc<tokio::sync::RwLock<std::collections::HashMap<String, OwnedRoomId>>>,
    encrypted: bool,
    /// Rooms already reported as unencrypted, so the warning shows once per room.
    warned_unencrypted: Arc<Mutex<HashSet<OwnedRoomId>>>,
}

impl MatrixBridge {
    pub async fn new(cfg: &Config) -> anyhow::Result<Self> {
        create_store_dir(&cfg.store_path)
            .with_context(|| format!("creating store path {}", cfg.store_path.display()))?;

        let client = Client::builder()
            .homeserver_url(&cfg.matrix_homeserver)
            .sqlite_store(&cfg.store_path, None)
            .request_config(RequestConfig::new().max_retry_time(std::time::Duration::from_secs(10)))
            .build()
            .await
            .context("build matrix client")?;

        let user_id: OwnedUserId = cfg.user_id().parse().context("parse user id")?;
        let device_id: OwnedDeviceId = cfg.device_id.clone().into();
        let session = MatrixSession {
            meta: SessionMeta { user_id: user_id.clone(), device_id: device_id.clone() },
            tokens: SessionTokens { access_token: cfg.matrix_token.clone(), refresh_token: None },
        };
        client
            .matrix_auth()
            .restore_session(session, RoomLoadSettings::default())
            .await
            .context("restore session")?;
        verify_session(&client, &user_id, &device_id, &cfg.matrix_token).await?;

        Ok(Self {
            client,
            alias_cache: Default::default(),
            encrypted: cfg.encrypted,
            warned_unencrypted: Default::default(),
        })
    }

    pub async fn start_sync(&self, encrypted: bool, health: HealthReporter) -> anyhow::Result<()> {
        if encrypted {
            info!("Starting background sync for encryption support");
            let client = self.client.clone();
            tokio::spawn(async move {
                let filter = FilterDefinition::default().into();
                let mut settings = SyncSettings::default().filter(filter);
                let mut backoff = 2u64;
                loop {
                    match client.sync_once(settings.clone()).await {
                        Ok(response) => {
                            health.mark_matrix_sync_ok();
                            backoff = 2;
                            settings = settings.token(response.next_batch);
                        }
                        Err(err) => {
                            if is_auth_api_error(err.as_client_api_error()) {
                                health.set_matrix_auth_failed(true);
                                error!("Matrix sync rejected the access token: {}", err);
                            } else {
                                warn!("Matrix sync failed: {}", err);
                            }
                            warn!("Retrying Matrix sync in {}s", backoff);
                            tokio::time::sleep(Duration::from_secs(backoff)).await;
                            backoff = (backoff * 2).min(60);
                        }
                    }
                }
            });
        } else {
            let settings = SyncSettings::default().timeout(Duration::from_millis(10_000));
            self.client.sync_once(settings).await?;
            health.mark_matrix_sync_ok();
        }
        Ok(())
    }

    pub async fn prepare_rooms(&self, rooms: &[String]) {
        let mut uniq = std::collections::HashSet::new();
        for r in rooms {
            if !uniq.insert(r.clone()) {
                continue;
            }
            match self.resolve_and_join(r).await {
                Ok(_) => match self.get_joined_room(r).await {
                    Ok(Some(room)) => self.warn_if_unencrypted(&room, r).await,
                    _ => log::warn!("Room {} still not joined after attempt (waiting for invite/permissions?)", r),
                },
                Err(err) => {
                    log::warn!("Room {} unavailable: {}", r, err);
                }
            }
        }
    }

    pub async fn send_markdown(&self, room_ref: &str, text: &str) -> anyhow::Result<()> {
        let room = self
            .get_joined_room(room_ref)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Not joined to room {}", room_ref))?;
        self.warn_if_unencrypted(&room, room_ref).await;

        let html = markdown_to_html(text);
        let content = RoomMessageEventContent::text_html(text, html);
        room.send(content).await?;
        debug!("Sent message to {}", room_ref);
        Ok(())
    }

    /// Delivery is never refused: rooms that predate `encrypted: true` keep working.
    async fn warn_if_unencrypted(&self, room: &Room, room_ref: &str) {
        if !self.encrypted || self.already_warned(room) {
            return;
        }
        let mut state = room.encryption_state();
        if state.is_unknown() {
            state = room.latest_encryption_state().await.unwrap_or(state);
        }
        if state.is_encrypted() {
            return;
        }
        self.warned_unencrypted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(room.room_id().to_owned());
        warn!(
            "matrix.encrypted is true but room {} is not end-to-end encrypted ({:?}); messages to it are sent in plaintext",
            room_ref, state
        );
    }

    fn already_warned(&self, room: &Room) -> bool {
        self.warned_unencrypted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(room.room_id())
    }

    pub async fn room_joined(&self, room_ref: &str) -> anyhow::Result<bool> {
        Ok(self.get_joined_room(room_ref).await?.is_some())
    }

    async fn resolve_and_join(&self, room_input: &str) -> anyhow::Result<()> {
        // If it's a room ID, try directly and join if needed
        if room_input.starts_with('!') {
            let room_id: OwnedRoomId = room_input.parse().context("parse room id")?;
            if let Some(room) = self.client.get_room(room_id.as_ref()) {
                if room.state() == RoomState::Joined {
                    return Ok(());
                }
            }
            // Best-effort join (covers the case where we've been invited)
            if let Err(err) = self.client.join_room_by_id(room_id.as_ref()).await {
                log::error!("Join failed for room {}: {}", room_input, err);
                return Err(err.into());
            }
            return Ok(());
        }

        // If it's an alias, resolve to room ID (cached) then join by ID to keep behavior consistent.
        if room_input.starts_with('#') {
            let alias: OwnedRoomAliasId = room_input.parse().context("parse room alias")?;

            if let Some(cached) = self.alias_cache.read().await.get(alias.as_str()).cloned() {
                if self
                    .client
                    .get_room(cached.as_ref())
                    .map(|r| r.state() == RoomState::Joined)
                    .unwrap_or(false)
                {
                    return Ok(());
                }
            }

            // Resolve alias to room id and candidate servers, then join by id using those servers.
            let resolution = self.client.resolve_room_alias(alias.as_ref()).await?;
            let room_id = resolution.room_id;
            let servers: Vec<matrix_sdk::ruma::OwnedServerName> = resolution.servers.into_iter().collect();

            // Join by room ID with the alias's servers as federation hints, so rooms
            // hosted on another homeserver can be joined.
            let target = <&RoomOrAliasId>::from(&*room_id);
            let room = match self.client.join_room_by_id_or_alias(target, &servers).await {
                Ok(room) => room,
                Err(err) => {
                    log::error!("Join failed for alias {} -> {}: {}", alias, room_id, err);
                    return Err(err.into());
                }
            };

            self.alias_cache
                .write()
                .await
                .insert(alias.to_string(), room.room_id().to_owned());
            return Ok(());
        }

        // Unknown format
        Err(anyhow::anyhow!("Room must be a room ID (!...) or alias (#...)"))
    }

    async fn get_joined_room(
        &self,
        room_input: &str,
    ) -> anyhow::Result<Option<matrix_sdk::room::Room>> {
        if room_input.starts_with('!') {
            let room_id: OwnedRoomId = room_input.parse().context("parse room id")?;
            let room = self.client.get_room(room_id.as_ref());
            return Ok(room.filter(|r| r.state() == RoomState::Joined));
        }

        if room_input.starts_with('#') {
            let alias: OwnedRoomAliasId = room_input.parse().context("parse room alias")?;
            if let Some(cached) = self.alias_cache.read().await.get(alias.as_str()).cloned() {
                let room = self.client.get_room(cached.as_ref());
                return Ok(room.filter(|r| r.state() == RoomState::Joined));
            }
            return Ok(None);
        }

        Err(anyhow::anyhow!("Room must be a room ID (!...) or alias (#...)"))
    }
}

/// Checks the access token belongs to the configured user before anything else runs.
async fn verify_session(
    client: &Client,
    user_id: &OwnedUserId,
    device_id: &OwnedDeviceId,
    token: &str,
) -> anyhow::Result<()> {
    let whoami = client.whoami().await.map_err(|err| {
        let reason = if is_auth_api_error(err.as_client_api_error()) {
            "access token rejected"
        } else {
            "request failed"
        };
        anyhow::anyhow!(
            "verifying Matrix access token (whoami): {}: {}",
            reason,
            redact_token(&err.to_string(), token)
        )
    })?;
    if &whoami.user_id != user_id {
        anyhow::bail!(
            "Matrix access token belongs to {} but the config expects {}",
            whoami.user_id,
            user_id
        );
    }
    if let Some(actual) = whoami.device_id.filter(|d| d != device_id) {
        warn!(
            "Matrix access token belongs to device {} but matrix.deviceID is {}; set deviceID to {} so encryption keys match the token's device",
            actual, device_id, actual
        );
    }
    Ok(())
}

/// Whether `err` (from a Matrix call) means the homeserver no longer accepts the
/// access token. Such failures do not heal by retrying.
pub fn is_auth_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        if let Some(e) = cause.downcast_ref::<matrix_sdk::Error>() {
            is_auth_api_error(e.as_client_api_error())
        } else if let Some(e) = cause.downcast_ref::<matrix_sdk::HttpError>() {
            is_auth_api_error(e.as_client_api_error())
        } else {
            false
        }
    })
}

fn is_auth_api_error(err: Option<&ClientApiError>) -> bool {
    err.is_some_and(|e| {
        e.status_code.as_u16() == 401 || matches!(e.error_kind(), Some(ErrorKind::UnknownToken(_)))
    })
}

fn create_store_dir(path: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    // The store holds the sync state and E2E keys: keep new directories private.
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path)
}

/// Renders notification Markdown. Raw HTML in the input is escaped, not passed
/// through, so a notification cannot inject markup into the Matrix event.
fn markdown_to_html(md: &str) -> String {
    let parser = Parser::new(md).map(|event| match event {
        Event::Html(s) | Event::InlineHtml(s) => Event::Text(s),
        other => other,
    });
    let mut html_out = String::new();
    html::push_html(&mut html_out, parser);
    html_out
}

#[cfg(test)]
mod tests {
    use super::*;
    use matrix_sdk::ruma::api::error::{ErrorBody, StandardErrorBody, UnknownTokenErrorData};

    #[test]
    fn markdown_formatting_still_renders() {
        assert_eq!(
            markdown_to_html("### Title\n\n**bold** and `code`"),
            "<h3>Title</h3>\n<p><strong>bold</strong> and <code>code</code></p>\n"
        );
    }

    #[test]
    fn inline_html_is_escaped() {
        let html = markdown_to_html("hi <img src=x onerror=alert(1)> there");
        assert!(!html.contains("<img"));
        assert!(html.contains("&lt;img src=x onerror=alert(1)&gt;"));
    }

    #[test]
    fn html_blocks_are_escaped() {
        let html = markdown_to_html("<script>alert(1)</script>\n\n<div>x</div>");
        assert!(!html.contains("<script>"));
        assert!(!html.contains("<div>"));
        assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
    }

    fn api_error(status: u16, kind: ErrorKind) -> ClientApiError {
        ClientApiError::new(
            status.try_into().unwrap(),
            ErrorBody::Standard(StandardErrorBody::new(kind, "test".into())),
        )
    }

    #[test]
    fn unknown_token_and_401_are_auth_errors() {
        let unknown = api_error(401, ErrorKind::UnknownToken(UnknownTokenErrorData::new()));
        assert!(is_auth_api_error(Some(&unknown)));
        assert!(is_auth_api_error(Some(&api_error(401, ErrorKind::Unknown))));
    }

    #[test]
    fn other_errors_are_not_auth_errors() {
        assert!(!is_auth_api_error(Some(&api_error(403, ErrorKind::Forbidden))));
        assert!(!is_auth_api_error(None));
        assert!(!is_auth_error(&anyhow::anyhow!("timed out")));
    }

    #[cfg(unix)]
    #[test]
    fn new_store_dir_is_private() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("mgb-store-{}", uuid::Uuid::new_v4()));
        let store = dir.join("nested/store");
        create_store_dir(&store).unwrap();
        let mode = std::fs::metadata(&store).unwrap().permissions().mode() & 0o777;
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(mode, 0o700);
    }
}
