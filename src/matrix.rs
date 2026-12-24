use anyhow::Context;
use log::{debug, error, info, warn};
use matrix_sdk::{
    authentication::matrix::MatrixSession,
    config::{RequestConfig, SyncSettings},
    encryption::{
        identities::ManualVerifyError,
        recovery::RecoveryError,
        secret_storage::{ImportError, SecretStorageError},
        CryptoStoreError, OlmError,
    },
    room::Room,
    reqwest::StatusCode,
    ruma::{
        api::client::filter::FilterDefinition,
        api::client::message::send_message_event,
        api::error::{Error as ClientApiError, ErrorBody, ErrorKind, StandardErrorBody},
        events::room::message::RoomMessageEventContent,
        OwnedDeviceId, OwnedRoomAliasId, OwnedRoomId, OwnedUserId, RoomOrAliasId, TransactionId,
    },
    store::RoomLoadSettings,
    Client, HttpError, RoomState, SessionMeta, SessionTokens,
};
use pulldown_cmark::{html, Event, Parser};
use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::{sync::watch, task::JoinHandle};

use crate::config::Config;
use crate::gotify::redact_token;
use crate::health::HealthReporter;

/// Device ID used when neither the config nor the homeserver names one.
const FALLBACK_DEVICE_ID: &str = "MGBRIDGE";

#[derive(Clone)]
pub struct MatrixBridge {
    client: Client,
    alias_cache: Arc<tokio::sync::RwLock<std::collections::HashMap<String, OwnedRoomId>>>,
    encrypted: bool,
    /// Rooms already reported as unencrypted, so the warning shows once per room.
    warned_unencrypted: Arc<Mutex<HashSet<OwnedRoomId>>>,
    /// Turns true once a sync succeeded, i.e. the device keys are uploaded.
    synced: Arc<watch::Sender<bool>>,
}

impl MatrixBridge {
    pub async fn new(cfg: &Config) -> anyhow::Result<Self> {
        // Ask the homeserver whose token this is before touching the store, so a
        // bad token fails fast and leaves no store behind.
        let whoami = fetch_whoami(&cfg.matrix_homeserver, &cfg.matrix_token).await?;
        let (user_id, device_id) = resolve_identity(cfg, whoami)?;

        create_store_dir(&cfg.store_path)
            .with_context(|| format!("creating store path {}", cfg.store_path.display()))?;

        let session = MatrixSession {
            meta: SessionMeta { user_id, device_id },
            tokens: SessionTokens { access_token: cfg.matrix_token.clone(), refresh_token: None },
        };
        let mut client = build_client(cfg).await?;
        let mut restored = restore_session(&client, &session).await;
        if let Some((old_user, old_device)) = restored.as_ref().err().and_then(mismatched_store_owner) {
            warn!(
                "The Matrix store {} belongs to {} device {}, but the access token is for {} device {}; resetting the local Matrix store",
                cfg.store_path.display(), old_user, old_device, session.meta.user_id, session.meta.device_id
            );
            // Dropping the client only closes SQLite in the background; pause() waits.
            client.pause().await.context("closing the old Matrix store")?;
            drop(client);
            remove_store_files(&cfg.store_path)
                .with_context(|| format!("resetting Matrix store {}", cfg.store_path.display()))?;
            client = build_client(cfg).await?;
            restored = restore_session(&client, &session).await;
        }
        restored.context("restore session")?;

        Ok(Self {
            client,
            alias_cache: Default::default(),
            encrypted: cfg.encrypted,
            warned_unencrypted: Default::default(),
            synced: Arc::new(watch::Sender::new(false)),
        })
    }

    pub(crate) fn client(&self) -> &Client {
        &self.client
    }

    pub(crate) fn is_encrypted(&self) -> bool {
        self.encrypted
    }

    /// Completes once this process has synced with the homeserver at least once.
    pub(crate) async fn wait_for_first_sync(&self) {
        let _ = self.synced.subscribe().wait_for(|synced| *synced).await;
    }

    pub async fn start_sync(
        &self,
        encrypted: bool,
        health: HealthReporter,
        recovery_key: Option<String>,
    ) -> anyhow::Result<()> {
        if encrypted {
            info!("Starting background sync for encryption support");
            self.spawn_sync_loop(health, recovery_key);
        } else {
            if recovery_key.is_some() {
                warn!("matrix.recoveryKey is ignored because matrix.encrypted is false");
            }
            let settings = SyncSettings::default().timeout(Duration::from_millis(10_000));
            self.client.sync_once(settings).await?;
            self.synced.send_replace(true);
            health.mark_matrix_sync_ok();
        }
        Ok(())
    }

    /// Syncs until the returned task is aborted. With a `recovery_key`, signs this
    /// device after the first successful sync, retrying only transient failures.
    pub(crate) fn spawn_sync_loop(
        &self,
        health: HealthReporter,
        mut recovery_key: Option<String>,
    ) -> JoinHandle<()> {
        let client = self.client.clone();
        let synced = self.synced.clone();
        tokio::spawn(async move {
            let filter = FilterDefinition::default().into();
            let mut settings = SyncSettings::default().filter(filter);
            let mut backoff = 2u64;
            loop {
                match client.sync_once(settings.clone()).await {
                    Ok(response) => {
                        health.mark_matrix_sync_ok();
                        synced.send_replace(true);
                        backoff = 2;
                        settings = settings.token(response.next_batch);
                        if let Some(key) = &recovery_key {
                            if startup_recovery_finished(&client, key).await {
                                recovery_key = None;
                            }
                        }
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
        })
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
        if self.encrypted {
            room.send(content).await?;
        } else {
            // Room::send encrypts in encrypted rooms whenever the SDK has E2EE
            // support; sending the event directly keeps it plaintext.
            let request = send_message_event::v3::Request::new(
                room.room_id().to_owned(),
                TransactionId::new(),
                &content,
            )?;
            self.client.send(request).await?;
        }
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

async fn build_client(cfg: &Config) -> anyhow::Result<Client> {
    Client::builder()
        .homeserver_url(&cfg.matrix_homeserver)
        .sqlite_store(&cfg.store_path, None)
        .request_config(RequestConfig::new().max_retry_time(Duration::from_secs(10)))
        .build()
        .await
        .context("build matrix client")
}

async fn restore_session(client: &Client, session: &MatrixSession) -> matrix_sdk::Result<()> {
    client.matrix_auth().restore_session(session.clone(), RoomLoadSettings::default()).await
}

/// The user and device the store was created for, if `err` says they differ from
/// the session's.
fn mismatched_store_owner(err: &matrix_sdk::Error) -> Option<(OwnedUserId, OwnedDeviceId)> {
    let store_err = match err {
        matrix_sdk::Error::CryptoStoreError(e) => &**e,
        // What restore_session returns in matrix-sdk 0.20.
        matrix_sdk::Error::OlmError(e) => match &**e {
            OlmError::Store(e) => e,
            _ => return None,
        },
        _ => return None,
    };
    match store_err {
        // The SDK docs say `got` was loaded from the store, but its code puts the
        // stored account in `expected` and the session's in `got`.
        CryptoStoreError::MismatchedAccount { expected, .. } => Some(expected.clone()),
        _ => None,
    }
}

/// Deletes the SDK's state, crypto and event cache databases, and nothing else.
fn remove_store_files(store: &Path) -> std::io::Result<()> {
    for db in ["matrix-sdk-state.sqlite3", "matrix-sdk-crypto.sqlite3", "matrix-sdk-event-cache.sqlite3"] {
        for suffix in ["", "-wal", "-shm", "-journal"] {
            match std::fs::remove_file(store.join(format!("{db}{suffix}"))) {
                Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err),
                _ => {}
            }
        }
    }
    Ok(())
}

/// Whether this device is signed by the account's (locally trusted) cross-signing keys.
pub(crate) async fn own_device_verified(client: &Client) -> anyhow::Result<bool> {
    let device = client.encryption().get_own_device().await.context("reading own device")?;
    Ok(device.is_some_and(|d| d.is_verified_with_cross_signing()))
}

/// Why a recovery key could not sign this device. `message` holds no secrets.
#[derive(Debug)]
pub(crate) struct RecoveryFailure {
    pub message: String,
    /// The homeserver was unreachable or overloaded, so trying again may work.
    pub transient: bool,
}

/// Fetches the cross-signing keys from the account's secret storage with
/// `recovery_key` and signs this device with them.
pub(crate) async fn recover_and_sign(client: &Client, recovery_key: &str) -> Result<(), RecoveryFailure> {
    let result = client.encryption().recovery().recover(recovery_key).await;
    let token = client.access_token().unwrap_or_default();
    let redact = |text: String| redact_token(&redact_recovery_key(&text, recovery_key), &token);
    let verified = own_device_verified(client)
        .await
        .map_err(|e| RecoveryFailure { message: redact(format!("{e:#}")), transient: false })?;
    match result {
        Ok(()) if verified => Ok(()),
        Ok(()) => Err(RecoveryFailure {
            message: "the account's secret storage holds no usable cross-signing keys".into(),
            transient: false,
        }),
        Err(err) if verified => {
            // The device is signed; only the later message-key backup step failed.
            warn!("Key backup not restored from the recovery key: {}", redact(err.to_string()));
            Ok(())
        }
        Err(err) => Err(RecoveryFailure {
            message: redact(err.to_string()),
            transient: is_transient_recovery_error(&err),
        }),
    }
}

/// Masks a recovery key, in the grouped form it was given in or without spaces.
pub(crate) fn redact_recovery_key(text: &str, key: &str) -> String {
    let compact: String = key.split_whitespace().collect();
    redact_token(&redact_token(text, key.trim()), &compact)
}

/// One startup recovery attempt; true when no further attempt is needed.
async fn startup_recovery_finished(client: &Client, recovery_key: &str) -> bool {
    match own_device_verified(client).await {
        Ok(true) => {
            info!("This Matrix device is already verified; matrix.recoveryKey is not needed");
            return true;
        }
        Ok(false) => {}
        Err(err) => warn!("Could not check this device's verification: {err:#}"),
    }
    match recover_and_sign(client, recovery_key).await {
        Ok(()) => {
            info!("Signed this Matrix device with the account's cross-signing keys");
            true
        }
        Err(failure) if failure.transient => {
            warn!("Matrix recovery failed, retrying after the next sync: {}", failure.message);
            false
        }
        Err(failure) => {
            error!("matrix.recoveryKey could not verify this device: {}", failure.message);
            true
        }
    }
}

fn is_transient_recovery_error(err: &RecoveryError) -> bool {
    match err {
        RecoveryError::Sdk(e)
        | RecoveryError::SecretStorage(
            SecretStorageError::Sdk(e)
            | SecretStorageError::ImportError { error: ImportError::Sdk(e), .. },
        ) => matches!(e, matrix_sdk::Error::Http(e) if is_transient_http_error(e)),
        RecoveryError::SecretStorage(SecretStorageError::Verification(ManualVerifyError::Http(e))) => {
            is_transient_http_error(e)
        }
        _ => false,
    }
}

fn is_transient_http_error(err: &HttpError) -> bool {
    match err.as_client_api_error() {
        Some(e) => e.status_code.is_server_error() || e.status_code == StatusCode::TOO_MANY_REQUESTS,
        None => matches!(err, HttpError::Reqwest(_)),
    }
}

/// The account behind an access token, as `GET /account/whoami` reports it.
#[derive(Debug, serde::Deserialize)]
struct WhoAmI {
    user_id: OwnedUserId,
    device_id: Option<OwnedDeviceId>,
}

/// `{homeserver}/_matrix/client/v3/account/whoami`, keeping any path prefix the
/// homeserver URL has (e.g. `https://host/matrix/` behind a reverse proxy).
fn whoami_url(homeserver: &str) -> anyhow::Result<url::Url> {
    let mut url = url::Url::parse(homeserver)
        .with_context(|| format!("invalid matrix.homeserverURL {homeserver:?}"))?;
    let path = format!("{}/_matrix/client/v3/account/whoami", url.path().trim_end_matches('/'));
    url.set_path(&path);
    Ok(url)
}

/// Asks the homeserver which user and device the access token belongs to.
/// Uses a plain HTTP client, so nothing is written to the Matrix store.
async fn fetch_whoami(homeserver: &str, token: &str) -> anyhow::Result<WhoAmI> {
    let fail = |reason: &str, detail: String| {
        anyhow::anyhow!(
            "verifying Matrix access token (whoami): {}: {}",
            reason,
            redact_token(&detail, token)
        )
    };
    let url = whoami_url(homeserver)?;
    let http = matrix_sdk::reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .context("build whoami HTTP client")?;
    let response = http
        .get(url)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|e| fail("request failed", format!("{:#}", anyhow::Error::from(e))))?;
    let status = response.status();
    let body = response
        .bytes()
        .await
        .map_err(|e| fail("request failed", format!("{:#}", anyhow::Error::from(e))))?;

    if !status.is_success() {
        let api_error = serde_json::from_slice::<StandardErrorBody>(&body)
            .ok()
            .map(|b| ClientApiError::new(status, ErrorBody::Standard(b)));
        let reason = if status == StatusCode::UNAUTHORIZED || is_auth_api_error(api_error.as_ref()) {
            "access token rejected"
        } else {
            "request failed"
        };
        let detail = match api_error {
            Some(err) => err.to_string(),
            None => format!("HTTP {status}: {}", String::from_utf8_lossy(&body)),
        };
        return Err(fail(reason, detail));
    }
    serde_json::from_slice(&body).map_err(|e| fail("unexpected response", e.to_string()))
}

/// Picks the session's user and device: configured values win, and the token's
/// own (from `whoami`) fill in whatever the config leaves out.
fn resolve_identity(cfg: &Config, whoami: WhoAmI) -> anyhow::Result<(OwnedUserId, OwnedDeviceId)> {
    let user_id = match (&cfg.matrix_user_id, &cfg.matrix_domain) {
        (Some(expected), _) => {
            let expected: OwnedUserId = expected.parse().with_context(|| {
                format!("invalid Matrix user ID {expected:?} from matrix.username/matrixDomain")
            })?;
            if whoami.user_id != expected {
                anyhow::bail!(
                    "Matrix access token belongs to {} but the config expects {}",
                    whoami.user_id,
                    expected
                );
            }
            expected
        }
        (None, Some(domain)) => {
            if whoami.user_id.server_name().as_str() != domain {
                anyhow::bail!(
                    "Matrix access token belongs to {} but matrix.matrixDomain is {}",
                    whoami.user_id,
                    domain
                );
            }
            info!("Using Matrix user {} from the access token", whoami.user_id);
            whoami.user_id
        }
        (None, None) => {
            info!("Using Matrix user {} from the access token", whoami.user_id);
            whoami.user_id
        }
    };

    let device_id = match (&cfg.device_id, whoami.device_id) {
        (Some(configured), actual) => {
            let configured = OwnedDeviceId::from(configured.as_str());
            if let Some(actual) = actual.filter(|d| d != &configured) {
                warn!(
                    "Matrix access token belongs to device {} but matrix.deviceID is {}; set deviceID to {} so encryption keys match the token's device",
                    actual, configured, actual
                );
            }
            configured
        }
        (None, Some(actual)) => {
            info!("Using Matrix device {} from the access token", actual);
            actual
        }
        (None, None) => {
            if cfg.encrypted {
                warn!(
                    "The homeserver reported no device for the access token; using {}. Set matrix.deviceID to the token's device so encryption keys match",
                    FALLBACK_DEVICE_ID
                );
            }
            OwnedDeviceId::from(FALLBACK_DEVICE_ID)
        }
    };
    Ok((user_id, device_id))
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

/// Whether `err` (from a Matrix send) is an outage or rate limit that heals by itself.
pub fn is_transient_send_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        if let Some(matrix_sdk::Error::Http(e)) = cause.downcast_ref::<matrix_sdk::Error>() {
            is_transient_http_error(e)
        } else {
            cause.downcast_ref::<HttpError>().is_some_and(is_transient_http_error)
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
pub(crate) mod tests {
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

    pub(crate) fn http_error(status: u16) -> HttpError {
        use matrix_sdk::ruma::api::{client::uiaa::UiaaResponse, error::FromHttpResponseError};
        let error = UiaaResponse::MatrixError(api_error(status, ErrorKind::Unknown));
        HttpError::Api(Box::new(FromHttpResponseError::Server(error)))
    }

    #[test]
    fn only_server_side_recovery_failures_are_transient() {
        for (status, transient) in [(500, true), (502, true), (429, true), (401, false), (403, false)] {
            let sdk = || matrix_sdk::Error::from(http_error(status));
            for err in [
                RecoveryError::Sdk(sdk()),
                RecoveryError::SecretStorage(SecretStorageError::Sdk(sdk())),
                RecoveryError::SecretStorage(SecretStorageError::ImportError {
                    name: "m.cross_signing.master".into(),
                    error: ImportError::Sdk(sdk()),
                }),
                RecoveryError::SecretStorage(ManualVerifyError::Http(http_error(status)).into()),
            ] {
                assert_eq!(is_transient_recovery_error(&err), transient, "{status}: {err:?}");
            }
        }
        let no_storage = SecretStorageError::MissingKeyInfo { key_id: None };
        assert!(!is_transient_recovery_error(&RecoveryError::SecretStorage(no_storage)));
    }

    #[test]
    fn only_outages_and_rate_limits_are_transient_send_errors() {
        for (status, transient) in
            [(500, true), (502, true), (522, true), (429, true), (401, false), (403, false), (404, false)]
        {
            let direct = anyhow::Error::from(http_error(status));
            assert_eq!(is_transient_send_error(&direct), transient, "{status}");
            let wrapped = anyhow::Error::from(matrix_sdk::Error::from(http_error(status))).context("send");
            assert_eq!(is_transient_send_error(&wrapped), transient, "{status}");
        }
        assert!(!is_transient_send_error(&anyhow::anyhow!("Not joined to room !a:x")));
    }

    #[tokio::test]
    async fn refused_connection_is_a_transient_send_error() {
        // Bind and release a port so that nothing listens on it.
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let err = matrix_sdk::reqwest::get(format!("http://127.0.0.1:{port}")).await.unwrap_err();
        assert!(is_transient_send_error(&HttpError::Reqwest(err).into()));
    }

    #[test]
    fn recovery_key_is_redacted_with_and_without_spaces() {
        let key = " EsTj 3yST y93F ";
        let text = redact_recovery_key("bad key EsTj 3yST y93F (EsTj3ySTy93F)", key);
        assert_eq!(text, "bad key <redacted> (<redacted>)");
        assert_eq!(redact_recovery_key("unchanged", ""), "unchanged");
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

    #[test]
    fn whoami_url_handles_trailing_slashes_and_path_prefixes() {
        for (homeserver, expected) in [
            ("https://matrix.example.com", "https://matrix.example.com/_matrix/client/v3/account/whoami"),
            ("https://matrix.example.com/", "https://matrix.example.com/_matrix/client/v3/account/whoami"),
            ("http://localhost:8008//", "http://localhost:8008/_matrix/client/v3/account/whoami"),
            ("https://example.com/matrix", "https://example.com/matrix/_matrix/client/v3/account/whoami"),
            ("https://example.com/matrix/", "https://example.com/matrix/_matrix/client/v3/account/whoami"),
        ] {
            assert_eq!(whoami_url(homeserver).unwrap().as_str(), expected, "{homeserver}");
        }
        assert!(whoami_url("not a url").is_err());
    }

    // --- Mock homeserver -------------------------------------------------

    pub(crate) const TOKEN: &str = "syt_secret_access_token";
    const ROOM_ID: &str = "!enc:example.com";

    #[derive(Debug, Clone)]
    pub(crate) struct MockRequest {
        pub(crate) method: String,
        pub(crate) path: String,
        pub(crate) query: String,
        pub(crate) authorization: Option<String>,
        pub(crate) body: String,
    }

    type Handler = dyn Fn(&MockRequest) -> (u16, serde_json::Value) + Send + Sync;

    /// A plain-HTTP homeserver on 127.0.0.1 that records every request and
    /// answers through `handler`, one request per connection.
    pub(crate) struct MockHomeserver {
        pub(crate) url: String,
        requests: Arc<Mutex<Vec<MockRequest>>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl MockHomeserver {
        pub(crate) async fn start(
            handler: impl Fn(&MockRequest) -> (u16, serde_json::Value) + Send + Sync + 'static,
        ) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let requests: Arc<Mutex<Vec<MockRequest>>> = Default::default();
            let handler: Arc<Handler> = Arc::new(handler);
            let recorded = requests.clone();
            let task = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else { return };
                    let (recorded, handler) = (recorded.clone(), handler.clone());
                    tokio::spawn(async move {
                        let _ = serve(stream, recorded, handler).await;
                    });
                }
            });
            Self { url, requests, task }
        }

        pub(crate) fn requests(&self) -> Vec<MockRequest> {
            self.requests.lock().unwrap().clone()
        }

        pub(crate) fn requests_to(&self, path: &str) -> Vec<MockRequest> {
            self.requests().into_iter().filter(|r| r.path == path).collect()
        }
    }

    impl Drop for MockHomeserver {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn serve(
        mut stream: tokio::net::TcpStream,
        recorded: Arc<Mutex<Vec<MockRequest>>>,
        handler: Arc<Handler>,
    ) -> std::io::Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end = loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                return Ok(());
            }
            buf.extend_from_slice(&chunk[..n]);
        };
        let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let mut lines = head.lines();
        let mut request_line = lines.next().unwrap_or_default().split_whitespace();
        let method = request_line.next().unwrap_or_default().to_owned();
        let target = request_line.next().unwrap_or_default();
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let (path, query) = (path.to_owned(), query.to_owned());
        let mut content_length = 0;
        let mut authorization = None;
        for line in lines {
            if let Some((name, value)) = line.split_once(':') {
                match name.trim().to_ascii_lowercase().as_str() {
                    "content-length" => content_length = value.trim().parse().unwrap_or(0),
                    "authorization" => authorization = Some(value.trim().to_owned()),
                    _ => {}
                }
            }
        }
        while buf.len() < header_end + content_length {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        let body = String::from_utf8_lossy(&buf[header_end..]).into_owned();
        let request = MockRequest { method, path, query, authorization, body };
        if path_is_sync(&request.path) {
            // Answers are immediate; keep a sync loop from spinning.
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (status, json) = handler(&request);
        recorded.lock().unwrap().push(request);
        let json = json.to_string();
        let response = format!(
            "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json}",
            json.len()
        );
        stream.write_all(response.as_bytes()).await?;
        stream.shutdown().await
    }

    fn path_is_sync(path: &str) -> bool {
        path.ends_with("/v3/sync")
    }

    pub(crate) fn not_found() -> (u16, serde_json::Value) {
        (404, serde_json::json!({"errcode": "M_UNRECOGNIZED", "error": "Unrecognized request"}))
    }

    pub(crate) fn whoami_ok(user: &str, device: Option<&str>) -> (u16, serde_json::Value) {
        let mut body = serde_json::json!({"user_id": user});
        if let Some(device) = device {
            body["device_id"] = device.into();
        }
        (200, body)
    }

    /// One `/sync` response in which the bot has joined an encrypted room.
    fn encrypted_room_sync() -> serde_json::Value {
        let state = |kind: &str, key: &str, content: serde_json::Value, n: u32| {
            serde_json::json!({
                "type": kind, "state_key": key, "content": content,
                "sender": "@bot:example.com", "event_id": format!("$state{n}"),
                "origin_server_ts": 1_700_000_000_000u64 + n as u64,
            })
        };
        serde_json::json!({
            "next_batch": "s1",
            "rooms": {"join": {ROOM_ID: {
                "state": {"events": [
                    state("m.room.create", "", serde_json::json!({"room_version": "11"}), 1),
                    state("m.room.member", "@bot:example.com", serde_json::json!({"membership": "join"}), 2),
                    state("m.room.encryption", "", serde_json::json!({"algorithm": "m.megolm.v1.aes-sha2"}), 3),
                ]},
                "timeline": {"events": [], "limited": false},
            }}},
        })
    }

    /// Store directory under the system temp dir, removed on drop.
    pub(crate) struct TempStore(pub(crate) std::path::PathBuf);

    impl TempStore {
        pub(crate) fn new() -> Self {
            Self(std::env::temp_dir().join(format!("mgb-matrix-{}", uuid::Uuid::new_v4())))
        }
    }

    impl Drop for TempStore {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    pub(crate) fn test_config(homeserver: &str, store: &TempStore) -> Config {
        Config {
            gotify_url: "wss://gotify.example.com".into(),
            gotify_token: "gotify".into(),
            matrix_homeserver: homeserver.into(),
            matrix_domain: None,
            matrix_user_id: None,
            matrix_token: TOKEN.into(),
            matrix_room: Some(ROOM_ID.into()),
            encrypted: false,
            device_id: None,
            recovery_key: None,
            store_path: store.0.join("store"),
            streams: Vec::new(),
            debug: false,
            template_path: "t.md".into(),
        }
    }

    pub(crate) const WHOAMI_PATH: &str = "/_matrix/client/v3/account/whoami";

    /// A homeserver for `@bot:example.com` on device `TOKENDEV` with one encrypted room.
    async fn homeserver_with_encrypted_room(send_status: u16) -> MockHomeserver {
        MockHomeserver::start(move |req| match req.path.as_str() {
            WHOAMI_PATH => whoami_ok("@bot:example.com", Some("TOKENDEV")),
            "/_matrix/client/versions" => {
                (200, serde_json::json!({"versions": ["v1.1", "v1.5", "v1.11"]}))
            }
            "/_matrix/client/v3/sync" => (200, encrypted_room_sync()),
            p if req.method == "PUT" && p.contains("/send/") => match send_status {
                200 => (200, serde_json::json!({"event_id": "$sent"})),
                status => (
                    status,
                    serde_json::json!({"errcode": "M_UNKNOWN_TOKEN", "error": "Invalid access token"}),
                ),
            },
            _ => not_found(),
        })
        .await
    }

    async fn synced_bridge(cfg: &Config) -> MatrixBridge {
        let bridge = MatrixBridge::new(cfg).await.unwrap();
        bridge.client.sync_once(SyncSettings::default()).await.unwrap();
        let room = bridge.get_joined_room(ROOM_ID).await.unwrap().expect("joined room");
        assert!(room.encryption_state().is_encrypted(), "test room must be encrypted");
        bridge
    }

    #[tokio::test]
    async fn unencrypted_mode_sends_plaintext_into_encrypted_room() {
        let server = homeserver_with_encrypted_room(200).await;
        let store = TempStore::new();
        let bridge = synced_bridge(&test_config(&server.url, &store)).await;

        bridge.send_markdown(ROOM_ID, "**hello** world").await.unwrap();

        let sends: Vec<_> = server.requests().into_iter().filter(|r| r.method == "PUT").collect();
        assert_eq!(sends.len(), 1, "{sends:?}");
        let send = &sends[0];
        assert!(
            send.path.starts_with("/_matrix/client/v3/rooms/!enc:example.com/send/m.room.message/"),
            "{}",
            send.path
        );
        assert_eq!(send.authorization.as_deref(), Some(format!("Bearer {TOKEN}").as_str()));
        let body: serde_json::Value = serde_json::from_str(&send.body).unwrap();
        assert_eq!(body["msgtype"], "m.text");
        assert_eq!(body["body"], "**hello** world");
        assert_eq!(body["format"], "org.matrix.custom.html");
        assert_eq!(body["formatted_body"], "<p><strong>hello</strong> world</p>\n");
        assert!(body.get("ciphertext").is_none());
        assert!(
            server.requests().iter().all(|r| !r.path.contains("m.room.encrypted")),
            "nothing may be sent encrypted"
        );
    }

    #[tokio::test]
    async fn rejected_token_on_plaintext_send_is_an_auth_error() {
        let server = homeserver_with_encrypted_room(401).await;
        let store = TempStore::new();
        let bridge = synced_bridge(&test_config(&server.url, &store)).await;

        let err = bridge.send_markdown(ROOM_ID, "hello").await.unwrap_err();
        assert!(is_auth_error(&err), "{err:#}");
    }

    #[tokio::test]
    async fn whoami_fills_in_omitted_user_and_device() {
        let server = homeserver_with_encrypted_room(200).await;
        let store = TempStore::new();
        let bridge = MatrixBridge::new(&test_config(&server.url, &store)).await.unwrap();

        assert_eq!(bridge.client.user_id().unwrap(), "@bot:example.com");
        assert_eq!(bridge.client.device_id().unwrap(), "TOKENDEV");
        let whoami = server.requests_to(WHOAMI_PATH);
        assert_eq!(whoami.len(), 1, "whoami must be asked exactly once");
        assert_eq!(whoami[0].authorization.as_deref(), Some(format!("Bearer {TOKEN}").as_str()));
    }

    #[tokio::test]
    async fn whoami_keeps_homeserver_path_prefix() {
        let server = MockHomeserver::start(|req| match req.path.as_str() {
            "/prefix/_matrix/client/v3/account/whoami" => whoami_ok("@bot:example.com", Some("DEV")),
            _ => not_found(),
        })
        .await;
        let store = TempStore::new();
        let whoami = fetch_whoami(&format!("{}/prefix/", server.url), TOKEN).await.unwrap();
        assert_eq!(whoami.user_id, "@bot:example.com");
        assert_eq!(server.requests_to("/prefix/_matrix/client/v3/account/whoami").len(), 1);
        assert!(!store.0.exists());
    }

    #[tokio::test]
    async fn explicit_identity_matching_the_token_is_used() {
        let server = homeserver_with_encrypted_room(200).await;
        let store = TempStore::new();
        let mut cfg = test_config(&server.url, &store);
        cfg.matrix_user_id = Some("@bot:example.com".into());
        cfg.matrix_domain = Some("example.com".into());
        cfg.device_id = Some("MYDEVICE".into());

        let bridge = MatrixBridge::new(&cfg).await.unwrap();
        assert_eq!(bridge.client.user_id().unwrap(), "@bot:example.com");
        assert_eq!(bridge.client.device_id().unwrap(), "MYDEVICE", "explicit deviceID wins");
    }

    #[tokio::test]
    async fn missing_whoami_device_falls_back_to_default() {
        let server = MockHomeserver::start(|req| match req.path.as_str() {
            WHOAMI_PATH => whoami_ok("@bot:example.com", None),
            _ => not_found(),
        })
        .await;
        let store = TempStore::new();
        let mut cfg = test_config(&server.url, &store);
        cfg.encrypted = true;

        let bridge = MatrixBridge::new(&cfg).await.unwrap();
        assert_eq!(bridge.client.device_id().unwrap(), FALLBACK_DEVICE_ID);
    }

    /// Any `user|device` pair given as the access token is accepted as that identity.
    async fn homeserver_with_identity_tokens() -> MockHomeserver {
        MockHomeserver::start(|req| match req.path.as_str() {
            WHOAMI_PATH => {
                let token = req.authorization.as_deref().unwrap().strip_prefix("Bearer ").unwrap();
                let (user, device) = token.split_once('|').unwrap();
                whoami_ok(user, Some(device))
            }
            _ => not_found(),
        })
        .await
    }

    async fn ed25519_key(bridge: &MatrixBridge) -> String {
        bridge.client.encryption().ed25519_key().await.unwrap()
    }

    /// Opens a store as `@bot:example.com` / `OLDDEV`, then starts the bridge as `user` / `device`.
    async fn assert_store_is_reset_for(user: &str, device: &str) {
        let server = homeserver_with_identity_tokens().await;
        let store = TempStore::new();
        let mut cfg = test_config(&server.url, &store);
        cfg.matrix_token = "@bot:example.com|OLDDEV".into();
        let old = MatrixBridge::new(&cfg).await.unwrap();
        let old_key = ed25519_key(&old).await;
        old.client.pause().await.unwrap();
        drop(old);
        std::fs::write(cfg.store_path.join("keep.txt"), "mine").unwrap();
        std::fs::create_dir(cfg.store_path.join("keep")).unwrap();
        std::fs::write(cfg.store_path.join("keep/matrix-sdk-state.sqlite3"), "nested").unwrap();

        // The SDK names the stored account, which is what the warning reports as old.
        let session = MatrixSession {
            meta: SessionMeta { user_id: user.parse().unwrap(), device_id: device.into() },
            tokens: SessionTokens { access_token: "t".into(), refresh_token: None },
        };
        let client = build_client(&cfg).await.unwrap();
        let err = restore_session(&client, &session).await.unwrap_err();
        let (old_user, old_device) = mismatched_store_owner(&err).expect("mismatch");
        assert_eq!((old_user.as_str(), old_device.as_str()), ("@bot:example.com", "OLDDEV"));
        client.pause().await.unwrap();
        drop(client);

        cfg.matrix_token = format!("{user}|{device}");
        let new = MatrixBridge::new(&cfg).await.unwrap();
        assert_eq!(new.client.user_id().unwrap(), user);
        assert_eq!(new.client.device_id().unwrap(), device);
        let new_key = ed25519_key(&new).await;
        assert_ne!(new_key, old_key, "the new device needs its own keys");
        assert_eq!(std::fs::read_to_string(cfg.store_path.join("keep.txt")).unwrap(), "mine");
        assert_eq!(
            std::fs::read_to_string(cfg.store_path.join("keep/matrix-sdk-state.sqlite3")).unwrap(),
            "nested"
        );

        // The rebuilt store is on disk and is kept while the identity stays the same.
        new.client.pause().await.unwrap();
        drop(new);
        let again = MatrixBridge::new(&cfg).await.unwrap();
        assert_eq!(ed25519_key(&again).await, new_key);
    }

    #[tokio::test]
    async fn store_is_reset_when_the_device_changes() {
        assert_store_is_reset_for("@bot:example.com", "NEWDEV").await;
    }

    #[tokio::test]
    async fn store_is_reset_when_the_user_changes() {
        assert_store_is_reset_for("@other:example.com", "OLDDEV").await;
    }

    #[test]
    fn only_sdk_database_files_are_removed() {
        let store = TempStore::new();
        std::fs::create_dir_all(&store.0).unwrap();
        let kept = [
            "keep.txt",
            "matrix-sdk-media.sqlite3",
            "matrix-sdk-state.sqlite3.bak",
            "my-matrix-sdk-state.sqlite3",
        ];
        let mut removed = Vec::new();
        for db in ["state", "crypto", "event-cache"] {
            for suffix in ["", "-wal", "-shm", "-journal"] {
                removed.push(format!("matrix-sdk-{db}.sqlite3{suffix}"));
            }
        }
        for name in kept.iter().copied().chain(removed.iter().map(String::as_str)) {
            std::fs::write(store.0.join(name), "x").unwrap();
        }

        remove_store_files(&store.0).unwrap();

        let mut left: Vec<_> = std::fs::read_dir(&store.0)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(left, kept);
        // Files that are already gone are not an error.
        remove_store_files(&store.0).unwrap();
    }

    async fn new_bridge_error(cfg: &Config) -> String {
        let err = match MatrixBridge::new(cfg).await {
            Ok(_) => panic!("MatrixBridge::new should fail"),
            Err(err) => format!("{err:#}"),
        };
        assert!(!cfg.store_path.exists(), "store must not be created: {err}");
        assert!(!err.contains(TOKEN), "token leaked: {err}");
        err
    }

    #[tokio::test]
    async fn whoami_rejects_mismatched_username() {
        let server = homeserver_with_encrypted_room(200).await;
        let store = TempStore::new();
        let mut cfg = test_config(&server.url, &store);
        cfg.matrix_user_id = Some("@other:example.com".into());

        let err = new_bridge_error(&cfg).await;
        assert!(err.contains("belongs to @bot:example.com"), "{err}");
        assert!(err.contains("@other:example.com"), "{err}");
    }

    #[tokio::test]
    async fn whoami_rejects_mismatched_domain() {
        let server = homeserver_with_encrypted_room(200).await;
        let store = TempStore::new();
        let mut cfg = test_config(&server.url, &store);
        cfg.matrix_domain = Some("other.org".into());

        let err = new_bridge_error(&cfg).await;
        assert!(err.contains("matrix.matrixDomain is other.org"), "{err}");
    }

    #[tokio::test]
    async fn whoami_reports_rejected_token_without_leaking_it() {
        for (status, body) in [
            (401, serde_json::json!({"errcode": "M_UNKNOWN_TOKEN", "error": format!("Unknown token {TOKEN}")})),
            (401, serde_json::json!({"oops": TOKEN})),
            (403, serde_json::json!({"errcode": "M_UNKNOWN_TOKEN", "error": "Unknown token"})),
        ] {
            let server = MockHomeserver::start(move |_| (status, body.clone())).await;
            let store = TempStore::new();

            let err = new_bridge_error(&test_config(&server.url, &store)).await;
            assert!(err.contains("access token rejected"), "{status}: {err}");
        }
    }

    #[tokio::test]
    async fn whoami_other_failures_are_not_token_rejections() {
        let server = MockHomeserver::start(|_| (500, serde_json::json!({"errcode": "M_UNKNOWN", "error": "boom"}))).await;
        let store = TempStore::new();

        let err = new_bridge_error(&test_config(&server.url, &store)).await;
        assert!(err.contains("request failed"), "{err}");
        assert!(!err.contains("access token rejected"), "{err}");
    }
}
