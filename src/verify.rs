//! Interactive device verification (`--verify`).
//!
//! The Matrix store has a single owner. While the bridge runs, `--verify` is only a
//! terminal for a session inside that process, connected through a Unix socket
//! beside the config file. Without a running bridge the session runs right here.

use anyhow::Context;
use futures::{stream::BoxStream, StreamExt};
use matrix_sdk::{
    encryption::{
        identities::UserIdentity,
        verification::{
            CancelInfo, SasState, SasVerification, Verification, VerificationRequest, VerificationRequestState,
        },
    },
    event_handler::EventHandlerHandle,
    room::Room,
    ruma::{
        api::client::uiaa,
        events::{
            key::verification::{
                request::ToDeviceKeyVerificationRequestEvent,
                start::{OriginalSyncKeyVerificationStartEvent, ToDeviceKeyVerificationStartEvent},
                VerificationMethod,
            },
            room::{
                member::{MembershipState, StrippedRoomMemberEvent},
                message::{MessageType, OriginalSyncRoomMessageEvent},
            },
        },
        OwnedUserId, UserId,
    },
    Client,
};
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::io::{IsTerminal, Write};
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::{
    sync::{mpsc, watch},
    time::{sleep_until, timeout, Instant},
};

use crate::config::Config;
use crate::gotify::redact_token;
use crate::health::HealthReporter;
use crate::matrix::{own_device_verified, recover_and_sign, redact_recovery_key, MatrixBridge};

#[cfg(unix)]
pub use ipc::start_verify_server;

const NOT_ENCRYPTED: &str =
    "matrix.encrypted is false; set encrypted: true and restart before running --verify";
/// How long to wait for the other side, first to appear and then to finish.
const VERIFY_TIMEOUT: Duration = Duration::from_secs(120);
const FIRST_SYNC_TIMEOUT: Duration = Duration::from_secs(60);
/// Limit for telling the other side that a verification is cancelled.
const CANCEL_TIMEOUT: Duration = Duration::from_secs(5);
/// How long to wait for new signatures to show up on the homeserver.
const SIGNATURE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the side that accepted a request leaves the first SAS start to the other.
const START_GRACE: Duration = Duration::from_secs(3);
const MAX_SECRET_ATTEMPTS: usize = 3;

// --- User interface --------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptKind {
    RecoveryKey,
    Password,
    CreateBackup,
    ConfirmEmojis,
}

impl PromptKind {
    fn is_secret(self) -> bool {
        matches!(self, Self::RecoveryKey | Self::Password)
    }
}

/// What both sides compare: seven (symbol, description) pairs, when the other side
/// supports emojis, and three numbers as a fallback.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShortAuth {
    pub emojis: Vec<(String, String)>,
    pub decimals: (u16, u16, u16),
}

/// The person running `--verify`. Dropping a `prompt` future withdraws the question.
pub trait VerifyUi: Send {
    fn info(&mut self, text: &str) -> impl Future<Output = anyhow::Result<()>> + Send;
    fn short_auth(&mut self, auth: &ShortAuth) -> impl Future<Output = anyhow::Result<()>> + Send;
    fn prompt(&mut self, kind: PromptKind, text: &str) -> impl Future<Output = anyhow::Result<String>> + Send;
}

/// Asks on this process's own terminal.
struct TerminalUi {
    // Lines are read on a thread. A withdrawn prompt leaves its read running, and the
    // next prompt picks that read up again.
    lines_tx: mpsc::UnboundedSender<std::io::Result<Option<String>>>,
    lines: mpsc::UnboundedReceiver<std::io::Result<Option<String>>>,
    reading: bool,
}

impl TerminalUi {
    fn new() -> Self {
        let (lines_tx, lines) = mpsc::unbounded_channel();
        Self { lines_tx, lines, reading: false }
    }

    /// `None` when stdin is closed.
    async fn read_line(&mut self) -> std::io::Result<Option<String>> {
        if !self.reading {
            self.reading = true;
            let tx = self.lines_tx.clone();
            std::thread::spawn(move || {
                let _ = tx.send(std::io::stdin().lines().next().transpose());
            });
        }
        let line = self.lines.recv().await.unwrap_or(Ok(None));
        self.reading = false;
        line
    }
}

impl VerifyUi for TerminalUi {
    async fn info(&mut self, text: &str) -> anyhow::Result<()> {
        println!("{text}");
        Ok(())
    }

    async fn short_auth(&mut self, auth: &ShortAuth) -> anyhow::Result<()> {
        println!("{}", format_short_auth(auth));
        Ok(())
    }

    async fn prompt(&mut self, kind: PromptKind, text: &str) -> anyhow::Result<String> {
        let hidden = kind.is_secret() && std::io::stdin().is_terminal();
        let echo_off = if hidden { EchoGuard::new() } else { None };
        if hidden && echo_off.is_none() {
            println!("Warning: could not hide the input; it will be visible.");
        }
        print!("{text}");
        std::io::stdout().flush()?;
        let line = self.read_line().await?;
        if echo_off.is_some() {
            println!();
        }
        line.context("standard input is closed; run --verify in a terminal (docker exec -it)")
    }
}

fn format_short_auth(auth: &ShortAuth) -> String {
    let mut out = String::from("\nCompare with the other device:\n");
    for (symbol, description) in &auth.emojis {
        out.push_str(&format!("  {symbol}  {description}\n"));
    }
    let (a, b, c) = auth.decimals;
    let label = if auth.emojis.is_empty() { "Numbers" } else { "Or as numbers" };
    out.push_str(&format!("  {label}: {a} {b} {c}\n"));
    out
}

/// Turns terminal echo off until dropped.
struct EchoGuard;

impl EchoGuard {
    fn new() -> Option<Self> {
        stty("-echo").then_some(Self)
    }
}

impl Drop for EchoGuard {
    fn drop(&mut self) {
        stty("echo");
    }
}

fn stty(arg: &str) -> bool {
    Command::new("stty")
        .arg(arg)
        .stdin(Stdio::inherit())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

// --- Cancellation ----------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelReason {
    User,
    Disconnected,
    Shutdown,
    Protocol(String),
}

impl std::fmt::Display for CancelReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::User => f.write_str("cancelled"),
            Self::Disconnected => f.write_str("the --verify client disconnected"),
            Self::Shutdown => f.write_str("the bridge is shutting down"),
            Self::Protocol(reason) => write!(f, "invalid message from the --verify client: {reason}"),
        }
    }
}

/// Set once to stop a session. A dropped sender counts as a disconnect.
#[derive(Clone)]
pub struct CancelToken(watch::Receiver<Option<CancelReason>>);

impl CancelToken {
    async fn cancelled(&mut self) -> CancelReason {
        match self.0.wait_for(Option::is_some).await {
            Ok(reason) => reason.clone().unwrap_or(CancelReason::Disconnected),
            Err(_) => CancelReason::Disconnected,
        }
    }
}

// --- Session ---------------------------------------------------------------

pub struct SessionOptions {
    /// Verify only with this user.
    pub target: Option<OwnedUserId>,
    /// `matrix.recoveryKey` from the config.
    pub recovery_key: Option<String>,
    pub timeout: Duration,
}

/// Runs both stages and returns the closing message. Whatever is still pending with
/// another device is cancelled before an error is returned.
pub async fn run_verification_session<U: VerifyUi>(
    matrix: &MatrixBridge,
    ui: &mut U,
    options: &SessionOptions,
    cancel: CancelToken,
) -> anyhow::Result<String> {
    if !matrix.is_encrypted() {
        anyhow::bail!(NOT_ENCRYPTED);
    }
    let client = matrix.client();
    let own_user = client.user_id().context("not logged in")?.to_owned();
    let mut session = Session { client, own_user, ui, options, cancel, active: None };
    let result = session.run(matrix).await;
    if result.is_err() {
        session.cancel_active().await;
    }
    result.map_err(|err| {
        let text = redact_token(&format!("{err:#}"), &client.access_token().unwrap_or_default());
        anyhow::anyhow!(redact_recovery_key(&text, options.recovery_key.as_deref().unwrap_or_default()))
    })
}

/// A verification with another device: begun by a request, or (older clients)
/// directly by an SAS start.
#[derive(Clone)]
struct Flow {
    id: String,
    request: Option<VerificationRequest>,
    sas: Option<SasVerification>,
}

impl From<VerificationRequest> for Flow {
    fn from(request: VerificationRequest) -> Self {
        Self { id: request.flow_id().to_owned(), request: Some(request), sas: None }
    }
}

/// What the temporary event handlers report to the session.
enum Incoming {
    Request(VerificationRequest),
    /// A request the SDK dropped because it did not know the sender's device yet.
    UnknownDevice(OwnedUserId),
    Started { flow_id: String, sas: SasVerification },
    Invite { room: Room, inviter: OwnedUserId },
}

struct Session<'a, U> {
    client: &'a Client,
    own_user: OwnedUserId,
    ui: &'a mut U,
    options: &'a SessionOptions,
    cancel: CancelToken,
    active: Option<Flow>,
}

impl<U: VerifyUi> Session<'_, U> {
    async fn run(&mut self, matrix: &MatrixBridge) -> anyhow::Result<String> {
        tokio::select! {
            reason = self.cancel.cancelled() => anyhow::bail!("{reason}"),
            synced = timeout(FIRST_SYNC_TIMEOUT, matrix.wait_for_first_sync()) => {
                synced.context("the bridge has not synced with the homeserver yet; check its log")?;
            }
        }
        let device = self.client.device_id().context("not logged in")?;
        self.ui.info(&format!("Account: {}\nDevice:  {device}", self.own_user)).await?;

        let signed = self.ensure_own_device_signed().await?;
        self.verify_with_other_device(signed).await
    }

    async fn ask(&mut self, kind: PromptKind, text: &str) -> anyhow::Result<String> {
        tokio::select! {
            biased;
            reason = self.cancel.cancelled() => anyhow::bail!("{reason}"),
            answer = self.ui.prompt(kind, text) => answer,
        }
    }

    /// Fetches the current cross-signing identity of `user` from the homeserver.
    async fn fetch_identity(&self, user: &UserId) -> anyhow::Result<Option<UserIdentity>> {
        self.client
            .encryption()
            .request_user_identity(user)
            .await
            .with_context(|| format!("querying the keys of {user}"))
    }

    // Stage 1: sign this device with the account's own cross-signing keys.

    async fn ensure_own_device_signed(&mut self) -> anyhow::Result<bool> {
        let own_user = self.own_user.clone();
        // Ask the server rather than the store: creating keys because of a stale
        // "no identity" would replace the account's existing ones.
        let identity = self.fetch_identity(&own_user).await?;
        if own_device_verified(self.client).await? {
            self.ui.info("This device is already verified by its own account.").await?;
            return Ok(true);
        }
        if identity.is_none() {
            return self.create_cross_signing_keys().await;
        }
        if self.sign_with_local_keys().await? {
            self.ui.info("This device is now verified by its own account.").await?;
            return Ok(true);
        }

        self.ui.info("The account has cross-signing keys, but they have not signed this device.").await?;
        if let Some(key) = self.options.recovery_key.clone() {
            self.ui.info("Trying matrix.recoveryKey from the config...").await?;
            if self.try_recovery_key(&key).await? {
                return Ok(true);
            }
        }
        for _ in 0..MAX_SECRET_ATTEMPTS {
            let text = "Recovery key (input is hidden, empty to verify with another device instead): ";
            let key = self.ask(PromptKind::RecoveryKey, text).await?;
            if key.trim().is_empty() {
                break;
            }
            if self.try_recovery_key(key.trim()).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn try_recovery_key(&mut self, key: &str) -> anyhow::Result<bool> {
        match recover_and_sign(self.client, key).await {
            Ok(()) => {
                self.ui.info("Recovery key accepted; this device is now verified by its own account.").await?;
                Ok(true)
            }
            Err(failure) => {
                self.ui.info(&format!("The recovery key did not work: {}", failure.message)).await?;
                Ok(false)
            }
        }
    }

    /// Finishes a setup that was interrupted between creating the keys and signing.
    async fn sign_with_local_keys(&mut self) -> anyhow::Result<bool> {
        let encryption = self.client.encryption();
        if !encryption.cross_signing_status().await.is_some_and(|s| s.has_self_signing) {
            return Ok(false);
        }
        let device = encryption.get_own_device().await?.context("own device is missing from the store")?;
        device.verify().await.context("signing this device")?;
        let own_user = self.own_user.clone();
        self.fetch_identity(&own_user).await?;
        own_device_verified(self.client).await
    }

    async fn create_cross_signing_keys(&mut self) -> anyhow::Result<bool> {
        self.ui.info("The account has no cross-signing keys yet; creating them.").await?;
        let encryption = self.client.encryption();
        let mut auth = None;
        let mut password = String::new();
        let mut password_attempts = 0;
        let mut dummy_sent = false;
        loop {
            let Err(err) = encryption.bootstrap_cross_signing(auth.take()).await else { break };
            let Some(info) = err.as_uiaa_response() else {
                let text = redact_token(&err.to_string(), &password);
                anyhow::bail!("creating cross-signing keys: {text}");
            };
            match next_auth_stage(info) {
                Some(uiaa::AuthType::Dummy) if !dummy_sent => {
                    dummy_sent = true;
                    let mut dummy = uiaa::Dummy::new();
                    dummy.session = info.session.clone();
                    auth = Some(uiaa::AuthData::Dummy(dummy));
                }
                Some(uiaa::AuthType::Password) => {
                    if password_attempts > 0 {
                        self.ui.info("The homeserver did not accept the password.").await?;
                    }
                    if password_attempts == MAX_SECRET_ATTEMPTS {
                        anyhow::bail!("creating cross-signing keys: too many wrong passwords");
                    }
                    password_attempts += 1;
                    let text = format!(
                        "Password of {} (input is hidden and not stored, empty to skip): ",
                        self.own_user
                    );
                    password = self.ask(PromptKind::Password, &text).await?;
                    if password.is_empty() {
                        self.ui.info("Skipped; the account still has no cross-signing keys.").await?;
                        return Ok(false);
                    }
                    let user = uiaa::MatrixUserIdentifier::from(&self.own_user);
                    let mut data =
                        uiaa::Password::new(uiaa::UserIdentifier::Matrix(user), password.clone());
                    data.session = info.session.clone();
                    auth = Some(uiaa::AuthData::Password(data));
                }
                _ => anyhow::bail!(
                    "the homeserver wants a login step that --verify does not support before it accepts \
                     cross-signing keys; log in to {} with Element, set up its recovery key there, then \
                     run --verify again",
                    self.own_user
                ),
            }
        }

        let own_user = self.own_user.clone();
        self.fetch_identity(&own_user).await?;
        if !own_device_verified(self.client).await? {
            anyhow::bail!("cross-signing keys were created, but the homeserver shows no signature on this device");
        }
        self.ui.info("Created cross-signing keys; this device is now verified by its own account.").await?;
        self.offer_recovery_key().await?;
        Ok(true)
    }

    async fn offer_recovery_key(&mut self) -> anyhow::Result<()> {
        let answer = self.ask(PromptKind::CreateBackup, "Create a recovery key backup now? [Y/n]: ").await?;
        if !(answer.trim().is_empty() || is_yes(&answer)) {
            return Ok(());
        }
        let text = match self.client.encryption().recovery().enable().await {
            Ok(key) => format!(
                "\nRecovery key (shown only once, store it safely):\n\n  {key}\n\n\
                 It can also be set as matrix.recoveryKey in the config."
            ),
            Err(err) => format!("Warning: could not create a recovery key: {err}"),
        };
        self.ui.info(&text).await
    }

    // Stage 2: compare emojis with another device.

    async fn verify_with_other_device(&mut self, signed: bool) -> anyhow::Result<String> {
        let (tx, mut incoming) = mpsc::unbounded_channel();
        let _handlers = EventHandlerGuard::install(self.client, &self.own_user, &self.options.target, tx.clone());
        self.queue_pending_invites(&tx).await?;
        self.start_or_explain(signed).await?;

        let passive = self.active.is_none();
        if let Some(message) = self.wait_for_flow(&mut incoming, signed && passive).await? {
            return Ok(message);
        }
        let sas = self.drive_flow(&mut incoming).await?;
        self.active = None;
        self.confirm_signatures(&sas).await
    }

    /// Invites that arrived before this session never reach its event handler.
    async fn queue_pending_invites(&self, tx: &mpsc::UnboundedSender<Incoming>) -> anyhow::Result<()> {
        for room in self.client.invited_rooms() {
            if !room.is_direct().await.unwrap_or(false) {
                continue;
            }
            let Ok(invite) = room.invite_details().await else { continue };
            if accepts(&self.options.target, &self.own_user, &invite.inviter_id) {
                let _ = tx.send(Incoming::Invite { room, inviter: invite.inviter_id });
            }
        }
        Ok(())
    }

    /// Sends a verification request where there is someone to send it to, and
    /// otherwise tells the user how to send one from their side.
    async fn start_or_explain(&mut self, signed: bool) -> anyhow::Result<()> {
        let own_user = self.own_user.clone();
        let target = match self.options.target.clone() {
            Some(target) => target,
            None if !signed && self.client.encryption().has_devices_to_verify_against().await? => own_user.clone(),
            None => {
                let stop = if signed {
                    " Press Ctrl+C if this device only needed its own account's signature."
                } else {
                    ""
                };
                let text = format!(
                    "Waiting for a verification request. In Element, open a room with {own_user}, click \
                     {own_user}, then Verify. Or run --verify --user @you:example.com to send the request \
                     from here.{stop}"
                );
                return self.ui.info(&text).await;
            }
        };

        let Some(identity) = self.fetch_identity(&target).await? else {
            let text = format!(
                "{target} has no cross-signing keys, so no request can be sent. Waiting for {target} to \
                 start instead: in Element, open a room with {own_user}, click {own_user}, then Verify."
            );
            return self.ui.info(&text).await;
        };
        let request = identity
            .request_verification_with_methods(vec![VerificationMethod::SasV1])
            .await
            .with_context(|| format!("sending a verification request to {target}"))?;
        self.active = Some(request.into());
        let place = if target == own_user { "another device of this account" } else { target.as_str() };
        self.ui.info(&format!("Verification request sent. Accept it on {place}.")).await
    }

    /// Waits until `self.active` is a flow the other side takes part in. Returns a
    /// closing message instead when the user stops and `may_stop` allows it.
    async fn wait_for_flow(
        &mut self,
        incoming: &mut mpsc::UnboundedReceiver<Incoming>,
        may_stop: bool,
    ) -> anyhow::Result<Option<String>> {
        let deadline = Instant::now() + self.options.timeout;
        loop {
            // Subscribe before reading the state, so no change falls in between.
            let mut changes = request_changes(self.active.as_ref().and_then(|flow| flow.request.as_ref()));
            match self.active.as_ref().and_then(|flow| flow.request.as_ref()).map(|r| r.state()) {
                None | Some(VerificationRequestState::Created { .. }) => {}
                Some(VerificationRequestState::Cancelled(info)) if info.cancelled_by_us() => {
                    // The SDK drops both requests when the two sides ask at the same time.
                    self.active = None;
                    self.ui.info("Both sides sent a request; please start it once more in Element.").await?;
                    continue;
                }
                Some(_) => return Ok(None),
            }

            let event = tokio::select! {
                biased;
                reason = self.cancel.cancelled() => {
                    if may_stop && reason == CancelReason::User {
                        return Ok(Some("Stopped. This device is verified by its own account.".into()));
                    }
                    anyhow::bail!("{reason}");
                }
                _ = sleep_until(deadline) => {
                    anyhow::bail!("no other device joined within {}s", self.options.timeout.as_secs_f32());
                }
                Some(_) = changes.next() => continue,
                Some(event) = incoming.recv() => event,
            };
            match event {
                Incoming::Request(request) => {
                    if request.is_cancelled() {
                        continue;
                    }
                    self.cancel_active().await;
                    self.active = Some(request.into());
                    return Ok(None);
                }
                // An SAS that belongs to a request is handled with that request.
                Incoming::Started { sas, .. } if sas.started_from_request() => {}
                Incoming::Started { flow_id, sas } => {
                    self.cancel_active().await;
                    self.active = Some(Flow { id: flow_id, request: None, sas: Some(sas) });
                    return Ok(None);
                }
                other => self.handle_side_event(other).await?,
            }
        }
    }

    /// Events that do not start a flow by themselves.
    async fn handle_side_event(&mut self, event: Incoming) -> anyhow::Result<()> {
        match event {
            Incoming::Invite { room, inviter } => {
                // Known device keys let the SDK accept the request that follows.
                if let Err(err) = self.fetch_identity(&inviter).await {
                    log::warn!("{err:#}");
                }
                let text = match room.join().await {
                    Ok(()) => format!("Joined the direct room of {inviter}. Now click Verify in Element."),
                    Err(err) => format!("Could not join the direct room of {inviter}: {err}"),
                };
                self.ui.info(&text).await
            }
            Incoming::UnknownDevice(sender) => {
                self.fetch_identity(&sender).await?;
                let text = format!("{sender} sent a request before their keys were known; please send it once more.");
                self.ui.info(&text).await
            }
            Incoming::Request(request) => {
                // Only one verification at a time.
                if !request.is_cancelled() {
                    let _ = timeout(CANCEL_TIMEOUT, request.cancel()).await;
                    let text = format!("Declined another request from {}.", request.other_user_id());
                    self.ui.info(&text).await?;
                }
                Ok(())
            }
            Incoming::Started { .. } => Ok(()),
        }
    }

    /// Takes the active flow from the request through the emoji comparison to the end.
    async fn drive_flow(
        &mut self,
        incoming: &mut mpsc::UnboundedReceiver<Incoming>,
    ) -> anyhow::Result<SasVerification> {
        let flow = self.active.clone().context("no active verification")?;
        let deadline = Instant::now() + self.options.timeout;
        let mut from_request = request_changes(flow.request.as_ref());
        let mut sas = flow.sas.clone();
        let mut from_sas = sas_changes(sas.as_ref());
        let mut answered = false;
        // The SDK can cancel both sides when they start an SAS at the same moment, so
        // only the side that sent the request starts one right away.
        let we_requested = flow.request.as_ref().is_some_and(|r| r.we_started());
        let mut start_at = we_requested.then(Instant::now);
        let mut start_tried = false;

        loop {
            // Until the emojis are shown, the request decides which SAS counts: when
            // both sides start one, the SDK may replace ours with theirs.
            if let Some(request) = flow.request.as_ref().filter(|_| !answered) {
                match request.state() {
                    VerificationRequestState::Requested { their_methods, .. } => {
                        require_sas(&their_methods)?;
                        self.ui.info(&format!("Verification request from {}.", request.other_user_id())).await?;
                        request
                            .accept_with_methods(vec![VerificationMethod::SasV1])
                            .await
                            .context("accepting the verification request")?;
                        continue;
                    }
                    VerificationRequestState::Ready { their_methods, .. } if sas.is_none() => {
                        require_sas(&their_methods)?;
                        let start_at = *start_at.get_or_insert_with(|| Instant::now() + START_GRACE);
                        if Instant::now() < start_at {
                            // Woken up by the timer below or by the other side's start.
                        } else if !start_tried {
                            start_tried = true;
                            if let Some(started) =
                                request.start_sas().await.context("starting the emoji verification")?
                            {
                                from_sas = sas_changes(Some(&started));
                                sas = Some(started);
                                continue;
                            }
                        }
                    }
                    VerificationRequestState::Transitioned { verification: Verification::SasV1(current) } => {
                        from_sas = sas_changes(Some(&current));
                        sas = Some(current);
                    }
                    VerificationRequestState::Cancelled(info) => return Err(cancelled_error(&info)),
                    _ => {}
                }
            }

            if let Some(current) = &sas {
                match current.state() {
                    SasState::Started { .. } => {
                        current.accept().await.context("accepting the emoji verification")?;
                        if matches!(current.state(), SasState::Started { .. }) {
                            anyhow::bail!("the other device offered no supported emoji verification");
                        }
                        continue;
                    }
                    SasState::KeysExchanged { emojis, decimals } if !answered => {
                        let auth = ShortAuth {
                            emojis: emojis
                                .iter()
                                .flat_map(|e| &e.emojis)
                                .map(|e| (e.symbol.to_owned(), e.description.to_owned()))
                                .collect(),
                            decimals,
                        };
                        self.ui.info(&format!(
                            "Verifying {} (device {}).",
                            current.other_user_id(),
                            current.other_device().device_id()
                        )).await?;
                        self.ui.short_auth(&auth).await?;
                        let matches = self.ask_match(&mut from_sas, deadline).await?;
                        answered = true;
                        if !matches {
                            current.mismatch().await.context("reporting the mismatch")?;
                            anyhow::bail!("the emojis did not match; nothing was verified");
                        }
                        current.confirm().await.context("confirming the emojis")?;
                        self.ui.info("Confirmed. Waiting for the other device...").await?;
                        continue;
                    }
                    SasState::Done { .. } => return Ok(current.clone()),
                    SasState::Cancelled(info) => return Err(cancelled_error(&info)),
                    _ => {}
                }
            }

            tokio::select! {
                biased;
                reason = self.cancel.cancelled() => anyhow::bail!("{reason}"),
                _ = sleep_until(deadline) => {
                    anyhow::bail!("the verification did not finish within {}s", self.options.timeout.as_secs_f32());
                }
                _ = sleep_until(start_at.unwrap_or(deadline)), if sas.is_none() && !start_tried => {}
                Some(_) = from_request.next() => {}
                Some(_) = from_sas.next() => {}
                Some(event) = incoming.recv() => match event {
                    Incoming::Started { flow_id, sas: started } => {
                        if flow_id == flow.id && sas.is_none() {
                            from_sas = sas_changes(Some(&started));
                            sas = Some(started);
                        }
                    }
                    Incoming::Request(request) if request.flow_id() == flow.id => {}
                    other => self.handle_side_event(other).await?,
                },
            }
        }
    }

    /// Asks whether the emojis match; gives up when the other side cancels meanwhile.
    async fn ask_match(
        &mut self,
        changes: &mut BoxStream<'static, SasState>,
        deadline: Instant,
    ) -> anyhow::Result<bool> {
        let answer = self.ui.prompt(PromptKind::ConfirmEmojis, "Do they match? [y/N]: ");
        tokio::pin!(answer);
        loop {
            tokio::select! {
                biased;
                reason = self.cancel.cancelled() => anyhow::bail!("{reason}"),
                _ = sleep_until(deadline) => {
                    anyhow::bail!("no answer within {}s", self.options.timeout.as_secs_f32());
                }
                Some(state) = changes.next() => {
                    if let SasState::Cancelled(info) = state {
                        return Err(cancelled_error(&info));
                    }
                }
                answer = &mut answer => return Ok(is_yes(&answer?)),
            }
        }
    }

    /// The emojis matched, but the signatures are uploaded afterwards by both sides.
    /// Waits for them, so an offline run does not exit with its own still queued.
    async fn confirm_signatures(&mut self, sas: &SasVerification) -> anyhow::Result<String> {
        let other = sas.other_user_id().to_owned();
        let own = other == self.own_user;
        let status = self.client.encryption().cross_signing_status().await;
        if !own && !status.is_some_and(|s| s.has_user_signing) {
            return Ok(format!(
                "Verified with {other}. This device lacks the account's cross-signing keys, so {} itself \
                 did not sign {other}; run --verify with the recovery key to add that.",
                self.own_user
            ));
        }

        let deadline = Instant::now() + SIGNATURE_TIMEOUT.min(self.options.timeout);
        loop {
            let identity = self.fetch_identity(&other).await;
            let signed = match identity {
                Ok(_) if own => own_device_verified(self.client).await?,
                Ok(identity) => identity.is_some_and(|i| i.is_verified()),
                Err(err) => {
                    log::warn!("{err:#}");
                    false
                }
            };
            if signed {
                return Ok(if own {
                    "This device is verified by its own account.".into()
                } else {
                    format!("Verified with {other}.")
                });
            }
            if Instant::now() >= deadline {
                return Ok(format!(
                    "The emojis matched, but the homeserver does not show the new signature for {other} yet. \
                     Run --verify again to check."
                ));
            }
            tokio::select! {
                reason = self.cancel.cancelled() => anyhow::bail!("{reason}"),
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
        }
    }

    /// Tells the other side that the active verification is over. Best effort.
    async fn cancel_active(&mut self) {
        let Some(flow) = self.active.take() else { return };
        let cancel = async {
            match (flow.request, flow.sas) {
                (Some(request), _) if !request.is_done() && !request.is_cancelled() => request.cancel().await,
                (None, Some(sas)) if !sas.is_done() && !sas.is_cancelled() => sas.cancel().await,
                _ => Ok(()),
            }
        };
        match timeout(CANCEL_TIMEOUT, cancel).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => log::warn!("Could not cancel the verification: {err}"),
            Err(_) => log::warn!("Could not cancel the verification: timed out"),
        }
    }
}

fn is_yes(answer: &str) -> bool {
    matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

/// The first open stage of a login flow made only of stages `--verify` can do.
fn next_auth_stage(info: &uiaa::UiaaInfo) -> Option<uiaa::AuthType> {
    info.flows.iter().find_map(|flow| {
        let mut open = flow.stages.iter().filter(|stage| !info.completed.contains(stage)).peekable();
        let first = open.peek().copied().cloned();
        open.all(|stage| matches!(stage, uiaa::AuthType::Dummy | uiaa::AuthType::Password)).then_some(first).flatten()
    })
}

fn require_sas(methods: &[VerificationMethod]) -> anyhow::Result<()> {
    if methods.contains(&VerificationMethod::SasV1) {
        return Ok(());
    }
    anyhow::bail!("the other device does not support emoji verification")
}

fn cancelled_error(info: &CancelInfo) -> anyhow::Error {
    let who = if info.cancelled_by_us() { "this side" } else { "the other side" };
    anyhow::anyhow!("the verification was cancelled by {who}: {}", info.reason())
}

fn request_changes(request: Option<&VerificationRequest>) -> BoxStream<'static, VerificationRequestState> {
    request.map_or_else(|| futures::stream::pending().boxed(), |r| r.changes().boxed())
}

fn sas_changes(sas: Option<&SasVerification>) -> BoxStream<'static, SasState> {
    sas.map_or_else(|| futures::stream::pending().boxed(), |s| s.changes().boxed())
}

/// Whether a room event of `sender` may take part in this session.
fn accepts(target: &Option<OwnedUserId>, own_user: &UserId, sender: &UserId) -> bool {
    sender != own_user && target.as_ref().is_none_or(|target| target == sender)
}

/// The event handlers of one session. Dropping it removes them, so the bridge
/// reacts to no verification or invite while `--verify` is not in use.
struct EventHandlerGuard {
    client: Client,
    handles: Vec<EventHandlerHandle>,
}

impl EventHandlerGuard {
    fn install(
        client: &Client,
        own_user: &OwnedUserId,
        target: &Option<OwnedUserId>,
        tx: mpsc::UnboundedSender<Incoming>,
    ) -> Self {
        // To-device events come from the account's own devices, or from --user.
        let device_sender = target.clone().unwrap_or_else(|| own_user.clone());
        let mut handles = Vec::new();

        handles.push(client.add_event_handler({
            let (tx, expected) = (tx.clone(), device_sender.clone());
            move |ev: ToDeviceKeyVerificationRequestEvent, client: Client| {
                let (tx, expected) = (tx.clone(), expected.clone());
                async move {
                    if ev.sender != expected {
                        return;
                    }
                    let id = &ev.content.transaction_id;
                    let request = client.encryption().get_verification_request(&ev.sender, id).await;
                    // Servers may echo our own request to all devices of the account.
                    if let Some(request) = request.filter(|r| !r.we_started()) {
                        let _ = tx.send(Incoming::Request(request));
                    }
                }
            }
        }));

        handles.push(client.add_event_handler({
            let (tx, own_user, target) = (tx.clone(), own_user.clone(), target.clone());
            move |ev: OriginalSyncRoomMessageEvent, client: Client| {
                let (tx, own_user, target) = (tx.clone(), own_user.clone(), target.clone());
                async move {
                    let MessageType::VerificationRequest(content) = &ev.content.msgtype else { return };
                    if content.to != own_user || !accepts(&target, &own_user, &ev.sender) {
                        return;
                    }
                    let request = client.encryption().get_verification_request(&ev.sender, &ev.event_id).await;
                    // The SDK ignores requests older than 10 minutes on purpose.
                    let recent = ev
                        .origin_server_ts
                        .to_system_time()
                        .and_then(|sent| sent.elapsed().ok())
                        .is_none_or(|age| age < Duration::from_secs(600));
                    let _ = match request {
                        Some(request) => tx.send(Incoming::Request(request)),
                        None if recent => tx.send(Incoming::UnknownDevice(ev.sender)),
                        None => Ok(()),
                    };
                }
            }
        }));

        handles.push(client.add_event_handler({
            let (tx, expected) = (tx.clone(), device_sender);
            move |ev: ToDeviceKeyVerificationStartEvent, client: Client| {
                let (tx, expected) = (tx.clone(), expected.clone());
                async move {
                    if ev.sender == expected {
                        forward_start(&client, &tx, &ev.sender, ev.content.transaction_id.as_str()).await;
                    }
                }
            }
        }));

        handles.push(client.add_event_handler({
            let (tx, own_user, target) = (tx.clone(), own_user.clone(), target.clone());
            move |ev: OriginalSyncKeyVerificationStartEvent, client: Client| {
                let (tx, own_user, target) = (tx.clone(), own_user.clone(), target.clone());
                async move {
                    if accepts(&target, &own_user, &ev.sender) {
                        forward_start(&client, &tx, &ev.sender, ev.content.relates_to.event_id.as_str()).await;
                    }
                }
            }
        }));

        handles.push(client.add_event_handler({
            let (own_user, target) = (own_user.clone(), target.clone());
            move |ev: StrippedRoomMemberEvent, room: Room| {
                let (tx, own_user, target) = (tx.clone(), own_user.clone(), target.clone());
                async move {
                    if ev.state_key == own_user
                        && ev.content.membership == MembershipState::Invite
                        && ev.content.is_direct == Some(true)
                        && accepts(&target, &own_user, &ev.sender)
                    {
                        let _ = tx.send(Incoming::Invite { room, inviter: ev.sender });
                    }
                }
            }
        }));

        Self { client: client.clone(), handles }
    }
}

impl Drop for EventHandlerGuard {
    fn drop(&mut self) {
        for handle in self.handles.drain(..) {
            self.client.remove_event_handler(handle);
        }
    }
}

async fn forward_start(client: &Client, tx: &mpsc::UnboundedSender<Incoming>, sender: &UserId, flow_id: &str) {
    if let Some(Verification::SasV1(sas)) = client.encryption().get_verification(sender, flow_id).await {
        let _ = tx.send(Incoming::Started { flow_id: flow_id.to_owned(), sas });
    }
}

// --- `--verify` command ----------------------------------------------------

/// Runs `--verify`: through the running bridge if there is one, else standalone.
pub async fn run_verify_cli(config_path: &str, target: Option<OwnedUserId>) -> anyhow::Result<()> {
    let mut ui = TerminalUi::new();
    #[cfg(unix)]
    if let Some(stream) = ipc::connect(config_path).await? {
        return ipc::run_client(stream, &mut ui, target, interrupted()).await;
    }
    run_offline(config_path, &mut ui, target, interrupted()).await
}

async fn run_offline<U: VerifyUi>(
    config_path: &str,
    ui: &mut U,
    target: Option<OwnedUserId>,
    interrupt: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let cfg = Config::load(config_path).context("loading config")?;
    if !cfg.encrypted {
        anyhow::bail!(NOT_ENCRYPTED);
    }
    ui.info("No running bridge found; verifying standalone. Keep the bridge stopped until this is done.").await?;

    let (cancel_tx, cancel_rx) = watch::channel(None);
    let on_interrupt = tokio::spawn(async move {
        interrupt.await;
        cancel_tx.send_replace(Some(CancelReason::User));
        // Keep the sender: dropping it would read as a disconnect.
        std::future::pending::<()>().await
    });
    let matrix = MatrixBridge::new(&cfg).await?;
    // Only marks timestamps in memory; no health file is written without its writer.
    let sync = matrix.spawn_sync_loop(HealthReporter::new(config_path), None);
    let options = SessionOptions { target, recovery_key: cfg.recovery_key, timeout: VERIFY_TIMEOUT };
    let result = run_verification_session(&matrix, ui, &options, CancelToken(cancel_rx)).await;
    sync.abort();
    on_interrupt.abort();
    ui.info(&result?).await
}

/// Completes on Ctrl+C or, on Unix, SIGTERM.
async fn interrupted() {
    #[cfg(unix)]
    if let Ok(mut terminate) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

// --- Unix socket -----------------------------------------------------------

#[cfg(unix)]
mod ipc {
    use super::*;
    use futures::{future::BoxFuture, FutureExt};
    use std::io::ErrorKind;
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use tokio::{
        io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader},
        net::{
            unix::{OwnedReadHalf, OwnedWriteHalf},
            UnixListener, UnixStream,
        },
        sync::Semaphore,
        task::{JoinHandle, JoinSet},
    };

    pub(super) const MAX_LINE: usize = 16 * 1024;
    const BUSY: &str = "another --verify session is already running";
    const START_TIMEOUT: Duration = Duration::from_secs(5);
    const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(8);
    /// How long the client waits for the bridge to confirm a cancellation.
    const CANCEL_GRACE: Duration = Duration::from_secs(10);

    /// Bridge to client, one JSON object per line.
    #[derive(Serialize, Deserialize, PartialEq, Debug)]
    #[serde(tag = "type", rename_all = "snake_case")]
    pub(super) enum ServerMsg {
        Info { text: String },
        Emojis { auth: ShortAuth },
        Prompt { id: u64, kind: PromptKind, text: String },
        Done { text: String },
        Error { text: String },
    }

    /// Client to bridge. No `Debug`: a reply may hold a password or recovery key.
    #[derive(Serialize, Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    pub(super) enum ClientMsg {
        Start { user: Option<OwnedUserId> },
        Reply { id: u64, text: String },
        Cancel,
    }

    /// `verify.sock` for `config.yaml`, `<stem>.verify.sock` for any other config
    /// name, like the health file.
    pub fn verify_socket_path_for_config(config_path: &str) -> PathBuf {
        let health = crate::health::health_path_for_config(config_path);
        let name = health.file_name().unwrap_or_default().to_string_lossy();
        let prefix = name.strip_suffix("health.json").unwrap_or_default();
        health.with_file_name(format!("{prefix}verify.sock"))
    }

    /// Reads lines of at most `MAX_LINE` bytes. Cancel safe.
    pub(super) struct LineReader<R> {
        reader: BufReader<R>,
        line: Vec<u8>,
    }

    impl<R: AsyncRead + Unpin> LineReader<R> {
        pub(super) fn new(reader: R) -> Self {
            Self { reader: BufReader::new(reader), line: Vec::new() }
        }

        /// `None` at the end of the stream; `InvalidData` for an oversized line.
        pub(super) async fn next_line(&mut self) -> std::io::Result<Option<Vec<u8>>> {
            loop {
                let chunk = self.reader.fill_buf().await?;
                if chunk.is_empty() {
                    return Ok(None);
                }
                let newline = chunk.iter().position(|b| *b == b'\n');
                let part = &chunk[..newline.unwrap_or(chunk.len())];
                if self.line.len() + part.len() > MAX_LINE {
                    return Err(std::io::Error::new(ErrorKind::InvalidData, "line too long"));
                }
                self.line.extend_from_slice(part);
                let used = part.len() + usize::from(newline.is_some());
                self.reader.consume(used);
                if newline.is_some() {
                    return Ok(Some(std::mem::take(&mut self.line)));
                }
            }
        }
    }

    pub(super) async fn send(writer: &mut OwnedWriteHalf, msg: &impl Serialize) -> anyhow::Result<()> {
        let mut line = serde_json::to_vec(msg)?;
        line.push(b'\n');
        writer.write_all(&line).await.context("the --verify connection is closed")
    }

    /// Shows the session on the connected `--verify` client.
    pub struct SocketUi {
        writer: OwnedWriteHalf,
        replies: mpsc::Receiver<(u64, String)>,
        last_prompt: u64,
    }

    impl VerifyUi for SocketUi {
        async fn info(&mut self, text: &str) -> anyhow::Result<()> {
            send(&mut self.writer, &ServerMsg::Info { text: text.to_owned() }).await
        }

        async fn short_auth(&mut self, auth: &ShortAuth) -> anyhow::Result<()> {
            send(&mut self.writer, &ServerMsg::Emojis { auth: auth.clone() }).await
        }

        async fn prompt(&mut self, kind: PromptKind, text: &str) -> anyhow::Result<String> {
            self.last_prompt += 1;
            let id = self.last_prompt;
            send(&mut self.writer, &ServerMsg::Prompt { id, kind, text: text.to_owned() }).await?;
            loop {
                let (reply_to, text) = self.replies.recv().await.context("the --verify connection is closed")?;
                // A late answer to a withdrawn prompt must not answer this one.
                if reply_to == id {
                    return Ok(text);
                }
            }
        }
    }

    /// The local `--verify` endpoint. Dropping it removes the socket file.
    pub struct VerifyServer {
        path: PathBuf,
        shutdown: watch::Sender<bool>,
        task: Option<JoinHandle<()>>,
    }

    impl VerifyServer {
        /// Ends a running session, letting it cancel cleanly, and stops listening.
        pub async fn shutdown(mut self) {
            self.shutdown.send_replace(true);
            if let Some(task) = self.task.take() {
                if timeout(SHUTDOWN_TIMEOUT, task).await.is_err() {
                    log::warn!("The --verify session did not stop in time");
                }
            }
        }
    }

    impl Drop for VerifyServer {
        fn drop(&mut self) {
            self.shutdown.send_replace(true);
            if let Err(err) = std::fs::remove_file(&self.path) {
                log::warn!("Could not remove {}: {err}", self.path.display());
            }
        }
    }

    /// Serves `--verify` for the running bridge on a socket beside `config_path`.
    pub fn start_verify_server(
        config_path: &str,
        matrix: MatrixBridge,
        recovery_key: Option<String>,
    ) -> anyhow::Result<VerifyServer> {
        serve(verify_socket_path_for_config(config_path), move |target, ui, cancel| {
            let matrix = matrix.clone();
            let options = SessionOptions { target, recovery_key: recovery_key.clone(), timeout: VERIFY_TIMEOUT };
            async move { run_verification_session(&matrix, ui, &options, cancel).await }.boxed()
        })
    }

    pub(super) fn serve<S>(path: PathBuf, session: S) -> anyhow::Result<VerifyServer>
    where
        S: for<'a> Fn(Option<OwnedUserId>, &'a mut SocketUi, CancelToken) -> BoxFuture<'a, anyhow::Result<String>>
            + Send
            + Sync
            + 'static,
    {
        let listener = bind(&path)?;
        let (shutdown, mut stopping) = watch::channel(false);
        let session = Arc::new(session);
        let slots = Arc::new(Semaphore::new(1));
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = stopped(&mut stopping) => break,
                    Some(_) = connections.join_next() => {}
                    accepted = listener.accept() => match accepted {
                        Ok((stream, _)) => {
                            connections.spawn(handle_connection(stream, slots.clone(), session.clone(), stopping.clone()));
                        }
                        Err(err) => {
                            log::warn!("Accepting a --verify connection failed: {err}");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    },
                }
            }
            drop(listener);
            while connections.join_next().await.is_some() {}
        });
        Ok(VerifyServer { path, shutdown, task: Some(task) })
    }

    async fn stopped(stopping: &mut watch::Receiver<bool>) {
        let _ = stopping.wait_for(|stop| *stop).await;
    }

    /// Binds `path` for this user only. Replaces a socket nobody listens on, and
    /// refuses to touch anything else that is already there.
    pub(super) fn bind(path: &Path) -> anyhow::Result<UnixListener> {
        match std::fs::symlink_metadata(path) {
            Ok(meta) if !meta.file_type().is_socket() => {
                anyhow::bail!("{} exists and is not a socket; move it away", path.display());
            }
            Ok(_) => match std::os::unix::net::UnixStream::connect(path) {
                Ok(_) => anyhow::bail!("another bridge is already listening on {}", path.display()),
                Err(err) if err.kind() == ErrorKind::ConnectionRefused => {
                    std::fs::remove_file(path)
                        .with_context(|| format!("removing stale socket {}", path.display()))?;
                }
                Err(err) => {
                    return Err(err).with_context(|| format!("checking existing socket {}", path.display()));
                }
            },
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err).with_context(|| format!("checking {}", path.display())),
        }
        let listener = UnixListener::bind(path).with_context(|| format!("binding {}", path.display()))?;
        if let Err(err) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)) {
            let _ = std::fs::remove_file(path);
            return Err(err).with_context(|| format!("restricting access to {}", path.display()));
        }
        Ok(listener)
    }

    async fn handle_connection<S>(
        stream: UnixStream,
        slots: Arc<Semaphore>,
        session: Arc<S>,
        stopping: watch::Receiver<bool>,
    ) where
        S: for<'a> Fn(Option<OwnedUserId>, &'a mut SocketUi, CancelToken) -> BoxFuture<'a, anyhow::Result<String>>,
    {
        let (reader, mut writer) = stream.into_split();
        let mut lines = LineReader::new(reader);
        let target = match timeout(START_TIMEOUT, lines.next_line()).await {
            Ok(Ok(Some(line))) => match serde_json::from_slice(&line) {
                Ok(ClientMsg::Start { user }) => user,
                _ => return reject(&mut writer, "expected a start message").await,
            },
            Ok(Ok(None)) => return,
            Ok(Err(err)) => return reject(&mut writer, &err.to_string()).await,
            Err(_) => return reject(&mut writer, "no start message").await,
        };
        // Taken only now: the liveness probe in `bind` connects without starting.
        let Ok(slot) = slots.try_acquire_owned() else {
            let _ = send(&mut writer, &ServerMsg::Error { text: BUSY.into() }).await;
            return;
        };

        log::info!("--verify session started");
        let (cancel_tx, cancel_rx) = watch::channel(None);
        let (reply_tx, replies) = mpsc::channel(4);
        let reader = tokio::spawn(async move {
            // `reply_tx` outlives this call, so a prompt sees the reason, not a closed channel.
            let reason = read_replies(lines, &reply_tx, stopping).await;
            cancel_tx.send_replace(Some(reason));
        });
        let mut ui = SocketUi { writer, replies, last_prompt: 0 };
        let result = session(target, &mut ui, CancelToken(cancel_rx)).await;
        drop(slot);
        let last = match result {
            Ok(text) => {
                log::info!("--verify session finished: {text}");
                ServerMsg::Done { text }
            }
            Err(err) => {
                log::warn!("--verify session failed: {err:#}");
                ServerMsg::Error { text: format!("{err:#}") }
            }
        };
        let _ = timeout(CANCEL_TIMEOUT, send(&mut ui.writer, &last)).await;
        reader.abort();
    }

    async fn reject(writer: &mut OwnedWriteHalf, reason: &str) {
        let text = CancelReason::Protocol(reason.to_owned()).to_string();
        let _ = send(writer, &ServerMsg::Error { text }).await;
    }

    /// Forwards replies until something ends the session, and returns what did.
    async fn read_replies(
        mut lines: LineReader<OwnedReadHalf>,
        replies: &mpsc::Sender<(u64, String)>,
        mut stopping: watch::Receiver<bool>,
    ) -> CancelReason {
        loop {
            let line = tokio::select! {
                _ = stopped(&mut stopping) => return CancelReason::Shutdown,
                line = lines.next_line() => line,
            };
            // Parser errors are not passed on: they could quote a secret reply.
            match line {
                Ok(Some(line)) => match serde_json::from_slice(&line) {
                    Ok(ClientMsg::Reply { id, text }) => {
                        if replies.try_send((id, text)).is_err() {
                            return CancelReason::Protocol("unexpected reply".into());
                        }
                    }
                    Ok(ClientMsg::Cancel) => return CancelReason::User,
                    Ok(ClientMsg::Start { .. }) => return CancelReason::Protocol("already started".into()),
                    Err(_) => return CancelReason::Protocol("not a valid message".into()),
                },
                Err(err) if err.kind() == ErrorKind::InvalidData => {
                    return CancelReason::Protocol(err.to_string());
                }
                Ok(None) | Err(_) => return CancelReason::Disconnected,
            }
        }
    }

    /// Connects to the running bridge; `None` when there is none.
    pub(super) async fn connect(config_path: &str) -> anyhow::Result<Option<UnixStream>> {
        let path = verify_socket_path_for_config(config_path);
        match UnixStream::connect(&path).await {
            Ok(stream) => Ok(Some(stream)),
            Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused) => Ok(None),
            Err(err) => Err(err).with_context(|| format!("connecting to the bridge at {}", path.display())),
        }
    }

    /// Shows a session that runs inside the bridge.
    pub(super) async fn run_client<U: VerifyUi>(
        stream: UnixStream,
        ui: &mut U,
        target: Option<OwnedUserId>,
        interrupt: impl Future<Output = ()>,
    ) -> anyhow::Result<()> {
        let (reader, mut writer) = stream.into_split();
        let mut lines = LineReader::new(reader);
        // A busy bridge may already have hung up; its reason is still readable below.
        let _ = send(&mut writer, &ClientMsg::Start { user: target }).await;

        tokio::pin!(interrupt);
        let mut prompt: Option<(u64, PromptKind, String)> = None;
        let mut cancelled: Option<(Instant, String)> = None;
        loop {
            let give_up = cancelled.as_ref().map(|(since, _)| *since + CANCEL_GRACE);
            tokio::select! {
                line = lines.next_line() => {
                    let Some(line) = line.context("reading from the bridge")? else {
                        anyhow::bail!("the bridge closed the connection");
                    };
                    match serde_json::from_slice(&line).context("unexpected message from the bridge")? {
                        ServerMsg::Info { text } => ui.info(&text).await?,
                        ServerMsg::Emojis { auth } => ui.short_auth(&auth).await?,
                        ServerMsg::Prompt { id, kind, text } => prompt = Some((id, kind, text)),
                        ServerMsg::Done { text } => return ui.info(&text).await,
                        ServerMsg::Error { text } => match cancelled {
                            Some((_, reason)) => anyhow::bail!(reason),
                            None => anyhow::bail!(text),
                        },
                    }
                }
                (id, answer) = answer_prompt(ui, &prompt), if prompt.is_some() && cancelled.is_none() => {
                    prompt = None;
                    match answer {
                        Ok(text) => send(&mut writer, &ClientMsg::Reply { id, text }).await?,
                        Err(err) => {
                            let _ = send(&mut writer, &ClientMsg::Cancel).await;
                            cancelled = Some((Instant::now(), format!("{err:#}")));
                        }
                    }
                }
                _ = &mut interrupt, if cancelled.is_none() => {
                    let _ = send(&mut writer, &ClientMsg::Cancel).await;
                    cancelled = Some((Instant::now(), CancelReason::User.to_string()));
                }
                _ = sleep_until(give_up.unwrap_or_else(Instant::now)), if give_up.is_some() => {
                    anyhow::bail!("cancelled, but the bridge did not confirm it");
                }
            }
        }
    }

    async fn answer_prompt<U: VerifyUi>(
        ui: &mut U,
        prompt: &Option<(u64, PromptKind, String)>,
    ) -> (u64, anyhow::Result<String>) {
        match prompt {
            Some((id, kind, text)) => (*id, ui.prompt(*kind, text).await),
            None => std::future::pending().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matrix::tests::{not_found, test_config, MockHomeserver, MockRequest, TempStore};
    use serde_json::{json, Map, Value};
    use std::collections::{BTreeMap, HashMap};
    use std::sync::{Arc, Mutex};

    const BOT: &str = "@bot:example.com";
    const ALICE: &str = "@alice:example.com";
    const PASSWORD: &str = "correct horse battery";
    /// Well-formed, but not the key of any account here.
    const WRONG_KEY: &str = "EsTj 3yST y93F SLpB jJsz eAXc 2XzA ygD3 w69H fGaN TKBj jXEd";

    // --- Stateful homeserver: just enough of the API for E2EE between clients ---

    enum Entry {
        ToDevice { user: String, device: String, event: Value },
        DeviceList { user: String },
        AccountData { user: String, event: Value },
        Room { room: String, event: Value },
    }

    /// `/sync` positions are indexes into `log`.
    #[derive(Default)]
    struct State {
        password: Option<String>,
        log: Vec<Entry>,
        device_keys: BTreeMap<String, BTreeMap<String, Value>>,
        one_time_keys: HashMap<(String, String), Map<String, Value>>,
        /// User to the uploaded master, self-signing and user-signing keys.
        cross_signing: BTreeMap<String, Value>,
        account_data: HashMap<(String, String), Value>,
        backup: Option<Value>,
        events: u64,
    }

    /// Access tokens are `<user localpart>.<device>`.
    fn whose(req: &MockRequest) -> (String, String) {
        let token = req.authorization.as_deref().unwrap_or_default().trim_start_matches("Bearer ");
        let (name, device) = token.split_once('.').unwrap_or_default();
        (format!("@{name}:example.com"), device.to_owned())
    }

    fn missing() -> (u16, Value) {
        (404, json!({"errcode": "M_NOT_FOUND", "error": "Not found"}))
    }

    fn merge_signatures(into: &mut Value, from: &Value) {
        for (user, signatures) in from["signatures"].as_object().into_iter().flatten() {
            for (key, signature) in signatures.as_object().into_iter().flatten() {
                into["signatures"][user][key] = signature.clone();
            }
        }
    }

    impl State {
        fn room_event(&mut self, room: &str, sender: &str, kind: &str, state_key: Option<&str>, content: Value) -> String {
            self.events += 1;
            let id = format!("$event{}", self.events);
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
            let mut event = json!({
                "type": kind, "sender": sender, "content": content, "event_id": id,
                "origin_server_ts": now.as_millis() as u64,
            });
            if let Some(key) = state_key {
                event["state_key"] = key.into();
            }
            self.log.push(Entry::Room { room: room.into(), event });
            id
        }

        fn room_events(&self, room: &str) -> Vec<&Value> {
            self.log
                .iter()
                .filter_map(|e| match e {
                    Entry::Room { room: r, event } if r == room => Some(event),
                    _ => None,
                })
                .collect()
        }

        fn membership(&self, room: &str, user: &str) -> Option<&str> {
            self.room_events(room)
                .into_iter()
                .rfind(|e| e["type"] == "m.room.member" && e["state_key"] == user)
                .and_then(|e| e["content"]["membership"].as_str())
        }

        fn sync(&self, user: &str, device: &str, since: usize) -> Value {
            let mut to_device = Vec::new();
            let mut account_data = Vec::new();
            let mut changed = Vec::new();
            let mut rooms: BTreeMap<&str, (bool, Vec<&Value>)> = BTreeMap::new();
            for entry in self.log.iter().skip(since) {
                match entry {
                    Entry::ToDevice { user: u, device: d, event } if u == user && (d == device || d == "*") => {
                        to_device.push(event)
                    }
                    Entry::ToDevice { .. } => {}
                    Entry::DeviceList { user } => changed.push(user),
                    Entry::AccountData { user: u, event } if u == user => account_data.push(event),
                    Entry::AccountData { .. } => {}
                    Entry::Room { room, event } => {
                        let (joined_now, events) = rooms.entry(room).or_default();
                        *joined_now |= event["type"] == "m.room.member" && event["state_key"] == user;
                        events.push(event);
                    }
                }
            }
            let (mut join, mut invite) = (Map::new(), Map::new());
            for (room, (membership_changed, events)) in rooms {
                match self.membership(room, user) {
                    Some("join") => {
                        // A fresh member sees the room from its beginning.
                        let events = if membership_changed { self.room_events(room) } else { events };
                        join.insert(room.into(), json!({"timeline": {"events": events, "limited": false}}));
                    }
                    Some("invite") if membership_changed => {
                        let state: Vec<_> =
                            self.room_events(room).into_iter().filter(|e| e.get("state_key").is_some()).collect();
                        invite.insert(room.into(), json!({"invite_state": {"events": state}}));
                    }
                    _ => {}
                }
            }
            let keys = self.one_time_keys.get(&(user.into(), device.into())).map_or(0, Map::len);
            json!({
                "next_batch": self.log.len().to_string(),
                "to_device": {"events": to_device},
                "account_data": {"events": account_data},
                "device_lists": {"changed": changed},
                "device_one_time_keys_count": {"signed_curve25519": keys},
                "device_unused_fallback_key_types": ["signed_curve25519"],
                "rooms": {"join": join, "invite": invite},
            })
        }

        fn upload_cross_signing(&mut self, user: String, body: &Value) -> (u16, Value) {
            if let Some(password) = &self.password {
                if body["auth"]["password"] != password.as_str() {
                    let mut uiaa = json!({
                        "session": "uiaa", "params": {}, "completed": [],
                        "flows": [{"stages": ["m.login.sso"]}, {"stages": ["m.login.password"]}],
                    });
                    if body["auth"].is_object() {
                        uiaa["errcode"] = "M_FORBIDDEN".into();
                        uiaa["error"] = "Invalid password".into();
                    }
                    return (401, uiaa);
                }
            }
            self.cross_signing.insert(user.clone(), body.clone());
            self.log.push(Entry::DeviceList { user });
            (200, json!({}))
        }

        fn upload_signatures(&mut self, body: &Value) -> (u16, Value) {
            for (user, objects) in body.as_object().into_iter().flatten() {
                for (id, object) in objects.as_object().into_iter().flatten() {
                    if let Some(device) = self.device_keys.get_mut(user).and_then(|d| d.get_mut(id)) {
                        merge_signatures(device, object);
                    } else if let Some(keys) = self.cross_signing.get_mut(user) {
                        merge_signatures(&mut keys["master_key"], object);
                    }
                }
                self.log.push(Entry::DeviceList { user: user.clone() });
            }
            (200, json!({"failures": {}}))
        }

        fn query_keys(&self, asking: &str, body: &Value) -> Value {
            let mut out = json!({"device_keys": {}, "master_keys": {}, "self_signing_keys": {}, "user_signing_keys": {}});
            for user in body["device_keys"].as_object().into_iter().flatten().map(|(user, _)| user) {
                out["device_keys"][user] = json!(self.device_keys.get(user).cloned().unwrap_or_default());
                if let Some(keys) = self.cross_signing.get(user) {
                    out["master_keys"][user] = keys["master_key"].clone();
                    out["self_signing_keys"][user] = keys["self_signing_key"].clone();
                    if user == asking {
                        out["user_signing_keys"][user] = keys["user_signing_key"].clone();
                    }
                }
            }
            out
        }

        fn handle(&mut self, req: &MockRequest) -> (u16, Value) {
            let (user, device) = whose(req);
            let body: Value = serde_json::from_str(&req.body).unwrap_or_default();
            let path = req.path.trim_start_matches("/_matrix/client/").trim_start_matches("v3/");
            let parts: Vec<&str> = path.split('/').collect();
            match (req.method.as_str(), parts.as_slice()) {
                (_, ["versions"]) => (200, json!({"versions": ["v1.1", "v1.5", "v1.11"]})),
                (_, ["account", "whoami"]) => (200, json!({"user_id": user, "device_id": device})),
                (_, ["sync"]) => {
                    let since = req.query.split('&').find_map(|p| p.strip_prefix("since="));
                    (200, self.sync(&user, &device, since.map_or(0, |s| s.parse().unwrap())))
                }
                (_, ["keys", "upload"]) => {
                    if body["device_keys"].is_object() {
                        self.device_keys
                            .entry(user.clone())
                            .or_default()
                            .insert(device.clone(), body["device_keys"].clone());
                        self.log.push(Entry::DeviceList { user: user.clone() });
                    }
                    let keys = self.one_time_keys.entry((user, device)).or_default();
                    keys.extend(body["one_time_keys"].as_object().cloned().unwrap_or_default());
                    (200, json!({"one_time_key_counts": {"signed_curve25519": keys.len()}}))
                }
                (_, ["keys", "query"]) => (200, self.query_keys(&user, &body)),
                (_, ["keys", "claim"]) => {
                    let mut claimed = json!({});
                    for (user, devices) in body["one_time_keys"].as_object().into_iter().flatten() {
                        for device in devices.as_object().into_iter().flatten().map(|(device, _)| device) {
                            let keys = self.one_time_keys.entry((user.clone(), device.clone())).or_default();
                            if let Some(id) = keys.keys().next().cloned() {
                                claimed[user][device][&id] = keys.remove(&id).unwrap();
                            }
                        }
                    }
                    (200, json!({"one_time_keys": claimed}))
                }
                (_, ["keys", "device_signing", "upload"]) => self.upload_cross_signing(user, &body),
                (_, ["keys", "signatures", "upload"]) => self.upload_signatures(&body),
                ("PUT", ["sendToDevice", kind, _]) => {
                    for (to, devices) in body["messages"].as_object().into_iter().flatten() {
                        for (device, content) in devices.as_object().into_iter().flatten() {
                            self.log.push(Entry::ToDevice {
                                user: to.clone(),
                                device: device.clone(),
                                event: json!({"type": kind, "sender": user, "content": content}),
                            });
                        }
                    }
                    (200, json!({}))
                }
                ("GET", ["user", _, "account_data", kind]) => {
                    self.account_data.get(&(user, kind.to_string())).map_or_else(missing, |c| (200, c.clone()))
                }
                ("PUT", ["user", _, "account_data", kind]) => {
                    self.account_data.insert((user.clone(), kind.to_string()), body.clone());
                    self.log.push(Entry::AccountData { user, event: json!({"type": kind, "content": body}) });
                    (200, json!({}))
                }
                ("GET", ["room_keys", "version"]) => self.backup.clone().map_or_else(missing, |b| (200, b)),
                ("POST", ["room_keys", "version"]) => {
                    let mut backup = body;
                    backup["version"] = "1".into();
                    backup["etag"] = "0".into();
                    backup["count"] = 0.into();
                    self.backup = Some(backup);
                    (200, json!({"version": "1"}))
                }
                ("PUT", ["room_keys", "keys"]) => (200, json!({"etag": "1", "count": 1})),
                ("POST", ["createRoom"]) => {
                    self.events += 1;
                    let room = format!("!room{}:example.com", self.events);
                    self.room_event(&room, &user, "m.room.create", Some(""), json!({"room_version": "11"}));
                    self.room_event(&room, &user, "m.room.member", Some(&user), json!({"membership": "join"}));
                    for state in body["initial_state"].as_array().into_iter().flatten() {
                        let kind = state["type"].as_str().unwrap();
                        self.room_event(&room, &user, kind, Some(""), state["content"].clone());
                    }
                    for invited in body["invite"].as_array().into_iter().flatten() {
                        let content = json!({"membership": "invite", "is_direct": body["is_direct"]});
                        self.room_event(&room, &user, "m.room.member", invited.as_str(), content);
                    }
                    (200, json!({"room_id": room}))
                }
                ("POST", ["join", room]) | ("POST", ["rooms", room, "join"]) => {
                    self.room_event(room, &user, "m.room.member", Some(&user), json!({"membership": "join"}));
                    (200, json!({"room_id": room}))
                }
                ("PUT", ["rooms", room, "send", kind, _]) => {
                    (200, json!({"event_id": self.room_event(room, &user, kind, None, body)}))
                }
                ("GET", ["rooms", room, "members"]) => {
                    let mut members = BTreeMap::new();
                    for event in self.room_events(room).into_iter().filter(|e| e["type"] == "m.room.member") {
                        let mut event = event.clone();
                        event["room_id"] = room.to_string().into();
                        members.insert(event["state_key"].to_string(), event);
                    }
                    (200, json!({"chunk": members.into_values().collect::<Vec<_>>()}))
                }
                _ => not_found(),
            }
        }
    }

    struct Homeserver {
        http: MockHomeserver,
        state: Arc<Mutex<State>>,
    }

    impl Homeserver {
        async fn start(password: Option<&str>) -> Self {
            let state = Arc::new(Mutex::new(State { password: password.map(Into::into), ..Default::default() }));
            let shared = state.clone();
            let http = MockHomeserver::start(move |req| shared.lock().unwrap().handle(req)).await;
            Self { http, state }
        }

        /// Logs in as `name` on `device` and keeps syncing until dropped.
        async fn device(&self, name: &str, device: &str) -> Device {
            self.device_with_recovery_key(name, device, None).await
        }

        async fn device_with_recovery_key(&self, name: &str, device: &str, key: Option<&str>) -> Device {
            let store = TempStore::new();
            let mut cfg = test_config(&self.http.url, &store);
            cfg.matrix_token = format!("{name}.{device}");
            cfg.encrypted = true;
            let matrix = MatrixBridge::new(&cfg).await.unwrap();
            let sync = matrix.spawn_sync_loop(HealthReporter::new("unused.yaml"), key.map(Into::into));
            matrix.wait_for_first_sync().await;
            Device { matrix, sync, _store: store }
        }
    }

    struct Device {
        matrix: MatrixBridge,
        sync: tokio::task::JoinHandle<()>,
        _store: TempStore,
    }

    impl Drop for Device {
        fn drop(&mut self) {
            self.sync.abort();
        }
    }

    impl Device {
        fn client(&self) -> &Client {
            self.matrix.client()
        }

        async fn verified(&self) -> bool {
            own_device_verified(self.client()).await.unwrap()
        }

        /// Gives the account cross-signing keys and signs this device.
        async fn bootstrap(&self) {
            self.client().encryption().bootstrap_cross_signing(None).await.unwrap();
            assert!(self.verified().await);
        }

        async fn session(&self, ui: &mut MockUi, options: SessionOptions) -> anyhow::Result<String> {
            let (_keep, cancel) = watch::channel(None);
            run_verification_session(&self.matrix, ui, &options, CancelToken(cancel)).await
        }
    }

    fn options(target: Option<&str>) -> SessionOptions {
        SessionOptions {
            target: target.map(|t| t.try_into().unwrap()),
            recovery_key: None,
            timeout: Duration::from_secs(20),
        }
    }

    /// Answers prompts from a script; a prompt without an answer stays open.
    #[derive(Default)]
    struct MockUi {
        answers: Vec<(PromptKind, &'static str)>,
        infos: Vec<String>,
        prompts: Vec<PromptKind>,
        auth: Option<ShortAuth>,
        on_unanswered: Option<tokio::sync::oneshot::Sender<()>>,
        on_waiting: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl MockUi {
        fn new(answers: &[(PromptKind, &'static str)]) -> Self {
            Self { answers: answers.to_vec(), ..Default::default() }
        }

        fn all_info(&self) -> String {
            self.infos.join("\n")
        }
    }

    impl VerifyUi for MockUi {
        async fn info(&mut self, text: &str) -> anyhow::Result<()> {
            self.infos.push(text.to_owned());
            if text.starts_with("Waiting for a verification request") {
                if let Some(tx) = self.on_waiting.take() {
                    let _ = tx.send(());
                }
            }
            Ok(())
        }

        async fn short_auth(&mut self, auth: &ShortAuth) -> anyhow::Result<()> {
            self.auth = Some(auth.clone());
            Ok(())
        }

        async fn prompt(&mut self, kind: PromptKind, _text: &str) -> anyhow::Result<String> {
            self.prompts.push(kind);
            match self.answers.iter().position(|(k, _)| *k == kind) {
                Some(at) => Ok(self.answers.remove(at).1.to_owned()),
                None => {
                    if let Some(tx) = self.on_unanswered.take() {
                        let _ = tx.send(());
                    }
                    std::future::pending().await
                }
            }
        }
    }

    const MATCH: (PromptKind, &str) = (PromptKind::ConfirmEmojis, "y");

    async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
        for _ in 0..500 {
            if check().await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("timed out waiting: {what}");
    }

    // --- Stage 1 ---

    #[tokio::test]
    async fn new_account_gets_keys_and_its_recovery_key_signs_a_second_device() {
        let server = Homeserver::start(Some(PASSWORD)).await;
        let first = server.device("bot", "FIRST").await;
        let mut ui = MockUi::new(&[
            (PromptKind::Password, "wrong"),
            (PromptKind::Password, PASSWORD),
            (PromptKind::CreateBackup, ""),
        ]);
        let mut short = options(None);
        short.timeout = Duration::from_millis(100);
        let err = first.session(&mut ui, short).await.unwrap_err().to_string();
        assert!(err.contains("no other device joined"), "{err}");
        assert!(first.verified().await);
        let info = ui.all_info();
        assert!(info.contains("did not accept the password"), "{info}");
        assert!(!info.contains(PASSWORD), "{info}");
        let key = info.split("safely):\n\n  ").nth(1).expect("recovery key").lines().next().unwrap().to_owned();
        assert_eq!(info.matches(&key).count(), 1, "shown once");

        // matrix.recoveryKey in the config: signed at startup without any prompt.
        let second = server.device_with_recovery_key("bot", "SECOND", Some(&key)).await;
        eventually("startup recovery", async || second.verified().await).await;

        // The same key typed at the prompt, after a wrong configured one.
        let third = server.device("bot", "THIRD").await;
        let typed: &'static str = Box::leak(key.clone().into_boxed_str());
        let mut ui = MockUi::new(&[(PromptKind::RecoveryKey, typed)]);
        let mut short = options(None);
        short.timeout = Duration::from_millis(100);
        short.recovery_key = Some(WRONG_KEY.into());
        third.session(&mut ui, short).await.unwrap_err();
        assert!(third.verified().await);
        let info = ui.all_info();
        assert!(info.contains("The recovery key did not work"), "{info}");
        assert!(info.contains("Recovery key accepted"), "{info}");
        for secret in [WRONG_KEY, key.as_str()] {
            assert!(!info.contains(secret), "{info}");
        }
    }

    #[tokio::test]
    async fn wrong_startup_recovery_key_is_tried_once() {
        let server = Homeserver::start(None).await;
        let first = server.device("bot", "FIRST").await;
        first.bootstrap().await;
        first.client().encryption().recovery().enable().await.unwrap();

        let key_reads = || {
            let requests = server.http.requests();
            requests.iter().filter(|r| r.method == "GET" && r.path.contains("m.secret_storage.key.")).count()
        };
        let before = key_reads();
        let second = server.device_with_recovery_key("bot", "SECOND", Some(WRONG_KEY)).await;
        eventually("one recovery attempt", async || key_reads() > before).await;
        let attempted = key_reads();
        let syncs = || server.http.requests_to("/_matrix/client/v3/sync").len();
        let seen = syncs();
        eventually("more syncs", async || syncs() > seen + 10).await;
        assert_eq!(key_reads(), attempted, "no retry after a permanent failure");
        assert!(!second.verified().await);
    }

    #[tokio::test]
    async fn interrupted_key_creation_is_finished_with_the_local_keys() {
        let server = Homeserver::start(None).await;
        let bot = server.device("bot", "BOT").await;
        bot.bootstrap().await;
        // As if the signature upload had never reached the server.
        let account = server.state.lock().unwrap().cross_signing[BOT]["self_signing_key"]["keys"].clone();
        let key_id = account.as_object().unwrap().keys().next().unwrap().clone();
        server.state.lock().unwrap().device_keys.get_mut(BOT).unwrap().get_mut("BOT").unwrap()["signatures"][BOT]
            .as_object_mut()
            .unwrap()
            .remove(&key_id)
            .expect("device was signed");

        let mut ui = MockUi::default();
        let mut short = options(None);
        short.timeout = Duration::from_millis(100);
        bot.session(&mut ui, short).await.unwrap_err();
        assert!(bot.verified().await);
        assert_eq!(ui.prompts, []);
    }

    // --- Stage 2 ---

    #[tokio::test]
    async fn new_device_is_verified_by_another_device_of_the_account() {
        let server = Homeserver::start(None).await;
        let old = server.device("bot", "OLD").await;
        old.bootstrap().await;
        let new = server.device("bot", "NEW").await;
        assert!(!new.verified().await);

        let mut old_ui = MockUi::new(&[MATCH]);
        let mut new_ui = MockUi::new(&[(PromptKind::RecoveryKey, ""), MATCH]);
        let (from_old, from_new) =
            tokio::join!(old.session(&mut old_ui, options(None)), new.session(&mut new_ui, options(None)));
        from_old.unwrap();
        assert_eq!(from_new.unwrap(), "This device is verified by its own account.");
        assert!(new.verified().await);
        let auth = new_ui.auth.expect("emojis shown");
        assert_eq!(auth.emojis.len(), 7);
        assert_eq!(Some(auth), old_ui.auth);
    }

    #[tokio::test]
    async fn users_verify_each_other_in_a_direct_room() {
        let server = Homeserver::start(None).await;
        let bot = server.device("bot", "BOT").await;
        let alice = server.device("alice", "PHONE").await;
        bot.bootstrap().await;
        alice.bootstrap().await;

        // The bot opens an encrypted direct room; the waiting side joins it on its own.
        let mut bot_ui = MockUi::new(&[MATCH]);
        let mut alice_ui = MockUi::new(&[MATCH]);
        let (from_bot, from_alice) = tokio::join!(
            bot.session(&mut bot_ui, options(Some(ALICE))),
            alice.session(&mut alice_ui, options(None)),
        );
        assert_eq!(from_bot.unwrap(), format!("Verified with {ALICE}."), "{:?}", bot_ui.infos);
        assert_eq!(from_alice.unwrap(), format!("Verified with {BOT}."), "{:?}", alice_ui.infos);
        assert!(alice_ui.all_info().contains("Joined the direct room"));
        assert_eq!(bot_ui.auth, alice_ui.auth);

        // With no session running, invites are left alone.
        let handlers_gone = server.device("carol", "PHONE").await;
        let room = handlers_gone.client().create_dm(BOT.try_into().unwrap()).await.unwrap();
        eventually("invite", async || !bot.client().invited_rooms().is_empty()).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(server.state.lock().unwrap().membership(room.room_id().as_str(), BOT), Some("invite"));

        // An invite from before the session is picked up, unless --user names someone else.
        let mut short = options(Some(ALICE));
        short.timeout = Duration::from_millis(300);
        bot.session(&mut MockUi::default(), short).await.unwrap_err();
        assert_eq!(server.state.lock().unwrap().membership(room.room_id().as_str(), BOT), Some("invite"));
        let mut short = options(None);
        short.timeout = Duration::from_millis(300);
        bot.session(&mut MockUi::default(), short).await.unwrap_err();
        assert_eq!(server.state.lock().unwrap().membership(room.room_id().as_str(), BOT), Some("join"));
    }

    #[tokio::test]
    async fn mismatch_verifies_nothing_and_tells_the_other_side() {
        let server = Homeserver::start(None).await;
        let old = server.device("bot", "OLD").await;
        old.bootstrap().await;
        let new = server.device("bot", "NEW").await;

        let mut old_ui = MockUi::new(&[]);
        let mut new_ui = MockUi::new(&[(PromptKind::RecoveryKey, ""), (PromptKind::ConfirmEmojis, "")]);
        let (from_old, from_new) =
            tokio::join!(old.session(&mut old_ui, options(None)), new.session(&mut new_ui, options(None)));
        let err = from_new.unwrap_err().to_string();
        assert!(err.contains("did not match"), "{err}");
        // Withdrawn while the old device was still asking its user.
        let err = from_old.unwrap_err().to_string();
        assert!(err.contains("cancelled by the other side"), "{err}");
        assert!(!new.verified().await);
    }

    #[tokio::test]
    async fn interrupt_during_the_comparison_cancels_the_other_side() {
        let server = Homeserver::start(None).await;
        let old = server.device("bot", "OLD").await;
        old.bootstrap().await;
        let new = server.device("bot", "NEW").await;

        let (asked_tx, asked) = tokio::sync::oneshot::channel();
        let (cancel_tx, cancel_rx) = watch::channel(None);
        let mut old_ui = MockUi::new(&[]);
        let mut new_ui = MockUi::new(&[(PromptKind::RecoveryKey, "")]);
        new_ui.on_unanswered = Some(asked_tx);
        let new_options = options(None);
        let (from_old, from_new, _) = tokio::join!(
            old.session(&mut old_ui, options(None)),
            run_verification_session(&new.matrix, &mut new_ui, &new_options, CancelToken(cancel_rx)),
            async {
                asked.await.unwrap();
                cancel_tx.send_replace(Some(CancelReason::User));
            },
        );
        assert_eq!(from_new.unwrap_err().to_string(), "cancelled");
        let err = from_old.unwrap_err().to_string();
        assert!(err.contains("cancelled by the other side"), "{err}");
    }

    #[tokio::test]
    async fn waiting_can_be_stopped_once_the_device_is_signed() {
        let server = Homeserver::start(None).await;
        let bot = server.device("bot", "BOT").await;
        bot.bootstrap().await;
        for (reason, ok) in [(CancelReason::User, true), (CancelReason::Shutdown, false)] {
            let (cancel_tx, cancel_rx) = watch::channel(None);
            let mut ui = MockUi::default();
            let options = options(None);
            let (result, _) = tokio::join!(
                run_verification_session(&bot.matrix, &mut ui, &options, CancelToken(cancel_rx)),
                async {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    cancel_tx.send_replace(Some(reason));
                },
            );
            assert_eq!(result.is_ok(), ok, "{result:?}");
        }
    }

    #[test]
    fn auth_stages_are_limited_to_dummy_and_password() {
        let info = |value| serde_json::from_value::<uiaa::UiaaInfo>(value).unwrap();
        let sso = json!({"stages": ["m.login.sso"]});
        let both = json!({"stages": ["m.login.password", "m.login.dummy"]});
        assert_eq!(next_auth_stage(&info(json!({"flows": [sso]}))), None);
        assert_eq!(next_auth_stage(&info(json!({"flows": [sso, both]}))), Some(uiaa::AuthType::Password));
        assert_eq!(
            next_auth_stage(&info(json!({"flows": [both], "completed": ["m.login.password"]}))),
            Some(uiaa::AuthType::Dummy)
        );
    }

    // --- Unix socket ---

    #[cfg(unix)]
    mod socket {
        use super::super::ipc::*;
        use super::*;
        use futures::FutureExt;
        use std::os::unix::fs::PermissionsExt;
        use std::path::{Path, PathBuf};
        use tokio::io::AsyncWriteExt;
        use tokio::net::{
            unix::{OwnedReadHalf, OwnedWriteHalf},
            UnixStream,
        };

        struct TempDir(PathBuf);

        impl TempDir {
            fn new() -> Self {
                let dir = std::env::temp_dir().join(format!("mgb-verify-{}", uuid::Uuid::new_v4()));
                std::fs::create_dir_all(&dir).unwrap();
                Self(dir)
            }

            fn config(&self) -> String {
                self.0.join("config.yaml").to_str().unwrap().to_owned()
            }

            fn socket(&self) -> PathBuf {
                self.0.join("verify.sock")
            }
        }

        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        struct RawClient {
            lines: LineReader<OwnedReadHalf>,
            writer: OwnedWriteHalf,
        }

        impl RawClient {
            async fn connect(path: &Path) -> Self {
                let (reader, writer) = UnixStream::connect(path).await.unwrap().into_split();
                Self { lines: LineReader::new(reader), writer }
            }

            async fn started(path: &Path) -> Self {
                let mut client = Self::connect(path).await;
                client.send(ClientMsg::Start { user: None }).await;
                client
            }

            async fn send(&mut self, msg: ClientMsg) {
                send(&mut self.writer, &msg).await.unwrap();
            }

            async fn recv(&mut self) -> Option<ServerMsg> {
                let line = timeout(Duration::from_secs(5), self.lines.next_line()).await.expect("no message");
                line.unwrap().map(|line| serde_json::from_slice(&line).unwrap())
            }

            async fn recv_error(&mut self) -> String {
                match self.recv().await {
                    Some(ServerMsg::Error { text }) => text,
                    other => panic!("expected an error, got {other:?}"),
                }
            }
        }

        fn sample_auth() -> ShortAuth {
            ShortAuth { emojis: vec![("🐶".into(), "Dog".into()); 7], decimals: (1234, 5678, 9012) }
        }

        /// Shows everything a session can show, asks once, and ends with the answer.
        fn serve_sample(path: PathBuf) -> VerifyServer {
            serve(path, |target, ui, mut cancel| {
                async move {
                    ui.info(&format!("target {target:?}")).await?;
                    ui.short_auth(&sample_auth()).await?;
                    tokio::select! {
                        biased;
                        reason = cancel.cancelled() => anyhow::bail!("{reason}"),
                        answer = ui.prompt(PromptKind::ConfirmEmojis, "match? ") => Ok(format!("answer {}", answer?)),
                    }
                }
                .boxed()
            })
            .unwrap()
        }

        #[test]
        fn socket_path_follows_the_config_name() {
            for (config, socket) in [
                ("config.yaml", "./verify.sock"),
                ("/data/config.yaml", "/data/verify.sock"),
                ("nested/dir/config.yaml", "nested/dir/verify.sock"),
                ("/data/work.yaml", "/data/work.verify.sock"),
                ("work.prod.yaml", "./work.prod.verify.sock"),
            ] {
                assert_eq!(verify_socket_path_for_config(config), Path::new(socket), "{config}");
            }
        }

        #[tokio::test]
        async fn socket_is_private_and_removed_on_shutdown() {
            let dir = TempDir::new();
            let server = serve_sample(dir.socket());
            let mode = std::fs::metadata(dir.socket()).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
            server.shutdown().await;
            assert!(!dir.socket().exists());
        }

        #[tokio::test]
        async fn stale_socket_is_replaced_but_an_active_one_is_kept() {
            let dir = TempDir::new();
            drop(std::os::unix::net::UnixListener::bind(dir.socket()).unwrap());
            assert!(dir.socket().exists());
            assert!(connect(&dir.config()).await.unwrap().is_none(), "stale socket means no bridge");

            let _server = serve_sample(dir.socket());
            let err = bind(&dir.socket()).unwrap_err().to_string();
            assert!(err.contains("already listening"), "{err}");
            let mut client = RawClient::started(&dir.socket()).await;
            assert!(matches!(client.recv().await, Some(ServerMsg::Info { .. })), "first server still works");
        }

        #[tokio::test]
        async fn other_files_at_the_socket_path_are_untouched() {
            let dir = TempDir::new();
            std::fs::write(dir.socket(), "precious").unwrap();
            let err = bind(&dir.socket()).unwrap_err().to_string();
            assert!(err.contains("not a socket"), "{err}");
            assert_eq!(std::fs::read_to_string(dir.socket()).unwrap(), "precious");

            std::fs::remove_file(dir.socket()).unwrap();
            std::os::unix::fs::symlink(dir.0.join("elsewhere"), dir.socket()).unwrap();
            bind(&dir.socket()).unwrap_err();
            assert!(std::fs::symlink_metadata(dir.socket()).unwrap().file_type().is_symlink());
        }

        #[tokio::test]
        async fn second_client_is_told_the_session_is_busy() {
            let dir = TempDir::new();
            let _server = serve_sample(dir.socket());
            let mut first = RawClient::started(&dir.socket()).await;
            first.recv().await.unwrap();

            let mut second = RawClient::started(&dir.socket()).await;
            let err = second.recv_error().await;
            assert!(err.contains("already running"), "{err}");
            assert_eq!(second.recv().await, None, "closed");

            // The slot is free again after the first client leaves.
            drop(first);
            eventually("free slot", async || {
                let mut client = RawClient::started(&dir.socket()).await;
                matches!(client.recv().await, Some(ServerMsg::Info { .. }))
            })
            .await;
        }

        #[tokio::test]
        async fn client_shows_the_session_and_returns_answers() {
            let dir = TempDir::new();
            let _server = serve_sample(dir.socket());
            let mut ui = MockUi::new(&[(PromptKind::ConfirmEmojis, "yes")]);
            let stream = connect(&dir.config()).await.unwrap().unwrap();
            run_client(stream, &mut ui, Some(ALICE.try_into().unwrap()), std::future::pending()).await.unwrap();
            assert_eq!(ui.auth, Some(sample_auth()));
            assert_eq!(ui.infos, [format!("target Some({ALICE:?})"), "answer yes".into()]);
        }

        #[tokio::test]
        async fn interrupted_client_cancels_the_session() {
            let dir = TempDir::new();
            let _server = serve_sample(dir.socket());
            let (asked_tx, asked) = tokio::sync::oneshot::channel();
            let mut ui = MockUi { on_unanswered: Some(asked_tx), ..Default::default() };
            let stream = connect(&dir.config()).await.unwrap().unwrap();
            let interrupt = async { asked.await.unwrap() };
            let err = run_client(stream, &mut ui, None, interrupt).await.unwrap_err();
            assert_eq!(err.to_string(), "cancelled");
        }

        #[tokio::test]
        async fn late_answers_do_not_reach_the_next_prompt() {
            let dir = TempDir::new();
            let _server = serve_sample(dir.socket());
            let mut client = RawClient::started(&dir.socket()).await;
            let id = loop {
                if let ServerMsg::Prompt { id, .. } = client.recv().await.unwrap() {
                    break id;
                }
            };
            client.send(ClientMsg::Reply { id: id + 7, text: "stale".into() }).await;
            client.send(ClientMsg::Reply { id, text: "fresh".into() }).await;
            assert_eq!(client.recv().await, Some(ServerMsg::Done { text: "answer fresh".into() }));
        }

        #[tokio::test]
        async fn malformed_and_oversized_input_ends_the_session() {
            let dir = TempDir::new();
            let _server = serve_sample(dir.socket());
            for (input, expected) in [
                (b"{\"type\":\"reply\",\"text\":\"s3cret\"}\n".to_vec(), "not a valid message"),
                (vec![b'x'; MAX_LINE + 1], "line too long"),
            ] {
                let mut client = RawClient::started(&dir.socket()).await;
                while !matches!(client.recv().await.unwrap(), ServerMsg::Prompt { .. }) {}
                client.writer.write_all(&input).await.unwrap();
                let err = client.recv_error().await;
                assert!(err.contains(expected) && !err.contains("s3cret"), "{err}");
                assert_eq!(client.recv().await, None);
            }
            let mut client = RawClient::connect(&dir.socket()).await;
            client.writer.write_all(&vec![b'x'; MAX_LINE + 1]).await.unwrap();
            assert!(client.recv_error().await.contains("line too long"));
        }

        #[tokio::test]
        async fn shutdown_ends_a_running_session() {
            let dir = TempDir::new();
            let server = serve_sample(dir.socket());
            let mut client = RawClient::started(&dir.socket()).await;
            while !matches!(client.recv().await.unwrap(), ServerMsg::Prompt { .. }) {}
            let (_, err) = tokio::join!(server.shutdown(), client.recv_error());
            assert!(err.contains("shutting down"), "{err}");
        }

        #[tokio::test]
        async fn plaintext_bridge_refuses_verification_over_the_socket() {
            let homeserver = Homeserver::start(None).await;
            let store = TempStore::new();
            let mut cfg = test_config(&homeserver.http.url, &store);
            cfg.matrix_token = "bot.BOT".into();
            let matrix = MatrixBridge::new(&cfg).await.unwrap();

            let dir = TempDir::new();
            let _server = start_verify_server(&dir.config(), matrix, None).unwrap();
            let stream = connect(&dir.config()).await.unwrap().expect("socket is bound in plaintext mode");
            let mut ui = MockUi::default();
            let err = run_client(stream, &mut ui, None, std::future::pending()).await.unwrap_err();
            assert_eq!(err.to_string(), NOT_ENCRYPTED);
        }

        #[tokio::test]
        async fn running_bridge_is_verified_through_its_socket() {
            let homeserver = Homeserver::start(None).await;
            let old = homeserver.device("bot", "OLD").await;
            old.bootstrap().await;
            let bridge = homeserver.device("bot", "BRIDGE").await;
            let dir = TempDir::new();
            let _server = start_verify_server(&dir.config(), bridge.matrix.clone(), None).unwrap();

            let stream = connect(&dir.config()).await.unwrap().unwrap();
            let mut ui = MockUi::new(&[(PromptKind::RecoveryKey, ""), MATCH]);
            let mut old_ui = MockUi::new(&[MATCH]);
            let (client, from_old) = tokio::join!(
                run_client(stream, &mut ui, None, std::future::pending()),
                old.session(&mut old_ui, options(None)),
            );
            client.unwrap();
            from_old.unwrap();
            assert!(bridge.verified().await);
            assert_eq!(ui.auth, old_ui.auth);
        }

        #[tokio::test]
        async fn without_a_bridge_the_session_runs_standalone() {
            let homeserver = Homeserver::start(None).await;
            let dir = TempDir::new();
            assert!(connect(&dir.config()).await.unwrap().is_none());
            let write = |encrypted: bool| {
                let yaml = format!(
                    "gotify:\n  url: https://gotify.example.com\n  apiToken: t\nmatrix:\n  homeserverURL: {}\n  \
                     token: bot.BOT\n  roomID: \"!r:example.com\"\n  encrypted: {encrypted}\n",
                    homeserver.http.url
                );
                std::fs::write(dir.config(), yaml).unwrap();
            };

            write(false);
            let err = run_offline(&dir.config(), &mut MockUi::default(), None, std::future::pending()).await;
            assert_eq!(err.unwrap_err().to_string(), NOT_ENCRYPTED);

            write(true);
            let mut ui = MockUi::new(&[(PromptKind::CreateBackup, "n")]);
            let (waiting_tx, waiting) = tokio::sync::oneshot::channel();
            ui.on_waiting = Some(waiting_tx);
            let interrupt = async { waiting.await.unwrap() };
            run_offline(&dir.config(), &mut ui, None, interrupt).await.unwrap();
            assert!(ui.all_info().contains("Stopped. This device is verified"), "{:?}", ui.infos);
        }
    }
}
