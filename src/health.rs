use anyhow::Context;
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, Notify, RwLock};

#[derive(Debug)]
struct HealthState {
    started_at: u64,
    joined_rooms_count: AtomicU64,
    joined_rooms: RwLock<Vec<String>>,

    gotify_connected: AtomicBool,
    gotify_last_connected_at: AtomicU64,
    gotify_last_disconnected_at: AtomicU64,
    gotify_last_pong_at: AtomicU64,
    gotify_last_message_at: AtomicU64,

    matrix_sync_expected: AtomicBool,
    matrix_last_sync_at: AtomicU64,
    matrix_auth_failed: AtomicBool,
    matrix_consecutive_send_failures: AtomicU64,
    /// The current failure streak has an error that a working sync does not disprove.
    matrix_send_failure_permanent: AtomicBool,
    delivery_worker_healthy: AtomicBool,
}

#[derive(Clone, Debug)]
pub struct HealthReporter {
    state: Arc<HealthState>,
    health_path: PathBuf,
    write_lock: Arc<Mutex<()>>,
    // Wakes the background writer early so state transitions show up promptly.
    changed: Arc<Notify>,
}

impl HealthReporter {
    pub fn new(config_path: &str) -> Self {
        let now = now_secs();
        Self {
            state: Arc::new(HealthState {
                started_at: now,
                joined_rooms_count: AtomicU64::new(0),
                joined_rooms: RwLock::new(Vec::new()),
                gotify_connected: AtomicBool::new(false),
                gotify_last_connected_at: AtomicU64::new(0),
                gotify_last_disconnected_at: AtomicU64::new(0),
                gotify_last_pong_at: AtomicU64::new(0),
                gotify_last_message_at: AtomicU64::new(0),
                matrix_sync_expected: AtomicBool::new(false),
                matrix_last_sync_at: AtomicU64::new(0),
                matrix_auth_failed: AtomicBool::new(false),
                matrix_consecutive_send_failures: AtomicU64::new(0),
                matrix_send_failure_permanent: AtomicBool::new(false),
                delivery_worker_healthy: AtomicBool::new(true),
            }),
            health_path: health_path_for_config(config_path),
            write_lock: Arc::new(Mutex::new(())),
            changed: Arc::new(Notify::new()),
        }
    }

    pub fn start_background_writer(&self, interval: Duration) {
        let this = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = this.changed.notified() => {}
                }
                if let Err(err) = this.write_once().await {
                    log::warn!("Failed to write health file: {}", err);
                }
            }
        });
    }

    pub async fn set_joined_rooms(&self, rooms: Vec<String>) {
        self.state
            .joined_rooms_count
            .store(rooms.len() as u64, Ordering::Relaxed);
        *self.state.joined_rooms.write().await = rooms;
    }

    pub fn set_gotify_connected(&self, connected: bool) {
        self.state
            .gotify_connected
            .store(connected, Ordering::Relaxed);
        let now = now_secs();
        if connected {
            self.state
                .gotify_last_connected_at
                .store(now, Ordering::Relaxed);
            // Treat a successful connect as activity for the pong timer.
            self.state.gotify_last_pong_at.store(now, Ordering::Relaxed);
        } else {
            self.state
                .gotify_last_disconnected_at
                .store(now, Ordering::Relaxed);
        }
        self.changed.notify_one();
    }

    pub fn mark_gotify_pong(&self) {
        self.state
            .gotify_last_pong_at
            .store(now_secs(), Ordering::Relaxed);
    }

    pub fn mark_gotify_message(&self) {
        self.state
            .gotify_last_message_at
            .store(now_secs(), Ordering::Relaxed);
    }

    /// Whether a background Matrix sync loop runs (encrypted mode), so the
    /// healthcheck should require recent syncs.
    pub fn set_matrix_sync_expected(&self, expected: bool) {
        self.state.matrix_sync_expected.store(expected, Ordering::Relaxed);
    }

    /// The homeserver answers again, so a streak of only transient send failures is
    /// over too, without waiting for the next message to prove it.
    pub fn mark_matrix_sync_ok(&self) {
        self.state.matrix_last_sync_at.store(now_secs(), Ordering::Relaxed);
        self.state.matrix_auth_failed.store(false, Ordering::Relaxed);
        if !self.state.matrix_send_failure_permanent.load(Ordering::Relaxed) {
            self.state.matrix_consecutive_send_failures.store(0, Ordering::Relaxed);
        }
    }

    /// The homeserver rejected the access token; only a config change fixes this.
    pub fn set_matrix_auth_failed(&self, failed: bool) {
        self.state.matrix_auth_failed.store(failed, Ordering::Relaxed);
        self.changed.notify_one();
    }

    pub fn mark_matrix_send_ok(&self) {
        self.state.matrix_consecutive_send_failures.store(0, Ordering::Relaxed);
        self.state.matrix_send_failure_permanent.store(false, Ordering::Relaxed);
    }

    pub fn mark_matrix_send_failure(&self, is_auth_error: bool, is_transient: bool) {
        // Set before counting, so a concurrent sync cannot clear this failure.
        if !is_transient {
            self.state.matrix_send_failure_permanent.store(true, Ordering::Relaxed);
        }
        self.state
            .matrix_consecutive_send_failures
            .fetch_add(1, Ordering::Relaxed);
        if is_auth_error {
            self.set_matrix_auth_failed(true);
        }
    }

    pub fn set_delivery_worker_healthy(&self, healthy: bool) {
        self.state.delivery_worker_healthy.store(healthy, Ordering::Relaxed);
        self.changed.notify_one();
    }

    #[cfg(test)]
    pub fn delivery_worker_healthy(&self) -> bool {
        self.state.delivery_worker_healthy.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub fn matrix_consecutive_send_failures(&self) -> u64 {
        self.state.matrix_consecutive_send_failures.load(Ordering::Relaxed)
    }

    pub async fn write_once(&self) -> anyhow::Result<()> {
        // Serialize writes to avoid races between the background writer and any on-demand write.
        let _guard = self.write_lock.lock().await;

        let updated_at = now_secs();
        let joined_rooms = self.state.joined_rooms_count.load(Ordering::Relaxed);
        let rooms = self.state.joined_rooms.read().await.clone();

        let payload = serde_json::json!({
            // Backward-compatible fields.
            "joined_rooms": joined_rooms,
            "rooms": rooms,

            // Gotify connection status.
            "gotify_connected": self.state.gotify_connected.load(Ordering::Relaxed),
            "gotify_last_connected_at": self.state.gotify_last_connected_at.load(Ordering::Relaxed),
            "gotify_last_disconnected_at": self.state.gotify_last_disconnected_at.load(Ordering::Relaxed),
            "gotify_last_pong_at": self.state.gotify_last_pong_at.load(Ordering::Relaxed),
            "gotify_last_message_at": self.state.gotify_last_message_at.load(Ordering::Relaxed),

            // Matrix sync/send status and delivery workers.
            "matrix_sync_expected": self.state.matrix_sync_expected.load(Ordering::Relaxed),
            "matrix_last_sync_at": self.state.matrix_last_sync_at.load(Ordering::Relaxed),
            "matrix_auth_failed": self.state.matrix_auth_failed.load(Ordering::Relaxed),
            "matrix_consecutive_send_failures": self.state.matrix_consecutive_send_failures.load(Ordering::Relaxed),
            "delivery_worker_healthy": self.state.delivery_worker_healthy.load(Ordering::Relaxed),

            // Meta.
            "started_at": self.state.started_at,
            "updated_at": updated_at,
        });

        let body = serde_json::to_string_pretty(&payload)?;
        if let Some(parent) = self.health_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("creating health dir {}", parent.display()))?;
        }

        // Atomic write: write a temp file then rename. The PID keeps two processes
        // sharing a directory from clobbering each other's temp file.
        let tmp_path = tmp_path_for(&self.health_path);
        tokio::fs::write(&tmp_path, body)
            .await
            .with_context(|| format!("writing temp health file {}", tmp_path.display()))?;
        tokio::fs::rename(&tmp_path, &self.health_path)
            .await
            .with_context(|| format!("renaming health file {}", self.health_path.display()))?;

        Ok(())
    }
}

const MAX_HEALTH_FILE_AGE_SECS: u64 = 120;
const MAX_PONG_AGE_SECS: u64 = 120;
const MAX_MATRIX_SYNC_AGE_SECS: u64 = 180;
const MAX_CONSECUTIVE_SEND_FAILURES: u64 = 5;
/// Timestamps further than this in the future mean a broken clock or a forged file.
const MAX_CLOCK_SKEW_SECS: u64 = 60;

pub fn healthcheck(config_path: &str) -> anyhow::Result<()> {
    let health_path = health_path_for_config(config_path);
    let data = std::fs::read_to_string(&health_path)
        .with_context(|| format!("reading health file {}", health_path.display()))?;
    let value: serde_json::Value = serde_json::from_str(&data)?;
    let u64_field = |key: &str| value.get(key).and_then(|v| v.as_u64());
    let bool_field = |key: &str| value.get(key).and_then(|v| v.as_bool());

    if u64_field("joined_rooms").unwrap_or(0) == 0 {
        anyhow::bail!("no joined rooms");
    }

    if !bool_field("gotify_connected").unwrap_or(false) {
        anyhow::bail!("gotify disconnected");
    }

    let now = now_secs();
    check_fresh("health file", u64_field("updated_at").unwrap_or(0), now, MAX_HEALTH_FILE_AGE_SECS)?;

    // Any traffic from Gotify (a pong or a message) proves the connection is alive.
    let last_activity = ["gotify_last_pong_at", "gotify_last_message_at"]
        .iter()
        .filter_map(|key| u64_field(key))
        .max()
        .unwrap_or(0);
    check_fresh("gotify activity", last_activity, now, MAX_PONG_AGE_SECS)?;

    // Fields below were added later; when absent the check passes, so health
    // files from older versions keep working.
    if bool_field("matrix_auth_failed") == Some(true) {
        anyhow::bail!("matrix access token rejected");
    }
    if bool_field("delivery_worker_healthy") == Some(false) {
        anyhow::bail!("delivery worker stopped");
    }
    let send_failures = u64_field("matrix_consecutive_send_failures").unwrap_or(0);
    if send_failures >= MAX_CONSECUTIVE_SEND_FAILURES {
        anyhow::bail!("{send_failures} consecutive matrix send failures");
    }
    if bool_field("matrix_sync_expected") == Some(true) {
        // Before the first sync completes, count from process start.
        let last_sync = match u64_field("matrix_last_sync_at").unwrap_or(0) {
            0 => u64_field("started_at").unwrap_or(0),
            ts => ts,
        };
        check_fresh("matrix sync", last_sync, now, MAX_MATRIX_SYNC_AGE_SECS)?;
    }

    Ok(())
}

/// Fails when `ts` is unset, older than `max_age`, or too far in the future.
fn check_fresh(what: &str, ts: u64, now: u64, max_age: u64) -> anyhow::Result<()> {
    if ts == 0 {
        anyhow::bail!("{what} stale");
    }
    if ts.checked_sub(now).is_some_and(|ahead| ahead > MAX_CLOCK_SKEW_SECS) {
        anyhow::bail!("{what} timestamp is in the future");
    }
    if now.checked_sub(ts).is_some_and(|age| age > max_age) {
        anyhow::bail!("{what} stale");
    }
    Ok(())
}

/// `config.yaml` keeps the historical `health.json` (the Docker image relies on
/// it); any other config name gets `<stem>.health.json`, so several configs can
/// share one directory.
pub fn health_path_for_config(config_path: &str) -> PathBuf {
    let cfg_path = Path::new(config_path);
    let base_dir = cfg_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    match cfg_path.file_name().and_then(|n| n.to_str()) {
        Some("config.yaml") | None => base_dir.join("health.json"),
        Some(_) => {
            let stem = cfg_path.file_stem().unwrap_or_default().to_string_lossy();
            base_dir.join(format!("{stem}.health.json"))
        }
    }
}

fn tmp_path_for(health_path: &Path) -> PathBuf {
    let name = health_path.file_name().unwrap_or_default().to_string_lossy();
    health_path.with_file_name(format!("{name}.{}.tmp", std::process::id()))
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}


#[cfg(test)]
mod tests {
    use super::*;

    /// Temporary directory holding a config path; removed on drop.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!("mgb-health-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn config_path(&self) -> String {
            self.0.join("config.yaml").to_string_lossy().into_owned()
        }

        fn write_health(&self, value: serde_json::Value) -> String {
            let config = self.config_path();
            std::fs::write(health_path_for_config(&config), value.to_string()).unwrap();
            config
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn healthy_value(now: u64) -> serde_json::Value {
        serde_json::json!({
            "joined_rooms": 1,
            "rooms": ["!room:example.org"],
            "gotify_connected": true,
            "gotify_last_pong_at": now,
            "gotify_last_message_at": 0,
            "updated_at": now,
        })
    }

    fn check_with(edit: impl FnOnce(&mut serde_json::Value)) -> anyhow::Result<()> {
        let dir = TempDir::new();
        let mut value = healthy_value(now_secs());
        edit(&mut value);
        let config = dir.write_health(value);
        healthcheck(&config)
    }

    fn err_text(result: anyhow::Result<()>) -> String {
        format!("{:#}", result.expect_err("expected unhealthy"))
    }

    #[test]
    fn healthy_state_passes() {
        check_with(|_| {}).unwrap();
    }

    #[test]
    fn missing_file_fails() {
        let dir = TempDir::new();
        assert!(err_text(healthcheck(&dir.config_path())).contains("reading health file"));
    }

    #[test]
    fn zero_joined_rooms_fails() {
        let res = check_with(|v| v["joined_rooms"] = 0.into());
        assert!(err_text(res).contains("no joined rooms"));
    }

    #[test]
    fn gotify_disconnected_fails() {
        let res = check_with(|v| v["gotify_connected"] = false.into());
        assert!(err_text(res).contains("gotify disconnected"));
    }

    #[test]
    fn stale_updated_at_fails() {
        let res = check_with(|v| v["updated_at"] = (now_secs() - 600).into());
        assert!(err_text(res).contains("health file stale"));
    }

    #[test]
    fn stale_pong_and_message_fails() {
        let res = check_with(|v| {
            let old = now_secs() - 600;
            v["gotify_last_pong_at"] = old.into();
            v["gotify_last_message_at"] = old.into();
        });
        assert!(err_text(res).contains("gotify activity stale"));
    }

    #[test]
    fn fresh_message_keeps_healthy_when_pong_is_old() {
        check_with(|v| {
            v["gotify_last_pong_at"] = (now_secs() - 600).into();
            v["gotify_last_message_at"] = now_secs().into();
        })
        .unwrap();
    }

    #[test]
    fn future_updated_at_fails() {
        let res = check_with(|v| v["updated_at"] = (now_secs() + 3600).into());
        assert!(err_text(res).contains("health file timestamp is in the future"));
    }

    #[test]
    fn future_gotify_activity_fails() {
        let res = check_with(|v| v["gotify_last_pong_at"] = (now_secs() + 3600).into());
        assert!(err_text(res).contains("gotify activity timestamp is in the future"));
    }

    #[test]
    fn small_clock_skew_is_tolerated() {
        check_with(|v| v["updated_at"] = (now_secs() + 30).into()).unwrap();
    }

    #[test]
    fn huge_timestamp_does_not_overflow() {
        let res = check_with(|v| v["updated_at"] = u64::MAX.into());
        assert!(err_text(res).contains("in the future"));
    }

    #[test]
    fn matrix_auth_failure_fails() {
        let res = check_with(|v| v["matrix_auth_failed"] = true.into());
        assert!(err_text(res).contains("matrix access token rejected"));
    }

    #[test]
    fn dead_delivery_worker_fails() {
        let res = check_with(|v| v["delivery_worker_healthy"] = false.into());
        assert!(err_text(res).contains("delivery worker stopped"));
    }

    #[test]
    fn repeated_send_failures_fail() {
        check_with(|v| v["matrix_consecutive_send_failures"] = 4.into()).unwrap();
        let res = check_with(|v| v["matrix_consecutive_send_failures"] = 5.into());
        assert!(err_text(res).contains("5 consecutive matrix send failures"));
    }

    #[test]
    fn stale_matrix_sync_fails_only_when_expected() {
        let old = now_secs() - 600;
        check_with(|v| v["matrix_last_sync_at"] = old.into()).unwrap();
        let res = check_with(|v| {
            v["matrix_sync_expected"] = true.into();
            v["matrix_last_sync_at"] = old.into();
        });
        assert!(err_text(res).contains("matrix sync stale"));
    }

    #[test]
    fn future_matrix_sync_fails() {
        let res = check_with(|v| {
            v["matrix_sync_expected"] = true.into();
            v["matrix_last_sync_at"] = (now_secs() + 3600).into();
        });
        assert!(err_text(res).contains("matrix sync timestamp is in the future"));
    }

    #[test]
    fn expected_sync_before_first_sync_uses_start_time() {
        check_with(|v| {
            v["matrix_sync_expected"] = true.into();
            v["started_at"] = now_secs().into();
        })
        .unwrap();
        let res = check_with(|v| {
            v["matrix_sync_expected"] = true.into();
            v["started_at"] = (now_secs() - 600).into();
        });
        assert!(err_text(res).contains("matrix sync stale"));
    }

    #[test]
    fn health_path_for_bare_config_uses_current_dir() {
        assert_eq!(health_path_for_config("config.yaml"), Path::new("./health.json"));
    }

    #[test]
    fn health_path_for_nested_config_uses_its_dir() {
        assert_eq!(
            health_path_for_config("/data/config.yaml"),
            Path::new("/data/health.json")
        );
        assert_eq!(
            health_path_for_config("conf/config.yaml"),
            Path::new("conf/health.json")
        );
    }

    #[test]
    fn health_path_for_other_config_names_uses_stem() {
        assert_eq!(health_path_for_config("a.yaml"), Path::new("./a.health.json"));
        assert_eq!(health_path_for_config("/srv/b.yml"), Path::new("/srv/b.health.json"));
    }

    #[tokio::test]
    async fn distinct_configs_in_one_directory_have_separate_health() {
        let dir = TempDir::new();
        let a = dir.0.join("a.yaml").to_string_lossy().into_owned();
        let b = dir.0.join("b.yaml").to_string_lossy().into_owned();
        assert_ne!(health_path_for_config(&a), health_path_for_config(&b));

        let healthy = HealthReporter::new(&a);
        healthy.set_joined_rooms(vec!["!room:example.org".into()]).await;
        healthy.set_gotify_connected(true);
        healthy.write_once().await.unwrap();
        HealthReporter::new(&b).write_once().await.unwrap();

        healthcheck(&a).unwrap();
        assert!(err_text(healthcheck(&b)).contains("no joined rooms"));
    }

    #[tokio::test]
    async fn reporter_records_matrix_and_worker_state() {
        let dir = TempDir::new();
        let config = dir.config_path();
        let reporter = HealthReporter::new(&config);
        reporter.set_joined_rooms(vec!["!room:example.org".into()]).await;
        reporter.set_gotify_connected(true);
        reporter.set_matrix_sync_expected(true);
        reporter.mark_matrix_sync_ok();
        reporter.write_once().await.unwrap();
        healthcheck(&config).unwrap();

        for _ in 0..5 {
            reporter.mark_matrix_send_failure(false, false);
        }
        reporter.write_once().await.unwrap();
        assert!(err_text(healthcheck(&config)).contains("consecutive matrix send failures"));
        reporter.mark_matrix_send_ok();
        reporter.write_once().await.unwrap();
        healthcheck(&config).unwrap();

        reporter.mark_matrix_send_failure(true, false);
        reporter.write_once().await.unwrap();
        assert!(err_text(healthcheck(&config)).contains("matrix access token rejected"));
        reporter.mark_matrix_sync_ok();

        reporter.set_delivery_worker_healthy(false);
        reporter.write_once().await.unwrap();
        assert!(err_text(healthcheck(&config)).contains("delivery worker stopped"));
    }

    /// A reporter that is healthy apart from the send failures a test adds.
    async fn healthy_reporter(dir: &TempDir) -> HealthReporter {
        let reporter = HealthReporter::new(&dir.config_path());
        reporter.set_joined_rooms(vec!["!room:example.org".into()]).await;
        reporter.set_gotify_connected(true);
        reporter
    }

    async fn check_reporter(dir: &TempDir, reporter: &HealthReporter) -> anyhow::Result<()> {
        reporter.write_once().await.unwrap();
        healthcheck(&dir.config_path())
    }

    #[tokio::test]
    async fn sync_clears_transient_send_failures() {
        let dir = TempDir::new();
        let reporter = healthy_reporter(&dir).await;
        for _ in 0..5 {
            reporter.mark_matrix_send_failure(false, true);
        }
        assert!(err_text(check_reporter(&dir, &reporter).await).contains("5 consecutive matrix send failures"));

        reporter.mark_matrix_sync_ok();
        check_reporter(&dir, &reporter).await.unwrap();
    }

    #[tokio::test]
    async fn sync_keeps_a_streak_with_a_permanent_send_failure() {
        let dir = TempDir::new();
        let reporter = healthy_reporter(&dir).await;
        // One permanent failure marks the whole streak, whatever follows it.
        reporter.mark_matrix_send_failure(false, false);
        for _ in 0..4 {
            reporter.mark_matrix_send_failure(false, true);
        }
        reporter.mark_matrix_sync_ok();
        assert!(err_text(check_reporter(&dir, &reporter).await).contains("5 consecutive matrix send failures"));

        reporter.mark_matrix_send_ok();
        check_reporter(&dir, &reporter).await.unwrap();

        // The successful send also ended the permanent state.
        reporter.mark_matrix_send_failure(false, true);
        reporter.mark_matrix_sync_ok();
        assert_eq!(reporter.matrix_consecutive_send_failures(), 0);
    }

    #[tokio::test]
    async fn write_once_round_trips_atomically() {
        let dir = TempDir::new();
        let config = dir.config_path();
        let reporter = HealthReporter::new(&config);
        reporter
            .set_joined_rooms(vec!["!room:example.org".to_string()])
            .await;
        reporter.set_gotify_connected(true);
        reporter.mark_gotify_message();

        reporter.write_once().await.unwrap();

        let path = health_path_for_config(&config);
        assert!(!tmp_path_for(&path).exists());
        let value: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(value["joined_rooms"], 1);
        assert_eq!(value["rooms"][0], "!room:example.org");
        assert_eq!(value["gotify_connected"], true);
        assert!(value["gotify_last_pong_at"].as_u64().unwrap() > 0);
        assert!(value["gotify_last_message_at"].as_u64().unwrap() > 0);
        assert!(value["gotify_last_connected_at"].as_u64().unwrap() > 0);
        healthcheck(&config).unwrap();
    }
}
