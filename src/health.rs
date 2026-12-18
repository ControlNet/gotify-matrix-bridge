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

        // Atomic-ish write: write temp then rename.
        let tmp_path = self.health_path.with_extension("json.tmp");
        tokio::fs::write(&tmp_path, body)
            .await
            .with_context(|| format!("writing temp health file {}", tmp_path.display()))?;
        tokio::fs::rename(&tmp_path, &self.health_path)
            .await
            .with_context(|| format!("renaming health file {}", self.health_path.display()))?;

        Ok(())
    }
}

pub fn healthcheck(config_path: &str) -> anyhow::Result<()> {
    const MAX_HEALTH_FILE_AGE_SECS: u64 = 120;
    const MAX_PONG_AGE_SECS: u64 = 120;

    let health_path = health_path_for_config(config_path);
    let data = std::fs::read_to_string(&health_path)
        .with_context(|| format!("reading health file {}", health_path.display()))?;
    let value: serde_json::Value = serde_json::from_str(&data)?;

    let joined = value
        .get("joined_rooms")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    if joined == 0 {
        anyhow::bail!("no joined rooms");
    }

    let gotify_connected = value
        .get("gotify_connected")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if !gotify_connected {
        anyhow::bail!("gotify disconnected");
    }

    let now = now_secs();
    let updated_at = value
        .get("updated_at")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    if updated_at == 0 || now.saturating_sub(updated_at) > MAX_HEALTH_FILE_AGE_SECS {
        anyhow::bail!("health file stale");
    }

    // Any traffic from Gotify (a pong or a message) proves the connection is alive.
    let last_activity = ["gotify_last_pong_at", "gotify_last_message_at"]
        .iter()
        .filter_map(|key| value.get(*key).and_then(|v| v.as_u64()))
        .max()
        .unwrap_or(0);
    if last_activity == 0 || now.saturating_sub(last_activity) > MAX_PONG_AGE_SECS {
        anyhow::bail!("gotify activity stale");
    }

    Ok(())
}

pub fn health_path_for_config(config_path: &str) -> PathBuf {
    let cfg_path = Path::new(config_path);
    let base_dir = cfg_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    base_dir.join("health.json")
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
        assert!(!path.with_extension("json.tmp").exists());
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
