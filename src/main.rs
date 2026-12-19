// matrix-sdk's async state machines exceed the default limit of 128.
#![recursion_limit = "256"]

mod config;
mod delivery;
mod gotify;
mod health;
mod matrix;
mod router;
mod template;

use crate::config::Config;
use crate::delivery::{Dispatcher, SendFn};
use crate::router::Router;
use crate::template::TemplateEngine;
use anyhow::Context;
use futures::FutureExt;
use log::{info, LevelFilter};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use std::{fs, path::Path};
use structopt::StructOpt;

#[derive(StructOpt, Debug)]
#[structopt(name = "gotify-matrix-bridge", about = "Bridge Gotify notifications into Matrix rooms.")]
struct Cli {
    /// Path to config.yaml
    #[structopt(short = "c", long = "config", default_value = "config.yaml")]
    config: String,

    /// Override log level (info, debug, warn, error)
    #[structopt(long = "log-level")]
    log_level: Option<String>,

    /// Run healthcheck and exit (0 = healthy, 1 = unhealthy)
    #[structopt(long = "healthcheck")]
    healthcheck: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Make aws-lc-rs the process-wide rustls provider so the Gotify WebSocket
    // client (which builds its ClientConfig from the default) offers the
    // post-quantum X25519MLKEM768 group first. Err only means one is already set.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let cli = Cli::from_args();
    if cli.healthcheck {
        if let Err(err) = health::healthcheck(&cli.config) {
            eprintln!("Healthcheck failed: {err:#}");
            std::process::exit(1);
        }
        return Ok(());
    }
    let created = ensure_default_files(&cli.config)?;
    if created {
        // Logging is not set up yet, so print directly.
        println!(
            "A default config was created at {}. Please edit it with your Gotify/Matrix settings and rerun.",
            cli.config
        );
        return Ok(());
    }

    let cfg = Config::load(&cli.config).context("loading config")?;
    validate_template_files(&cfg)?;
    init_logging(&cfg, cli.log_level.as_deref());

    info!("Starting gotify-matrix-bridge");

    let health = health::HealthReporter::new(&cli.config);
    health.set_matrix_sync_expected(cfg.encrypted);
    // Refresh health.json periodically so Docker healthchecks can detect hangs/stale state.
    health.start_background_writer(Duration::from_secs(5));

    let template_engine = TemplateEngine::new(cfg.template_path.clone());
    let router = Router::new(cfg.streams.clone(), cfg.matrix_room.clone());
    let matrix = matrix::MatrixBridge::new(&cfg).await?;
    matrix.start_sync(cfg.encrypted, health.clone()).await?;
    // Resolve and join all configured rooms (IDs or aliases); the refresh loop below retries.
    let rooms = configured_rooms(&cfg);
    matrix.prepare_rooms(&rooms).await;
    print_status(&cfg, &matrix).await?;
    health.set_joined_rooms(joined_rooms(&rooms, &matrix).await).await;
    // Ensure the file exists promptly (don't wait for the first ticker tick).
    health.write_once().await?;

    // Keep joined_rooms fresh and retry rooms that are not joined yet: with encryption
    // the initial sync finishes in the background, and an invite or a homeserver
    // outage at startup should heal without a restart.
    {
        let rooms = rooms.clone();
        let matrix = matrix.clone();
        let health = health.clone();
        tokio::spawn(async move {
            let period = Duration::from_secs(30);
            let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let mut joined = joined_rooms(&rooms, &matrix).await;
                let missing: Vec<String> = rooms.iter().filter(|r| !joined.contains(r)).cloned().collect();
                if !missing.is_empty() {
                    info!("Retrying {} room(s) not joined yet", missing.len());
                    matrix.prepare_rooms(&missing).await;
                    joined = joined_rooms(&rooms, &matrix).await;
                }
                health.set_joined_rooms(joined).await;
            }
        });
    }

    let send: SendFn = {
        let matrix = matrix.clone();
        Arc::new(move |room: String, text: String| {
            let matrix = matrix.clone();
            async move { matrix.send_markdown(&room, &text).await }.boxed()
        })
    };
    let dispatcher = Dispatcher::new(router, template_engine, &rooms, send, health.clone());

    gotify::listen(&cfg, |msg| dispatcher.dispatch(msg), health.clone(), shutdown_signal()?).await?;

    info!("Shutting down: draining delivery queues");
    dispatcher.shutdown(Duration::from_secs(10)).await;
    health.set_gotify_connected(false);
    health.write_once().await?;
    info!("Stopped");
    Ok(())
}

/// Completes on Ctrl-C or, on Unix, SIGTERM (what `docker stop` sends).
fn shutdown_signal() -> anyhow::Result<impl Future<Output = ()>> {
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("installing SIGTERM handler")?;
    Ok(async move {
        #[cfg(unix)]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
        info!("Shutdown signal received");
    })
}

fn init_logging(cfg: &Config, override_level: Option<&str>) {
    let level = override_level
        .and_then(|lvl| lvl.parse::<LevelFilter>().ok())
        .unwrap_or(if cfg.debug { LevelFilter::Debug } else { LevelFilter::Info });

    let logger = logging_builder(level).build();
    let max_level = logger.filter();
    log::set_boxed_logger(Box::new(CappedLogger(logger))).expect("logger initialized twice");
    log::set_max_level(max_level);
}

fn logging_builder(level: LevelFilter) -> env_logger::Builder {
    let mut builder = env_logger::Builder::from_default_env();
    builder.filter_level(level);
    builder
}

/// Drops tungstenite records above Info whatever RUST_LOG says (even a
/// `tungstenite::handshake::client=trace` directive): its trace output holds the
/// raw upgrade request, including the X-Gotify-Key header.
struct CappedLogger<L>(L);

impl<L> CappedLogger<L> {
    fn is_capped(metadata: &log::Metadata) -> bool {
        let target = metadata.target();
        metadata.level() > log::Level::Info
            && ["tungstenite", "tokio_tungstenite"].iter().any(|module| {
                target
                    .strip_prefix(module)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
            })
    }
}

impl<L: log::Log> log::Log for CappedLogger<L> {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        !Self::is_capped(metadata) && self.0.enabled(metadata)
    }

    fn log(&self, record: &log::Record) {
        if !Self::is_capped(record.metadata()) {
            self.0.log(record);
        }
    }

    fn flush(&self) {
        self.0.flush();
    }
}

/// On first run (no config yet) writes the example config and, beside it, the
/// default template. An existing config is never touched.
fn ensure_default_files(config_path: &str) -> anyhow::Result<bool> {
    let cfg_path = Path::new(config_path);
    if cfg_path.exists() {
        return Ok(false);
    }
    fs::write(cfg_path, include_str!("../example.config.yaml"))
        .with_context(|| format!("writing default config to {}", cfg_path.display()))?;

    let base_dir = cfg_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let tpl_path = base_dir.join("messageTamplate.md");
    if !tpl_path.exists() {
        fs::write(&tpl_path, include_str!("../messageTamplate.default.md"))
            .with_context(|| format!("writing default template to {}", tpl_path.display()))?;
    }
    Ok(true)
}

/// Fails startup when a configured template is missing or unreadable, instead of
/// creating it or discovering the problem on the first message.
fn validate_template_files(cfg: &Config) -> anyhow::Result<()> {
    let streams = cfg
        .streams
        .iter()
        .enumerate()
        .filter_map(|(idx, s)| s.template_path.as_deref().map(|p| (format!("streams[{idx}].template"), p)));
    for (field, path) in std::iter::once(("templatePath".to_string(), cfg.template_path.as_path())).chain(streams) {
        fs::read_to_string(path)
            .with_context(|| format!("{field}: template {} is missing or unreadable", path.display()))?;
    }
    Ok(())
}

/// Every room a message can be routed to, without duplicates.
fn configured_rooms(cfg: &Config) -> Vec<String> {
    let mut rooms: Vec<String> = Vec::new();
    for room in cfg.matrix_room.iter().chain(cfg.streams.iter().flat_map(|s| &s.rooms)) {
        if !rooms.contains(room) {
            rooms.push(room.clone());
        }
    }
    rooms
}

async fn print_status(cfg: &Config, matrix: &matrix::MatrixBridge) -> anyhow::Result<()> {
    // Gather entries: source, apps, room, status
    struct Row {
        source: String,
        apps: String,
        room: String,
        status: String,
    }
    let mut rows = Vec::new();

    if let Some(room) = &cfg.matrix_room {
        let ok = matrix.room_joined(room).await.unwrap_or(false);
        rows.push(Row {
            source: "default".into(),
            apps: "-".into(),
            room: room.clone(),
            status: if ok { "joined" } else { "not joined" }.into(),
        });
    }

    for (idx, stream) in cfg.streams.iter().enumerate() {
        let source = stream
            .name
            .clone()
            .unwrap_or_else(|| format!("stream{}", idx + 1));
        let apps = stream
            .apps
            .iter()
            .map(|a| a.to_string())
            .collect::<Vec<_>>()
            .join(",");
        for room in &stream.rooms {
            let ok = matrix.room_joined(room).await.unwrap_or(false);
            rows.push(Row {
                source: source.clone(),
                apps: apps.clone(),
                room: room.clone(),
                status: if ok { "joined" } else { "not joined" }.into(),
            });
        }
    }

    // Compute column widths
    let mut w_source = "Source".len();
    let mut w_apps = "Apps".len();
    let mut w_room = "Room".len();
    let mut w_status = "Status".len();
    for r in &rows {
        w_source = w_source.max(r.source.len());
        w_apps = w_apps.max(r.apps.len());
        w_room = w_room.max(r.room.len());
        w_status = w_status.max(r.status.len());
    }
    let sep = format!(
        "+-{}-+-{}-+-{}-+-{}-+",
        "-".repeat(w_source),
        "-".repeat(w_apps),
        "-".repeat(w_room),
        "-".repeat(w_status)
    );
    println!("{}", sep);
    println!(
        "| {source:<s_w$} | {apps:<a_w$} | {room:<r_w$} | {status:<t_w$} |",
        source = "Source",
        apps = "Apps",
        room = "Room",
        status = "Status",
        s_w = w_source,
        a_w = w_apps,
        r_w = w_room,
        t_w = w_status
    );
    println!("{}", sep);
    for r in rows {
        println!(
            "| {source:<s_w$} | {apps:<a_w$} | {room:<r_w$} | {status:<t_w$} |",
            source = r.source,
            apps = r.apps,
            room = r.room,
            status = r.status,
            s_w = w_source,
            a_w = w_apps,
            r_w = w_room,
            t_w = w_status
        );
    }
    println!("{}", sep);
    Ok(())
}

async fn joined_rooms(rooms: &[String], matrix: &matrix::MatrixBridge) -> Vec<String> {
    let mut joined = Vec::new();
    for room in rooms {
        if matrix.room_joined(room).await.unwrap_or(false) {
            joined.push(room.clone());
        }
    }
    joined
}

#[cfg(test)]
mod tests {
    use super::*;
    use log::{Level, Log, Metadata, Record};
    use std::sync::Mutex;

    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!("mgb-main-{}", uuid::Uuid::new_v4()));
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn enabled(logger: &impl Log, target: &str, level: Level) -> bool {
        logger.enabled(&Metadata::builder().target(target).level(level).build())
    }

    /// Enables everything and records the target of each record it receives.
    #[derive(Default)]
    struct Recorder(Mutex<Vec<String>>);

    impl Log for Recorder {
        fn enabled(&self, _: &Metadata) -> bool {
            true
        }

        fn log(&self, record: &Record) {
            self.0.lock().unwrap().push(format!("{} {}", record.level(), record.target()));
        }

        fn flush(&self) {}
    }

    #[test]
    fn trace_logging_never_shows_tungstenite_handshake() {
        let logger = CappedLogger(logging_builder(LevelFilter::Trace).build());
        assert!(!enabled(&logger, "tungstenite::handshake::client", Level::Trace));
        assert!(!enabled(&logger, "tungstenite::handshake::client", Level::Debug));
        assert!(!enabled(&logger, "tokio_tungstenite::compat", Level::Trace));
        assert!(enabled(&logger, "tungstenite::protocol", Level::Info));
        assert!(enabled(&logger, "gotify_matrix_bridge::gotify", Level::Trace));
        // Only whole module names are capped.
        assert!(enabled(&logger, "tungstenite_like", Level::Trace));
    }

    #[test]
    fn explicit_handshake_trace_directive_cannot_bypass_cap() {
        let mut builder = logging_builder(LevelFilter::Info);
        builder.parse_filters("tungstenite::handshake::client=trace,tokio_tungstenite=trace");
        let inner = builder.build();
        // The directive alone would let the handshake request through.
        assert!(enabled(&inner, "tungstenite::handshake::client", Level::Trace));

        let logger = CappedLogger(inner);
        for level in [Level::Trace, Level::Debug] {
            assert!(!enabled(&logger, "tungstenite::handshake::client", level));
            assert!(!enabled(&logger, "tokio_tungstenite", level));
        }
        assert!(enabled(&logger, "tungstenite::handshake::client", Level::Info));
    }

    #[test]
    fn capped_records_are_never_forwarded() {
        let logger = CappedLogger(Recorder::default());
        for (level, target) in [
            (Level::Trace, "tungstenite::handshake::client"),
            (Level::Debug, "tungstenite::handshake::client"),
            (Level::Trace, "tokio_tungstenite"),
            (Level::Info, "tungstenite::handshake::client"),
            (Level::Trace, "gotify_matrix_bridge"),
        ] {
            logger.log(&Record::builder().args(format_args!("Request: X-Gotify-Key: secret")).level(level).target(target).build());
        }
        assert_eq!(
            *logger.0 .0.lock().unwrap(),
            ["INFO tungstenite::handshake::client", "TRACE gotify_matrix_bridge"]
        );
    }

    #[test]
    fn first_run_writes_config_and_template_beside_it() {
        let dir = TempDir::new();
        let config = dir.0.join("nested/config.yaml");
        fs::create_dir_all(config.parent().unwrap()).unwrap();

        assert!(ensure_default_files(config.to_str().unwrap()).unwrap());
        assert!(config.exists());
        let template = dir.0.join("nested/messageTamplate.md");
        assert_eq!(
            fs::read_to_string(&template).unwrap(),
            include_str!("../messageTamplate.default.md")
        );
    }

    #[test]
    fn existing_config_creates_nothing() {
        let dir = TempDir::new();
        let config = dir.0.join("config.yaml");
        fs::write(&config, "existing").unwrap();

        assert!(!ensure_default_files(config.to_str().unwrap()).unwrap());
        assert_eq!(fs::read_to_string(&config).unwrap(), "existing");
        assert!(!dir.0.join("messageTamplate.md").exists());
    }

    fn config_with_templates(dir: &Path, stream_template: Option<&str>) -> Config {
        let stream = config::StreamSection {
            name: None,
            apps: vec![1],
            rooms: vec!["!a:x".into()],
            template_path: stream_template.map(|t| dir.join(t)),
        };
        Config {
            gotify_url: "wss://gotify.example.com".into(),
            gotify_token: "t".into(),
            matrix_homeserver: "https://matrix.example.com".into(),
            matrix_domain: "example.com".into(),
            matrix_username: "bot".into(),
            matrix_token: "t".into(),
            matrix_room: Some("!a:x".into()),
            encrypted: false,
            device_id: "MGBRIDGE".into(),
            store_path: dir.join("store"),
            streams: vec![stream],
            debug: false,
            template_path: dir.join("default.md"),
        }
    }

    #[test]
    fn template_validation_requires_every_template() {
        let dir = TempDir::new();
        fs::write(dir.0.join("default.md"), "[TITLE]").unwrap();
        validate_template_files(&config_with_templates(&dir.0, None)).unwrap();

        let err = validate_template_files(&config_with_templates(&dir.0, Some("custom.md"))).unwrap_err();
        assert!(format!("{err:#}").contains("streams[0].template"));
        assert!(!dir.0.join("custom.md").exists(), "validation must not create templates");

        fs::remove_file(dir.0.join("default.md")).unwrap();
        let err = validate_template_files(&config_with_templates(&dir.0, None)).unwrap_err();
        assert!(format!("{err:#}").contains("templatePath"));
    }

    #[test]
    fn configured_rooms_are_deduplicated_in_order() {
        let dir = TempDir::new();
        let mut cfg = config_with_templates(&dir.0, None);
        cfg.streams[0].rooms.push("#b:x".into());
        assert_eq!(configured_rooms(&cfg), ["!a:x", "#b:x"]);
    }
}
