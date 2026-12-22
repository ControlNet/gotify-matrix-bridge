use serde::Deserialize;
use std::{fs, path::Path, path::PathBuf};

#[derive(Debug, Deserialize, Clone)]
pub struct RawConfig {
    pub gotify: GotifySection,
    pub matrix: MatrixSection,
    #[serde(default)]
    pub streams: Vec<StreamSection>,
    #[serde(default)]
    pub debug: bool,
    #[serde(rename = "templatePath", default = "default_template_path")]
    pub template_path: PathBuf,
}

#[derive(Debug, Deserialize, Clone)]
pub struct GotifySection {
    pub url: String,
    #[serde(rename = "apiToken")]
    pub api_token: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct MatrixSection {
    #[serde(rename = "homeserverURL")]
    pub homeserver_url: String,
    #[serde(rename = "matrixDomain", default)]
    pub matrix_domain: Option<String>,
    /// Optional: when omitted, the user ID comes from the token via `whoami`.
    #[serde(default)]
    pub username: Option<String>,
    pub token: String,
    #[serde(rename = "roomID")]
    pub room_id: Option<String>,
    #[serde(default)]
    pub encrypted: bool,
    /// Optional: when omitted, the device ID comes from the token via `whoami`.
    #[serde(rename = "deviceID", default)]
    pub device_id: Option<String>,
    /// Optional: recovers the cross-signing keys and signs this device at startup.
    #[serde(rename = "recoveryKey", default)]
    pub recovery_key: Option<String>,
    #[serde(rename = "storePath", default = "default_store_path")]
    pub store_path: PathBuf,
}

#[derive(Debug, Deserialize, Clone)]
pub struct StreamSection {
    #[serde(default)]
    #[allow(dead_code)]
    pub name: Option<String>,
    pub apps: Vec<i64>,
    pub rooms: Vec<String>,
    #[serde(rename = "template")]
    pub template_path: Option<PathBuf>,
}

fn default_template_path() -> PathBuf {
    PathBuf::from("messageTamplate.md")
}

fn default_store_path() -> PathBuf {
    PathBuf::from(".gotify-matrix-bridge-store")
}

#[derive(Debug, Clone)]
pub struct Config {
    pub gotify_url: String,
    pub gotify_token: String,
    pub matrix_homeserver: String,
    /// `matrix.matrixDomain` as configured; `None` when omitted.
    pub matrix_domain: Option<String>,
    /// `@username:domain` when `matrix.username` is set, with the domain taken
    /// from `matrixDomain` or the homeserver URL; `None` to use the token's user.
    pub matrix_user_id: Option<String>,
    pub matrix_token: String,
    pub matrix_room: Option<String>,
    pub encrypted: bool,
    /// `matrix.deviceID` as configured; `None` to use the token's device.
    pub device_id: Option<String>,
    /// `matrix.recoveryKey` as configured; only used when `encrypted` is true.
    pub recovery_key: Option<String>,
    pub store_path: PathBuf,
    pub streams: Vec<StreamSection>,
    pub debug: bool,
    pub template_path: PathBuf,
}

#[derive(thiserror::Error, Debug)]
pub enum ConfigError {
    #[error("Failed to read config file: {0}")]
    Io(#[from] std::io::Error),
    #[error("Failed to parse YAML: {0}")]
    Yaml(#[from] serde_yaml::Error),
    #[error("Configuration error: {0}")]
    Invalid(String),
}

fn to_ws_scheme(url: &str) -> String {
    if let Some(rest) = url.strip_prefix("https://") {
        format!("wss://{}", rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        format!("ws://{}", rest)
    } else if url.starts_with("ws://") || url.starts_with("wss://") {
        url.to_string()
    } else {
        format!("wss://{}", url)
    }
}

/// Room references must be a room ID (`!id:server`) or an alias (`#alias:server`).
fn validate_room_ref(field: &str, room: &str) -> Result<(), ConfigError> {
    if (room.starts_with('!') || room.starts_with('#')) && room.len() > 1 {
        Ok(())
    } else {
        Err(ConfigError::Invalid(format!(
            "{field}: {room:?} must be a room ID (!...) or alias (#...)"
        )))
    }
}

/// Optional fields may be omitted, but an explicitly empty value is a mistake.
fn validate_not_blank(field: &str, value: Option<&str>) -> Result<(), ConfigError> {
    match value {
        Some(v) if v.trim().is_empty() => Err(ConfigError::Invalid(format!(
            "{field} must not be empty; set a value or remove it"
        ))),
        _ => Ok(()),
    }
}

/// Server name for the Matrix user ID: the homeserver URL's host, plus its port if given.
fn domain_from_homeserver(homeserver_url: &str) -> Result<String, ConfigError> {
    let invalid = |reason: String| {
        ConfigError::Invalid(format!(
            "matrix.homeserverURL {homeserver_url:?} {reason}; set matrix.matrixDomain or fix the URL"
        ))
    };
    let url = url::Url::parse(homeserver_url).map_err(|e| invalid(format!("is not a valid URL ({e})")))?;
    let host = url.host_str().ok_or_else(|| invalid("has no host".into()))?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    })
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let cfg_path = path.as_ref();
        let base_dir = cfg_path.parent().unwrap_or_else(|| Path::new("."));

        let buf = fs::read_to_string(cfg_path)?;
        let raw: RawConfig = serde_yaml::from_str(&buf)?;

        if raw.gotify.url.is_empty() {
            return Err(ConfigError::Invalid("gotify.url is required".into()));
        }
        if raw.gotify.api_token.is_empty() {
            return Err(ConfigError::Invalid("gotify.apiToken is required".into()));
        }
        if raw.matrix.homeserver_url.is_empty() {
            return Err(ConfigError::Invalid("matrix.homeserverURL is required".into()));
        }
        validate_not_blank("matrix.username", raw.matrix.username.as_deref())?;
        validate_not_blank("matrix.matrixDomain", raw.matrix.matrix_domain.as_deref())?;
        validate_not_blank("matrix.deviceID", raw.matrix.device_id.as_deref())?;
        validate_not_blank("matrix.recoveryKey", raw.matrix.recovery_key.as_deref())?;
        if raw.matrix.token.is_empty() {
            return Err(ConfigError::Invalid("matrix.token is required".into()));
        }
        if raw.streams.is_empty() && raw.matrix.room_id.is_none() {
            return Err(ConfigError::Invalid(
                "Provide matrix.roomID or at least one stream".into(),
            ));
        }
        if let Some(room) = &raw.matrix.room_id {
            validate_room_ref("matrix.roomID", room)?;
        }
        for (idx, stream) in raw.streams.iter().enumerate() {
            if stream.apps.is_empty() {
                return Err(ConfigError::Invalid(format!("streams[{idx}].apps must not be empty")));
            }
            if stream.rooms.is_empty() {
                return Err(ConfigError::Invalid(format!("streams[{idx}].rooms must not be empty")));
            }
            for room in &stream.rooms {
                validate_room_ref(&format!("streams[{idx}].rooms"), room)?;
            }
        }

        // Validates the homeserver URL even when the domain is not needed.
        let homeserver_domain = domain_from_homeserver(&raw.matrix.homeserver_url)?;
        let domain = raw.matrix.matrix_domain.clone().unwrap_or(homeserver_domain);
        let user_id = raw.matrix.username.as_ref().map(|name| format!("@{name}:{domain}"));

        let resolve = |p: &Path| if p.is_absolute() { p.to_path_buf() } else { base_dir.join(p) };
        let resolved_template_path = resolve(&raw.template_path);
        let resolved_store_path = resolve(&raw.matrix.store_path);

        let resolved_streams: Vec<StreamSection> = raw
            .streams
            .into_iter()
            .map(|mut s| {
                s.template_path = s.template_path.as_deref().map(resolve);
                s
            })
            .collect();

        Ok(Config {
            gotify_url: to_ws_scheme(&raw.gotify.url),
            gotify_token: raw.gotify.api_token,
            matrix_homeserver: raw.matrix.homeserver_url,
            matrix_domain: raw.matrix.matrix_domain,
            matrix_user_id: user_id,
            matrix_token: raw.matrix.token,
            matrix_room: raw.matrix.room_id,
            encrypted: raw.matrix.encrypted,
            device_id: raw.matrix.device_id,
            recovery_key: raw.matrix.recovery_key,
            store_path: resolved_store_path,
            streams: resolved_streams,
            debug: raw.debug,
            template_path: resolved_template_path,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Writes `yaml` to a fresh temp dir as config.yaml; removed on drop.
    struct TempConfig(PathBuf);

    impl TempConfig {
        fn new(yaml: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("mgb-config-{}", uuid::Uuid::new_v4()));
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("config.yaml"), yaml).unwrap();
            Self(dir)
        }

        fn load(&self) -> Result<Config, ConfigError> {
            Config::load(self.0.join("config.yaml"))
        }
    }

    impl Drop for TempConfig {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn yaml(matrix_extra: &str, streams: &str) -> String {
        format!(
            "gotify:\n  url: https://gotify.example.com\n  apiToken: tok\n\
             matrix:\n  homeserverURL: https://matrix.example.com\n  username: bot\n  token: t\n{matrix_extra}\
             {streams}"
        )
    }

    fn invalid_message(result: Result<Config, ConfigError>) -> String {
        match result {
            Err(ConfigError::Invalid(msg)) => msg,
            other => panic!("expected Invalid, got {other:?}"),
        }
    }

    const ROOM: &str = "  roomID: \"!room:example.com\"\n";

    #[test]
    fn relative_store_path_resolves_against_config_dir() {
        let cfg = TempConfig::new(&yaml(&format!("{ROOM}  storePath: store\n"), ""));
        let loaded = cfg.load().unwrap();
        assert_eq!(loaded.store_path, cfg.0.join("store"));
    }

    #[test]
    fn default_store_path_resolves_against_config_dir() {
        let cfg = TempConfig::new(&yaml(ROOM, ""));
        assert_eq!(cfg.load().unwrap().store_path, cfg.0.join(".gotify-matrix-bridge-store"));
    }

    #[test]
    fn absolute_store_path_is_kept() {
        let cfg = TempConfig::new(&yaml(&format!("{ROOM}  storePath: /var/lib/store\n"), ""));
        assert_eq!(cfg.load().unwrap().store_path, Path::new("/var/lib/store"));
    }

    #[test]
    fn domain_is_derived_from_homeserver_host() {
        let cfg = TempConfig::new(&yaml(ROOM, ""));
        assert_eq!(cfg.load().unwrap().matrix_user_id.as_deref(), Some("@bot:matrix.example.com"));
    }

    #[test]
    fn domain_ignores_trailing_slash_and_path_but_keeps_port() {
        assert_eq!(domain_from_homeserver("https://matrix.example.com/").unwrap(), "matrix.example.com");
        assert_eq!(domain_from_homeserver("https://matrix.example.com/_matrix/").unwrap(), "matrix.example.com");
        assert_eq!(domain_from_homeserver("http://localhost:8008/").unwrap(), "localhost:8008");
    }

    #[test]
    fn invalid_homeserver_url_is_rejected() {
        assert!(domain_from_homeserver("matrix.example.com").is_err());
        let cfg = TempConfig::new(&yaml(ROOM, "").replace("https://matrix.example.com", "not a url"));
        assert!(invalid_message(cfg.load()).contains("homeserverURL"));
    }

    #[test]
    fn explicit_domain_is_kept() {
        let cfg = TempConfig::new(&yaml(&format!("{ROOM}  matrixDomain: example.com\n"), ""));
        let loaded = cfg.load().unwrap();
        assert_eq!(loaded.matrix_user_id.as_deref(), Some("@bot:example.com"));
        assert_eq!(loaded.matrix_domain.as_deref(), Some("example.com"));
    }

    #[test]
    fn stream_with_empty_apps_is_rejected() {
        let cfg = TempConfig::new(&yaml("", "streams:\n  - apps: []\n    rooms: [\"!a:x\"]\n"));
        assert!(invalid_message(cfg.load()).contains("streams[0].apps"));
    }

    #[test]
    fn stream_with_empty_rooms_is_rejected() {
        let cfg = TempConfig::new(&yaml("", "streams:\n  - apps: [1]\n    rooms: []\n"));
        assert!(invalid_message(cfg.load()).contains("streams[0].rooms"));
    }

    #[test]
    fn invalid_room_refs_are_rejected() {
        for bad in ["room:x", "!", "#", ""] {
            let cfg = TempConfig::new(&yaml("", &format!("streams:\n  - apps: [1]\n    rooms: [\"{bad}\"]\n")));
            assert!(invalid_message(cfg.load()).contains("must be a room ID"), "{bad:?}");
        }
        let cfg = TempConfig::new(&yaml("  roomID: \"general\"\n", ""));
        assert!(invalid_message(cfg.load()).contains("matrix.roomID"));
    }

    #[test]
    fn valid_streams_load_with_resolved_template() {
        let cfg = TempConfig::new(&yaml(
            "",
            "streams:\n  - apps: [1]\n    rooms: [\"!a:x\", \"#b:x\"]\n    template: t.md\n",
        ));
        let loaded = cfg.load().unwrap();
        assert_eq!(loaded.streams[0].template_path.as_deref(), Some(cfg.0.join("t.md").as_path()));
    }

    const MINIMAL: &str = "gotify:\n  url: https://gotify.example.com\n  apiToken: tok\n\
                           matrix:\n  homeserverURL: https://matrix.example.com\n  token: t\n  roomID: \"!room:example.com\"\n";

    #[test]
    fn minimal_config_leaves_identity_to_whoami() {
        let loaded = TempConfig::new(MINIMAL).load().unwrap();
        assert_eq!(loaded.matrix_user_id, None);
        assert_eq!(loaded.matrix_domain, None);
        assert_eq!(loaded.device_id, None);
        assert!(!loaded.encrypted);
    }

    #[test]
    fn explicit_identity_values_are_kept() {
        let cfg = TempConfig::new(&yaml(
            &format!("{ROOM}  matrixDomain: example.com\n  deviceID: MYDEVICE\n  encrypted: true\n"),
            "",
        ));
        let loaded = cfg.load().unwrap();
        assert_eq!(loaded.matrix_user_id.as_deref(), Some("@bot:example.com"));
        assert_eq!(loaded.matrix_domain.as_deref(), Some("example.com"));
        assert_eq!(loaded.device_id.as_deref(), Some("MYDEVICE"));
        assert!(loaded.encrypted);
    }

    #[test]
    fn explicit_domain_without_username_is_kept() {
        let cfg = TempConfig::new(&format!("{MINIMAL}  matrixDomain: example.com\n"));
        let loaded = cfg.load().unwrap();
        assert_eq!(loaded.matrix_user_id, None);
        assert_eq!(loaded.matrix_domain.as_deref(), Some("example.com"));
    }

    #[test]
    fn empty_identity_values_are_rejected() {
        for (field, value) in [
            ("username", "\"\""),
            ("username", "\"  \""),
            ("matrixDomain", "\"\""),
            ("matrixDomain", "\" \""),
            ("deviceID", "\"\""),
            ("deviceID", "\"\\t\""),
        ] {
            let cfg = TempConfig::new(&format!("{MINIMAL}  {field}: {value}\n"));
            let msg = invalid_message(cfg.load());
            assert!(msg.contains(&format!("matrix.{field}")), "{field}={value}: {msg}");
        }
    }

    #[test]
    fn recovery_key_is_optional_and_never_blank() {
        assert_eq!(TempConfig::new(MINIMAL).load().unwrap().recovery_key, None);

        let cfg = TempConfig::new(&format!("{MINIMAL}  recoveryKey: EsTj 3yST y93F\n"));
        assert_eq!(cfg.load().unwrap().recovery_key.as_deref(), Some("EsTj 3yST y93F"));

        for blank in ["\"\"", "\"  \"", "\"\\t\""] {
            let cfg = TempConfig::new(&format!("{MINIMAL}  recoveryKey: {blank}\n"));
            assert!(invalid_message(cfg.load()).contains("matrix.recoveryKey"), "{blank}");
        }
    }

    #[test]
    fn example_config_recovery_key_line_is_valid_once_uncommented() {
        let example = include_str!("../example.config.yaml");
        assert_eq!(TempConfig::new(example).load().unwrap().recovery_key, None);
        let enabled = example.replace("  # recoveryKey:", "  recoveryKey:");
        assert_eq!(TempConfig::new(&enabled).load().unwrap().recovery_key.as_deref(), Some("Es..."));
    }

    #[test]
    fn invalid_homeserver_url_is_rejected_without_username() {
        for bad in ["not a url", "matrix.example.com", "unix:/run/matrix.sock"] {
            let cfg = TempConfig::new(&MINIMAL.replace("https://matrix.example.com", bad));
            assert!(invalid_message(cfg.load()).contains("homeserverURL"), "{bad:?}");
        }
    }

    #[test]
    fn example_config_parses() {
        let example = include_str!("../example.config.yaml");
        let loaded = TempConfig::new(example).load().unwrap();
        assert_eq!(loaded.matrix_user_id, None);
        assert_eq!(loaded.matrix_domain, None);
        assert_eq!(loaded.device_id, None);
        assert!(!loaded.encrypted);
        assert_eq!(loaded.streams.len(), 2);
    }
}
