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
    pub username: String,
    pub token: String,
    #[serde(rename = "roomID")]
    pub room_id: Option<String>,
    #[serde(default)]
    pub encrypted: bool,
    #[serde(rename = "deviceID", default = "default_device_id")]
    pub device_id: String,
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

fn default_device_id() -> String {
    "MGBRIDGE".to_string()
}

fn default_store_path() -> PathBuf {
    PathBuf::from(".gotify-matrix-bridge-store")
}

#[derive(Debug, Clone)]
pub struct Config {
    pub gotify_url: String,
    pub gotify_token: String,
    pub matrix_homeserver: String,
    pub matrix_domain: String,
    pub matrix_username: String,
    pub matrix_token: String,
    pub matrix_room: Option<String>,
    pub encrypted: bool,
    pub device_id: String,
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
        if raw.matrix.username.is_empty() {
            return Err(ConfigError::Invalid("matrix.username is required".into()));
        }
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

        let domain = match raw.matrix.matrix_domain.clone() {
            Some(domain) => domain,
            None => domain_from_homeserver(&raw.matrix.homeserver_url)?,
        };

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
            matrix_domain: domain,
            matrix_username: raw.matrix.username,
            matrix_token: raw.matrix.token,
            matrix_room: raw.matrix.room_id,
            encrypted: raw.matrix.encrypted,
            device_id: raw.matrix.device_id,
            store_path: resolved_store_path,
            streams: resolved_streams,
            debug: raw.debug,
            template_path: resolved_template_path,
        })
    }

    pub fn user_id(&self) -> String {
        format!("@{}:{}", self.matrix_username, self.matrix_domain)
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
        assert_eq!(cfg.load().unwrap().user_id(), "@bot:matrix.example.com");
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
        assert_eq!(cfg.load().unwrap().user_id(), "@bot:example.com");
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
}
