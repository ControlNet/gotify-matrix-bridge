use crate::gotify::GotifyMessage;
use anyhow::Context;
use std::fs;
use std::path::{Path, PathBuf};

/// Upper bound on a rendered message, so a template repeating `[MESSAGE]` cannot
/// multiply a large notification into an oversized Matrix event.
pub const MAX_RENDERED_BYTES: usize = 64 * 1024;

#[derive(Clone)]
pub struct TemplateEngine {
    default_path: PathBuf,
}

impl TemplateEngine {
    pub fn new(default: PathBuf) -> Self {
        Self { default_path: default }
    }

    /// Reads the template on every call so edits apply without a restart. A read
    /// error is returned rather than replaced by a built-in template, which could
    /// show fields (such as `[MESSAGE]`) the configured template leaves out.
    pub fn render(&self, msg: &GotifyMessage, override_path: Option<&Path>) -> anyhow::Result<String> {
        let path = override_path.unwrap_or(self.default_path.as_path());
        let template = fs::read_to_string(path)
            .with_context(|| format!("reading template {}", path.display()))?;
        Ok(render_template(&template, msg, MAX_RENDERED_BYTES))
    }
}

/// Replaces placeholders in a single pass over `template`. Inserted values are
/// never scanned again, so a title containing `[MESSAGE]` stays literal.
fn render_template(template: &str, msg: &GotifyMessage, max_bytes: usize) -> String {
    let app_id = msg.app_id.to_string();
    let message_id = msg.id.to_string();
    let priority = msg.priority.to_string();
    let placeholders: [(&str, &str); 5] = [
        ("[TITLE]", msg.title.as_deref().unwrap_or("(no title)")),
        ("[MESSAGE]", msg.message.as_deref().unwrap_or("")),
        ("[APP_ID]", &app_id),
        ("[MESSAGE_ID]", &message_id),
        ("[PRIORITY]", &priority),
    ];

    let mut out = String::new();
    let mut rest = template;
    while let Some(start) = rest.find('[') {
        if !push_capped(&mut out, &rest[..start], max_bytes) {
            return out;
        }
        rest = &rest[start..];
        let (value, len) = placeholders
            .iter()
            .find(|(name, _)| rest.starts_with(name))
            .map(|(name, value)| (*value, name.len()))
            .unwrap_or(("[", 1));
        if !push_capped(&mut out, value, max_bytes) {
            return out;
        }
        rest = &rest[len..];
    }
    push_capped(&mut out, rest, max_bytes);
    out
}

/// Appends as much of `s` as fits in `max_bytes`, cutting on a char boundary.
/// Returns false once the cap is reached.
fn push_capped(out: &mut String, s: &str, max_bytes: usize) -> bool {
    let room = max_bytes.saturating_sub(out.len());
    if s.len() <= room {
        out.push_str(s);
        return true;
    }
    let mut cut = room;
    while !s.is_char_boundary(cut) {
        cut -= 1;
    }
    out.push_str(&s[..cut]);
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(title: &str, body: &str) -> GotifyMessage {
        GotifyMessage {
            app_id: 3,
            id: 42,
            title: Some(title.to_string()),
            message: Some(body.to_string()),
            priority: 5,
            extras: serde_json::Value::Null,
            raw: serde_json::Value::Null,
        }
    }

    fn temp_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("mgb-template-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn replaces_every_placeholder() {
        let out = render_template(
            "[TITLE]|[MESSAGE]|[APP_ID]|[MESSAGE_ID]|[PRIORITY]|[OTHER]",
            &message("T", "body"),
            MAX_RENDERED_BYTES,
        );
        assert_eq!(out, "T|body|3|42|5|[OTHER]");
    }

    #[test]
    fn inserted_values_are_not_expanded_again() {
        let out = render_template("### [TITLE]", &message("[MESSAGE] [PRIORITY]", "secret"), MAX_RENDERED_BYTES);
        assert_eq!(out, "### [MESSAGE] [PRIORITY]");
        assert!(!out.contains("secret"));
    }

    #[test]
    fn output_is_capped_on_a_char_boundary() {
        let body = "é".repeat(MAX_RENDERED_BYTES);
        let out = render_template(&"[MESSAGE]".repeat(100), &message("T", &body), MAX_RENDERED_BYTES);
        assert!(out.len() <= MAX_RENDERED_BYTES);
        assert!(out.len() > MAX_RENDERED_BYTES - 2);
        assert!(out.chars().all(|c| c == 'é'));
    }

    #[test]
    fn render_reads_template_file() {
        let dir = temp_dir();
        let path = dir.join("t.md");
        fs::write(&path, "[TITLE]: [MESSAGE]").unwrap();
        let engine = TemplateEngine::new(path);
        assert_eq!(engine.render(&message("T", "m"), None).unwrap(), "T: m");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn missing_template_is_an_error_not_a_fallback() {
        let dir = temp_dir();
        let engine = TemplateEngine::new(dir.join("missing.md"));
        let err = engine.render(&message("T", "secret"), None).unwrap_err();
        assert!(format!("{err:#}").contains("missing.md"));
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_template_is_an_error() {
        let dir = temp_dir();
        // A directory cannot be read as a file, even by root.
        let engine = TemplateEngine::new(PathBuf::from("unused"));
        assert!(engine.render(&message("T", "secret"), Some(&dir)).is_err());
        fs::remove_dir_all(dir).unwrap();
    }
}
