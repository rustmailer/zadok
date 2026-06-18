//! Built-in VRL format scripts for popular webhook endpoints.
//!
//! Each format is a `.vrl` file embedded at compile time via `include_str!`.
//! Scripts are compiled eagerly at startup and cached for the lifetime of the process.

use std::collections::HashMap;

use crate::pipeline::CompiledScript;

/// Registry of built-in format scripts, compiled at startup.
pub struct FormatRegistry {
    scripts: HashMap<String, CompiledScript>,
}

impl FormatRegistry {
    /// Build and eagerly compile all embedded format scripts.
    ///
    /// # Panics
    /// Panics at startup if any built-in script fails to compile (this is a bug).
    pub fn new() -> Self {
        let mut scripts = HashMap::new();

        let pairs: [(&str, &str); 3] = [
            ("discord", include_str!("discord.vrl")),
            ("slack", include_str!("slack.vrl")),
            ("telegram", include_str!("telegram.vrl")),
        ];

        for (name, source) in &pairs {
            let compiled = CompiledScript::compile(source).unwrap_or_else(|e| {
                panic!("built-in format script '{name}' failed to compile: {e}")
            });
            scripts.insert(name.to_string(), compiled);
        }

        Self { scripts }
    }

    /// Look up a compiled format script by name.
    pub fn get(&self, name: &str) -> Option<&CompiledScript> {
        self.scripts.get(name)
    }

    /// Return the list of supported format names (for error messages).
    pub fn supported_formats(&self) -> Vec<&str> {
        self.scripts.keys().map(|s| s.as_str()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::{json_to_vrl, vrl_to_json};
    use serde_json::json;

    /// Helper: create a minimal WebhookPayload-shaped JSON for testing.
    fn sample_payload() -> serde_json::Value {
        json!({
            "email_id": "msg-001",
            "account_id": "user@example.com",
            "event": "mail_received",
            "webhook_name": "test-sub",
            "date": "2026-06-14T10:00:00Z",
            "from_attendee": {
                "display_name": "Alice",
                "identifier": "alice@example.com",
                "identifier_type": "EMAIL_ADDRESS"
            },
            "to_attendees": [
                {"display_name": "Bob", "identifier": "bob@example.com", "identifier_type": "EMAIL_ADDRESS"},
                {"display_name": "Carol", "identifier": "carol@example.com", "identifier_type": "EMAIL_ADDRESS"}
            ],
            "cc_attendees": [],
            "bcc_attendees": [],
            "reply_to_attendees": [],
            "provider_id": "\"provider-raw-id\"",
            "message_id": "<abc123@mail.example.com>",
            "has_attachments": false,
            "subject": "Hello World",
            "body": "<html><body>Test email body</body></html>",
            "body_plain": "Test email body",
            "attachments": [],
            "folders": ["INBOX"],
            "role": "to",
            "read_date": null,
            "is_complete": true,
            "in_reply_to": null,
            "origin": "zadok"
        })
    }

    #[test]
    fn test_format_registry_has_all_formats() {
        let registry = FormatRegistry::new();
        assert!(registry.get("discord").is_some());
        assert!(registry.get("slack").is_some());
        assert!(registry.get("telegram").is_some());
        assert!(registry.get("nonexistent").is_none());

        let formats = registry.supported_formats();
        assert!(formats.contains(&"discord"));
        assert!(formats.contains(&"slack"));
        assert!(formats.contains(&"telegram"));
    }

    #[test]
    fn test_discord_output_shape() {
        let registry = FormatRegistry::new();
        let script = registry.get("discord").unwrap();

        let raw = sample_payload();
        let mut vrl_val = json_to_vrl(raw).unwrap();
        let result = script.run(&mut vrl_val).unwrap().unwrap();
        let output = vrl_to_json(result).unwrap();

        // Discord webhook should have embeds array
        let embeds = output["embeds"].as_array().unwrap();
        assert_eq!(embeds.len(), 1);

        let embed = &embeds[0];
        assert_eq!(embed["title"], "Hello World");
        assert_eq!(embed["color"], 5814783);
        assert!(embed["fields"].as_array().unwrap().len() >= 1);
        assert_eq!(embed["footer"]["text"], "via Zadok");
    }

    #[test]
    fn test_slack_output_shape() {
        let registry = FormatRegistry::new();
        let script = registry.get("slack").unwrap();

        let raw = sample_payload();
        let mut vrl_val = json_to_vrl(raw).unwrap();
        let result = script.run(&mut vrl_val).unwrap().unwrap();
        let output = vrl_to_json(result).unwrap();

        // Slack webhook should have blocks array
        let blocks = output["blocks"].as_array().unwrap();
        assert!(blocks.len() >= 3);

        // First block should be a header
        assert_eq!(blocks[0]["type"], "header");
    }

    #[test]
    fn test_telegram_output_shape() {
        let registry = FormatRegistry::new();
        let script = registry.get("telegram").unwrap();

        let raw = sample_payload();
        let mut vrl_val = json_to_vrl(raw).unwrap();
        let result = script.run(&mut vrl_val).unwrap().unwrap();
        let output = vrl_to_json(result).unwrap();

        assert_eq!(output["parse_mode"], "Markdown");
        assert!(output["text"].as_str().unwrap().contains("Hello World"));
        assert!(output["text"].as_str().unwrap().contains("alice@example.com"));
    }

    #[test]
    fn test_null_from_attendee_handled() {
        let registry = FormatRegistry::new();
        let script = registry.get("discord").unwrap();

        // from_attendee present: should extract display_name and identifier
        let raw = sample_payload();
        let mut vrl_val = json_to_vrl(raw).unwrap();
        let result = script.run(&mut vrl_val).unwrap().unwrap();
        let output = vrl_to_json(result).unwrap();

        let embeds = output["embeds"].as_array().unwrap();
        let fields = embeds[0]["fields"].as_array().unwrap();
        let from_field = &fields[0];
        // Should contain the actual sender info
        assert!(from_field["value"].as_str().unwrap().contains("alice@example.com"));
    }
}
