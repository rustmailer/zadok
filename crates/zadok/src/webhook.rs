//! Unified Webhook Payload, fields aligned with Unipile.
//!
//! Raw mail received from Gmail / Outlook is converted to this structure
//! before being fed into the Pipeline and Dispatcher,
//! so downstream consumers don't need to care about provider differences.

use serde::Serialize;

// ─── Sub-structures ──────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize)]
pub struct Attendee {
    pub display_name: String,
    pub identifier: String,
    pub identifier_type: String, // "EMAIL_ADDRESS"
}

#[derive(Debug, Clone, Serialize)]
pub struct Attachment {
    pub filename: String,
    pub content_type: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct InReplyTo {
    pub message_id: String,
    /// Previous message's provider id in the same conversation
    pub id: Option<String>,
}

// ─── Top-level Payload ─────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize)]
pub struct WebhookPayload {
    pub email_id: String,
    pub account_id: String,
    pub event: &'static str, // "mail_received" | "mail_sent" | "mail_moved"
    pub webhook_name: String,
    pub date: String,
    pub from_attendee: Option<Attendee>,
    pub to_attendees: Vec<Attendee>,
    pub cc_attendees: Vec<Attendee>,
    pub bcc_attendees: Vec<Attendee>,
    pub reply_to_attendees: Vec<Attendee>,
    /// Provider raw identifier, JSON string
    pub provider_id: String,
    /// RFC 2822 Message-ID
    pub message_id: Option<String>,
    pub has_attachments: bool,
    pub subject: String,
    /// HTML body
    pub body: String,
    /// Plain text body
    pub body_plain: String,
    pub attachments: Vec<Attachment>,
    pub folders: Vec<String>,
    pub role: String,
    pub read_date: Option<String>,
    pub is_complete: bool,
    pub in_reply_to: Option<InReplyTo>,
    pub origin: &'static str, // "zadok"
}
