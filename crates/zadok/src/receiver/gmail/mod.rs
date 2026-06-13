#![allow(dead_code)]
//! # Gmail receiver module

use base64::{engine::general_purpose::STANDARD as B64, Engine};
use serde::{Deserialize, Serialize};
use tracing::{debug, warn};

use crate::error::{InvalidInputSnafu, ProviderSnafu, AppError};

// ─── Google Pub/Sub push message structures ─────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct PubSubPushRequest {
    pub message: PubSubMessage,
    pub subscription: String,
}

#[derive(Debug, Deserialize)]
pub struct PubSubMessage {
    pub data: String,
    #[serde(rename = "messageId")]
    pub message_id: String,
    #[serde(rename = "publishTime")]
    pub publish_time: String,
}

#[derive(Debug, Serialize)]
pub struct GmailNotification {
    pub email_address: String,
    pub history_id: u64,
}

impl<'de> Deserialize<'de> for GmailNotification {
    fn deserialize<D>(d: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de;

        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Raw {
            email_address: String,
            history_id: serde_json::Value,
        }

        let raw = Raw::deserialize(d)?;
        let history_id = match &raw.history_id {
            serde_json::Value::Number(n) => {
                n.as_u64().ok_or_else(|| de::Error::custom("historyId number overflow"))?
            }
            serde_json::Value::String(s) => {
                s.parse().map_err(de::Error::custom)?
            }
            _ => return Err(de::Error::custom("historyId must be number or string")),
        };
        Ok(GmailNotification {
            email_address: raw.email_address,
            history_id,
        })
    }
}

// ─── Handler functions ──────────────────────────────────────────────────────────

pub async fn handle_pubsub_push(
    req: PubSubPushRequest,
) -> Result<GmailNotification, AppError> {
    debug!(
        message_id = %req.message.message_id,
        subscription = %req.subscription,
        "received Pub/Sub push"
    );

    let raw_bytes = B64.decode(&req.message.data).map_err(|e| {
        InvalidInputSnafu { message: format!("failed to decode Pub/Sub message data: {e}") }.build()
    })?;

    let notification: GmailNotification =
        serde_json::from_slice(&raw_bytes).map_err(|e| {
            InvalidInputSnafu { message: format!("invalid GmailNotification JSON: {e}") }.build()
        })?;

    debug!(
        email = %notification.email_address,
        history_id = notification.history_id,
        "parsed Gmail notification"
    );

    Ok(notification)
}

pub async fn verify_google_oidc_token(_token: &str) -> Result<(), AppError> {
    warn!("OIDC token verification is not yet implemented — accepting all requests in dev mode");
    Ok(())
}

/// Renews Gmail Watch subscription. Validity: 7 days.
pub async fn renew_watch(
    client: &reqwest::Client,
    email: &str,
    access_token: &str,
    topic_name: &str,
) -> Result<chrono::DateTime<chrono::Utc>, AppError> {
    let url = format!("https://gmail.googleapis.com/gmail/v1/users/{email}/watch");

    #[derive(Serialize)]
    #[allow(non_snake_case)]
    struct WatchRequest {
        topicName: String,
        labelIds: Vec<String>,
    }

    let req_body = WatchRequest {
        topicName: topic_name.to_string(),
        labelIds: vec!["INBOX".to_string()],
    };

    let resp = client
        .post(&url)
        .bearer_auth(access_token)
        .json(&req_body)
        .send()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Gmail watch: {e}") }.build())?;

    if !resp.status().is_success() {
        let body = resp.text().await.unwrap_or_default();
        return ProviderSnafu { message: format!("Gmail watch: {body}") }.fail();
    }

    #[derive(Deserialize)]
    struct WatchResponse {
        #[serde(rename = "historyId")]
        history_id: u64,
        expiration: String,
    }

    let watch_resp: WatchResponse = resp
        .json()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Gmail watch parse: {e}") }.build())?;

    let expiry_ms: i64 = watch_resp
        .expiration
        .parse()
        .map_err(|e| ProviderSnafu { message: format!("parse expiration: {e}") }.build())?;

    let expiry = chrono::DateTime::from_timestamp_millis(expiry_ms)
        .ok_or_else(|| ProviderSnafu { message: "invalid expiration timestamp".to_string() }.build())?;

    tracing::info!(
        email = %email,
        history_id = watch_resp.history_id,
        expires = %expiry.to_rfc3339(),
        "Gmail watch renewed"
    );

    Ok(expiry)
}

// ─── Fetch message content ──────────────────────────────────────────────────────

/// Fetches new message IDs since the given historyId via the history.list API.
pub async fn fetch_new_message_ids(
    client: &reqwest::Client,
    email: &str,
    access_token: &str,
    start_history_id: u64,
) -> Result<Vec<String>, AppError> {
    #[derive(Debug, Deserialize)]
    struct HistoryResponse {
        history: Option<Vec<HistoryEntry>>,
    }

    #[derive(Debug, Deserialize)]
    struct HistoryEntry {
        #[serde(rename = "messagesAdded")]
        messages_added: Option<Vec<MessageAdded>>,
    }

    #[derive(Debug, Deserialize)]
    struct MessageAdded {
        message: MessageMeta,
    }

    #[derive(Debug, Deserialize)]
    struct MessageMeta {
        id: String,
    }

    let url = format!(
        "https://gmail.googleapis.com/gmail/v1/users/{email}/history\
         ?startHistoryId={start_history_id}&historyTypes=messageAdded&maxResults=10"
    );

    let resp = client
        .get(&url)
        .bearer_auth(access_token)
        .send()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Gmail history.list: {e}") }.build())?;

    if !resp.status().is_success() {
        let body = resp.text().await.unwrap_or_default();
        return ProviderSnafu { message: format!("Gmail history.list: {body}") }.fail();
    }

    let history: HistoryResponse = resp
        .json()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Gmail history.list parse: {e}") }.build())?;

    let ids: Vec<String> = history
        .history
        .unwrap_or_default()
        .into_iter()
        .flat_map(|entry| entry.messages_added.unwrap_or_default())
        .map(|added| added.message.id)
        .collect();

    tracing::debug!(count = ids.len(), "fetched Gmail message ids from history");
    Ok(ids)
}

/// Fetches full message JSON via messages.get (format=full).
pub async fn fetch_message(
    client: &reqwest::Client,
    email: &str,
    access_token: &str,
    message_id: &str,
) -> Result<serde_json::Value, AppError> {
    let url = format!(
        "https://gmail.googleapis.com/gmail/v1/users/{email}/messages/{message_id}?format=full"
    );

    let resp = client
        .get(&url)
        .bearer_auth(access_token)
        .send()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Gmail messages.get: {e}") }.build())?;

    if !resp.status().is_success() {
        let body = resp.text().await.unwrap_or_default();
        return ProviderSnafu { message: format!("Gmail messages.get: {body}") }.fail();
    }

    resp.json()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Gmail messages.get parse: {e}") }.build())
}

// ─── Convert to unified WebhookPayload ─────────────────────────────────────────

use crate::webhook::{Attendee, InReplyTo, WebhookPayload};

/// Parses RFC 2822 address list; each entry may be `"Name" <addr>` or plain `addr`.
fn parse_address_list(raw: &str) -> Vec<Attendee> {
    raw.split(',')
        .filter_map(|s| {
            let s = s.trim();
            if s.is_empty() {
                return None;
            }
            if let Some(start) = s.find('<') {
                let name = s[..start].trim().trim_matches('"').to_string();
                let addr = s[start + 1..].trim().trim_end_matches('>').to_string();
                Some(Attendee {
                    display_name: if name.is_empty() { addr.clone() } else { name },
                    identifier: addr,
                    identifier_type: "EMAIL_ADDRESS".into(),
                })
            } else {
                Some(Attendee {
                    display_name: s.to_string(),
                    identifier: s.to_string(),
                    identifier_type: "EMAIL_ADDRESS".into(),
                })
            }
        })
        .collect()
}

/// Builds a WebhookPayload from the Gmail API messages.get (format=full) JSON response.
pub fn gmail_to_webhook(msg: &serde_json::Value, email: &str) -> WebhookPayload {
    let id = msg["id"].as_str().unwrap_or_default().to_string();
    let thread_id = msg["threadId"].as_str().unwrap_or_default().to_string();

    let headers = msg["payload"]["headers"]
        .as_array()
        .map(|a| a.iter().filter_map(|h| {
            Some((h["name"].as_str()?.to_lowercase(), h["value"].as_str()?.to_string()))
        }).collect::<Vec<_>>())
        .unwrap_or_default();

    let get_header = |name: &str| -> String {
        headers.iter()
            .find(|(k, _)| k == &name.to_lowercase())
            .map(|(_, v)| v.clone())
            .unwrap_or_default()
    };

    let from = parse_address_list(&get_header("from")).into_iter().next();
    let to = parse_address_list(&get_header("to"));
    let cc = parse_address_list(&get_header("cc"));
    let bcc = parse_address_list(&get_header("bcc"));
    let reply_to = parse_address_list(&get_header("reply-to"));
    let message_id = get_header("message-id");
    let in_reply_to_msg_id = get_header("in-reply-to");
    let subject = get_header("subject");

    let label_ids: Vec<String> = msg["labelIds"]
        .as_array()
        .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
        .unwrap_or_default();

    let role = if label_ids.iter().any(|l| l.eq_ignore_ascii_case("SENT")) {
        "sent"
    } else {
        "inbox"
    };

    let folders: Vec<String> = label_ids
        .iter()
        .filter(|l| {
            let lower = l.to_lowercase();
            lower != "unread" && lower != "important" && lower != "category_promotions"
                && lower != "category_social" && lower != "category_updates"
        })
        .cloned()
        .collect();

    let is_read = !label_ids.iter().any(|l| l.eq_ignore_ascii_case("UNREAD"));

    // Extract body
    let (body_html, body_plain) = extract_gmail_body(msg);

    let has_attachments = msg["payload"]["parts"]
        .as_array()
        .map(|parts| {
            parts.iter().any(|p| {
                p["filename"].as_str().map_or(false, |f| !f.is_empty())
            })
        })
        .unwrap_or(false);

    let attachments: Vec<crate::webhook::Attachment> = msg["payload"]["parts"]
        .as_array()
        .map(|parts| {
            parts.iter()
                .filter_map(|p| {
                    let filename = p["filename"].as_str()?.to_string();
                    if filename.is_empty() { return None; }
                    Some(crate::webhook::Attachment {
                        filename,
                        content_type: p["mimeType"].as_str().unwrap_or("application/octet-stream").into(),
                        size: p["body"]["size"].as_u64().unwrap_or(0),
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    let internal_date = msg["internalDate"]
        .as_str()
        .map(|s| {
            s.parse::<i64>().ok().and_then(|ms| {
                chrono::DateTime::from_timestamp_millis(ms)
                    .map(|dt| dt.to_rfc3339())
            })
        })
        .flatten()
        .unwrap_or_else(|| {
            chrono::Utc::now().to_rfc3339()
        });

    // provider_id stores raw message_id + thread_id for correlation
    let provider_id = serde_json::json!({
        "message_id": id,
        "thread_id": thread_id,
    })
    .to_string();

    WebhookPayload {
        email_id: id,
        account_id: email.to_string(),
        event: "mail_received",
        webhook_name: String::new(), // filled in by caller
        date: internal_date,
        from_attendee: from,
        to_attendees: to,
        cc_attendees: cc,
        bcc_attendees: bcc,
        reply_to_attendees: reply_to,
        provider_id,
        message_id: if message_id.is_empty() { None } else { Some(message_id) },
        has_attachments,
        subject,
        body: body_html,
        body_plain,
        attachments,
        folders,
        role: role.into(),
        read_date: if is_read { Some(chrono::Utc::now().to_rfc3339()) } else { None },
        is_complete: true,
        in_reply_to: if in_reply_to_msg_id.is_empty() {
            None
        } else {
            Some(InReplyTo {
                message_id: in_reply_to_msg_id,
                id: None,
            })
        },
        origin: "zadok",
    }
}

fn extract_gmail_body(msg: &serde_json::Value) -> (String, String) {
    let parts = msg["payload"]["parts"].as_array();
    let body_data = msg["payload"]["body"]["data"].as_str();

    let mut html = String::new();
    let mut plain = String::new();

    // Prefer extracting from parts
    if let Some(parts) = parts {
        for part in parts {
            let mime = part["mimeType"].as_str().unwrap_or("");
            if mime == "text/html" && html.is_empty() {
                html = decode_base64_body(part);
            } else if mime == "text/plain" && plain.is_empty() {
                plain = decode_base64_body(part);
            }
        }
    }

    // fallback: payload.body.data (single-part messages)
    if html.is_empty() && plain.is_empty() {
        if let Some(data) = body_data {
            let mime = msg["payload"]["mimeType"].as_str().unwrap_or("");
            let decoded = decode_base64_data(data);
            if mime == "text/html" {
                html = decoded;
            } else {
                plain = decoded;
            }
        }
    }

    // fallback: snippet
    if plain.is_empty() {
        plain = msg["snippet"].as_str().unwrap_or("").to_string();
    }

    (html, plain)
}

fn decode_base64_body(part: &serde_json::Value) -> String {
    part["body"]["data"]
        .as_str()
        .map(|d| decode_base64_data(d))
        .unwrap_or_default()
}

fn decode_base64_data(data: &str) -> String {
    let cleaned = data.replace('-', "+").replace('_', "/");
    B64.decode(&cleaned)
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_default()
}
