#![allow(dead_code)]
//! # Outlook receiver module

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tracing::{debug, info};

use crate::error::{InvalidInputSnafu, ProviderSnafu, AppError};

// ─── Graph API notification structures ──────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct GraphNotificationCollection {
    pub value: Vec<GraphChangeNotification>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct GraphChangeNotification {
    #[serde(rename = "subscriptionId")]
    pub subscription_id: String,
    pub resource: String,
    #[serde(rename = "changeType")]
    pub change_type: String,
    #[serde(rename = "clientState")]
    pub client_state: Option<String>,
    #[serde(rename = "resourceData")]
    pub resource_data: Option<serde_json::Value>,
}

// ─── Handler functions ──────────────────────────────────────────────────────────

pub async fn handle_validation_or_notification(
    validation_token: Option<String>,
) -> Result<Option<String>, AppError> {
    if let Some(token) = validation_token {
        debug!(token_len = token.len(), "responding to Graph validation handshake");
        return Ok(Some(token));
    }
    Ok(None)
}

pub async fn parse_notifications(
    body: serde_json::Value,
) -> Result<Vec<GraphChangeNotification>, AppError> {
    let collection: GraphNotificationCollection =
        serde_json::from_value(body).map_err(|e| {
            InvalidInputSnafu { message: format!("invalid Graph notification JSON: {e}") }.build()
        })?;

    debug!(count = collection.value.len(), "parsed Graph change notifications");
    Ok(collection.value)
}

pub fn verify_client_state(
    notification: &GraphChangeNotification,
    expected: &str,
) -> Result<(), AppError> {
    match &notification.client_state {
        Some(state) if state == expected => Ok(()),
        Some(state) => InvalidInputSnafu {
            message: format!("clientState mismatch: got '{state}', expected '{expected}'"),
        }.fail(),
        None => InvalidInputSnafu {
            message: "missing clientState in notification".to_string(),
        }.fail(),
    }
}

/// Renews Graph API subscription. Maximum 3 days.
pub async fn renew_subscription(
    client: &reqwest::Client,
    subscription_id: &str,
    access_token: &str,
) -> Result<DateTime<Utc>, AppError> {
    let new_expiry = Utc::now() + chrono::Duration::days(3);

    #[derive(Serialize)]
    struct RenewBody {
        #[serde(rename = "expirationDateTime")]
        expiration_date_time: String,
    }

    let body = RenewBody {
        expiration_date_time: new_expiry.to_rfc3339(),
    };

    let url = format!("https://graph.microsoft.com/v1.0/subscriptions/{subscription_id}");

    let resp = client
        .patch(&url)
        .bearer_auth(access_token)
        .json(&body)
        .send()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Graph subscription renewal: {e}") }.build())?;

    if !resp.status().is_success() {
        let body = resp.text().await.unwrap_or_default();
        return ProviderSnafu { message: format!("Graph subscription renewal failed: {body}") }.fail();
    }

    info!(
        subscription_id = %subscription_id,
        new_expiry = %new_expiry.to_rfc3339(),
        "Outlook Graph subscription renewed"
    );

    Ok(new_expiry)
}

/// Creates an Outlook Graph subscription (initial registration, not renewal).
/// Returns `(subscription_id, expiration)`.
pub async fn create_subscription(
    client: &reqwest::Client,
    email: &str,
    access_token: &str,
    notification_url: &str,
    client_state: &str,
) -> Result<(String, DateTime<Utc>), AppError> {
    let expiration = Utc::now() + chrono::Duration::days(3);

    #[derive(Serialize)]
    #[allow(non_snake_case)]
    struct CreateBody {
        changeType: String,
        notificationUrl: String,
        resource: String,
        expirationDateTime: String,
        clientState: String,
    }

    let body = CreateBody {
        changeType: "created,updated".to_string(),
        notificationUrl: notification_url.to_string(),
        resource: format!("users/{email}/mailFolders('Inbox')/messages"),
        expirationDateTime: expiration.to_rfc3339(),
        clientState: client_state.to_string(),
    };

    let resp = client
        .post("https://graph.microsoft.com/v1.0/subscriptions")
        .bearer_auth(access_token)
        .json(&body)
        .send()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Graph create subscription: {e}") }.build())?;

    if !resp.status().is_success() {
        let body = resp.text().await.unwrap_or_default();
        return ProviderSnafu { message: format!("Graph create subscription: {body}") }.fail();
    }

    #[derive(Deserialize)]
    struct CreateResponse {
        id: String,
        #[serde(rename = "expirationDateTime")]
        expiration_date_time: String,
    }

    let create_resp: CreateResponse = resp
        .json()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Graph create subscription parse: {e}") }.build())?;

    let exp = chrono::DateTime::parse_from_rfc3339(&create_resp.expiration_date_time)
        .map_err(|e| ProviderSnafu { message: format!("parse expirationDateTime: {e}") }.build())?
        .with_timezone(&Utc);

    info!(
        subscription_id = %create_resp.id,
        expires = %exp.to_rfc3339(),
        email = %email,
        "Outlook Graph subscription created"
    );

    Ok((create_resp.id, exp))
}

// ─── Fetch message content ──────────────────────────────────────────────────────

/// Fetches the full message via the resource path in the notification.
pub async fn fetch_message(
    client: &reqwest::Client,
    access_token: &str,
    resource: &str,
) -> Result<serde_json::Value, AppError> {
    let url = format!(
        "https://graph.microsoft.com/v1.0/{resource}\
         ?$select=id,subject,body,bodyPreview,from,toRecipients,ccRecipients,bccRecipients,\
         replyTo,receivedDateTime,internetMessageId,hasAttachments,parentFolderId,isRead,conversationId"
    );

    let resp = client
        .get(&url)
        .header("Prefer", r#"outlook.body-content-type="text""#)
        .bearer_auth(access_token)
        .send()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Graph fetch message: {e}") }.build())?;

    if !resp.status().is_success() {
        let body = resp.text().await.unwrap_or_default();
        return ProviderSnafu { message: format!("Graph fetch message: {body}") }.fail();
    }

    resp.json()
        .await
        .map_err(|e| ProviderSnafu { message: format!("Graph fetch message parse: {e}") }.build())
}

// ─── Convert to unified WebhookPayload ─────────────────────────────────────────

use crate::webhook::{Attendee, WebhookPayload};

fn graph_recipient_to_attendee(r: &serde_json::Value) -> Option<Attendee> {
    let addr = r["emailAddress"]["address"].as_str()?;
    let name = r["emailAddress"]["name"].as_str().unwrap_or(addr);
    Some(Attendee {
        display_name: name.to_string(),
        identifier: addr.to_string(),
        identifier_type: "EMAIL_ADDRESS".into(),
    })
}

fn graph_recipients(array: &serde_json::Value) -> Vec<Attendee> {
    array
        .as_array()
        .map(|a| a.iter().filter_map(graph_recipient_to_attendee).collect())
        .unwrap_or_default()
}

/// Builds a WebhookPayload from a Microsoft Graph API /messages response.
pub fn outlook_to_webhook(msg: &serde_json::Value, email: &str) -> WebhookPayload {
    let id = msg["id"].as_str().unwrap_or_default().to_string();
    let conversation_id = msg["conversationId"].as_str().unwrap_or_default().to_string();

    let from = graph_recipients(&msg["from"]).into_iter().next();

    let body_html = msg["body"]["content"].as_str().unwrap_or("").to_string();
    let body_plain = msg["bodyPreview"].as_str().unwrap_or("").to_string();
    let subject = msg["subject"].as_str().unwrap_or("").to_string();
    let received = msg["receivedDateTime"].as_str().unwrap_or("").to_string();

    let internet_message_id = msg["internetMessageId"].as_str().unwrap_or("").to_string();
    let has_attachments = msg["hasAttachments"].as_bool().unwrap_or(false);

    let parent_folder = msg["parentFolderId"].as_str().unwrap_or("");
    let role = if parent_folder.contains("Sent") { "sent" } else { "inbox" };

    let is_read = msg["isRead"].as_bool().unwrap_or(false);

    // provider_id stores raw Graph identifiers
    let provider_id = serde_json::json!({
        "id": id,
        "conversation_id": conversation_id,
    })
    .to_string();

    WebhookPayload {
        email_id: id,
        account_id: email.to_string(),
        event: "mail_received",
        webhook_name: String::new(),
        date: received,
        from_attendee: from,
        to_attendees: graph_recipients(&msg["toRecipients"]),
        cc_attendees: graph_recipients(&msg["ccRecipients"]),
        bcc_attendees: graph_recipients(&msg["bccRecipients"]),
        reply_to_attendees: graph_recipients(&msg["replyTo"]),
        provider_id,
        message_id: if internet_message_id.is_empty() {
            None
        } else {
            Some(internet_message_id)
        },
        has_attachments,
        subject,
        body: body_html,
        body_plain,
        attachments: Vec::new(), // Graph attachments require separate request
        folders: vec![parent_folder.to_string()],
        role: role.into(),
        read_date: if is_read {
            Some(chrono::Utc::now().to_rfc3339())
        } else {
            None
        },
        is_complete: true,
        in_reply_to: None, // Graph conversationId is not Message-ID format
        origin: "zadok",
    }
}
