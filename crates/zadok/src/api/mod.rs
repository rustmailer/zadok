//! # `api` module
//!
//! Uses `poem-openapi` to declare all external APIs and auto-generate OpenAPI docs.

use std::sync::Arc;

use poem::{web::Data, web::Query as PoemQuery, web::Redirect, EndpointExt};
use base64::Engine;
use poem_openapi::{
    OpenApi, OpenApiService, Tags,
    param::{Path, Query},
    payload::{Json, PlainText},
    types::Any,
};
use serde::{Deserialize, Serialize};
use tracing::info;

use crate::{
    AppState,
    crypto::CryptoStore,
    dispatcher::DispatchMessage,
    pipeline,
    receiver::{gmail, outlook},
    db::{MailProvider, SubscriptionConfig, SubscriptionId},
};

// ─── OpenAPI Tags ─────────────────────────────────────────────────────────────

#[derive(Tags)]
pub enum ApiTags {
    Subscriptions,
    Receivers,
    OAuth,
}

// ─── Request / Response DTO ──────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize, poem_openapi::Object)]
pub struct CreateSubscriptionRequest {
    pub provider: String,
    pub email: String,
    pub target_url: String,
    pub vrl_script: Option<String>,
    /// Built-in format: "discord" | "slack" | "telegram"
    pub format: Option<String>,
    /// Tenant-provided OAuth2 client_id (None falls back to global default)
    pub client_id: Option<String>,
    /// Tenant-provided OAuth2 client_secret (None falls back to global default)
    pub client_secret: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, poem_openapi::Object)]
pub struct ExchangeTokenRequest {
    pub email: String,
    pub provider: String,
    /// Authorization code (code exchange mode)
    pub code: Option<String>,
    /// OAuth callback URL (required in code exchange mode)
    pub redirect_uri: Option<String>,
    /// Direct access_token (direct mode)
    pub access_token: Option<String>,
    /// Direct refresh_token (required in direct mode)
    pub refresh_token: Option<String>,
    /// Token expiry in seconds, defaults to 3600
    pub expires_in: Option<i64>,
    /// Tenant-provided OAuth2 client_id (optional, for future auto-refresh)
    pub client_id: Option<String>,
    /// Tenant-provided OAuth2 client_secret (optional, stored encrypted)
    pub client_secret: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, poem_openapi::Object)]
pub struct SubscriptionResponse {
    pub id: String,
    pub provider: String,
    pub email: String,
    pub target_url: String,
    pub vrl_script: Option<String>,
    pub format: Option<String>,
    pub client_id: Option<String>,
    pub created_at: String,
}

impl From<SubscriptionConfig> for SubscriptionResponse {
    fn from(c: SubscriptionConfig) -> Self {
        Self {
            id: c.id.to_string(),
            provider: format!("{:?}", c.provider).to_lowercase(),
            email: c.email,
            target_url: c.target_url,
            vrl_script: c.vrl_script,
            format: c.format,
            client_id: c.client_id,
            created_at: c.created_at.to_rfc3339(),
        }
    }
}

// ─── API Implementation ──────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SubscriptionApi;

#[OpenApi(prefix_path = "/api/subscriptions", tag = "ApiTags::Subscriptions")]
impl SubscriptionApi {
    #[oai(path = "/", method = "post")]
    async fn create(
        &self,
        state: Data<&Arc<AppState>>,
        body: Json<CreateSubscriptionRequest>,
    ) -> poem::Result<Json<SubscriptionResponse>> {
        let provider = match body.provider.as_str() {
            "gmail" => MailProvider::Gmail,
            "outlook" => MailProvider::Outlook,
            other => {
                return Err(poem::Error::from_string(
                    format!("unknown provider: {other}"),
                    poem::http::StatusCode::BAD_REQUEST,
                ))
            }
        };

        if let Some(ref fmt) = body.format {
            if state.format_registry.get(fmt).is_none() {
                let supported: Vec<_> = state
                    .format_registry
                    .supported_formats()
                    .into_iter()
                    .collect();
                return Err(poem::Error::from_string(
                    format!(
                        "unknown format '{fmt}'; supported formats: {}",
                        supported.join(", ")
                    ),
                    poem::http::StatusCode::BAD_REQUEST,
                ));
            }
        }

        let now = chrono::Utc::now();

        let encrypted_client_secret = body
            .client_secret
            .as_deref()
            .map(|s| state.token_manager.encrypt_secret(s))
            .transpose()
            .map_err(poem::Error::from)?;

        let config = SubscriptionConfig {
            id: SubscriptionId::new(),
            provider,
            email: body.email.clone(),
            target_url: body.target_url.clone(),
            vrl_script: body.vrl_script.clone(),
            format: body.format.clone(),
            client_id: body.client_id.clone(),
            encrypted_client_secret,
            provider_subscription_id: None,
            subscription_expires_at: None,
            last_history_id: None,
            created_at: now,
            updated_at: now,
        };

        let saved = state
            .storage
            .create_config(&config)
            .map_err(poem::Error::from)?;

        info!(id = %saved.id, "subscription created");

        // Try to auto-register watch (if Token is ready)
        match state
            .token_manager
            .get_access_token(&saved.email, saved.provider.clone())
            .await
        {
            Ok(access_token) => {
                let result = match saved.provider {
                    MailProvider::Gmail => {
                        let topic =
                            std::env::var("GMAIL_PUBSUB_TOPIC").unwrap_or_default();
                        gmail::renew_watch(
                            &state.http_client,
                            &saved.email,
                            &access_token,
                            &topic,
                        )
                        .await
                        .map(|expiry| (None, Some(expiry)))
                    }
                    MailProvider::Outlook => {
                        let base = std::env::var("NOTIFICATION_BASE_URL")
                            .unwrap_or_else(|_| "http://localhost:3000".into());
                        let notification_url =
                            format!("{base}/receiver/outlook/notifications");
                        let client_state = format!("zadok:{}", saved.id);
                        outlook::create_subscription(
                            &state.http_client,
                            &saved.email,
                            &access_token,
                            &notification_url,
                            &client_state,
                        )
                        .await
                        .map(|(sub_id, expiry)| (Some(sub_id), Some(expiry)))
                    }
                };

                match result {
                    Ok((provider_sub_id, expiry)) => {
                        let mut updated = saved.clone();
                        updated.provider_subscription_id = provider_sub_id;
                        updated.subscription_expires_at = expiry;
                        updated.updated_at = chrono::Utc::now();
                        if let Err(e) = state.storage.update_config(&updated) {
                            tracing::warn!(error = %e, "update config after watch failed");
                        } else {
                            info!(id = %saved.id, "watch registered");
                            return Ok(Json(updated.into()));
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            id = %saved.id,
                            "watch registration failed, subscription saved without watch"
                        );
                    }
                }
            }
            Err(e) => {
                tracing::info!(
                    error = %e,
                    email = %saved.email,
                    "no access token available, skipping watch registration"
                );
            }
        }

        Ok(Json(saved.into()))
    }

    #[oai(path = "/:id", method = "get")]
    async fn get(
        &self,
        state: Data<&Arc<AppState>>,
        id: Path<String>,
    ) -> poem::Result<Json<SubscriptionResponse>> {
        let sub_id = parse_subscription_id(&id.0)?;
        let config = state
            .storage
            .find_config_by_id(&sub_id)
            .map_err(poem::Error::from)?
            .ok_or_else(|| {
                poem::Error::from_string("subscription not found", poem::http::StatusCode::NOT_FOUND)
            })?;
        Ok(Json(config.into()))
    }

    #[oai(path = "/", method = "get")]
    async fn list(
        &self,
        state: Data<&Arc<AppState>>,
    ) -> poem::Result<Json<Vec<SubscriptionResponse>>> {
        let configs = state
            .storage
            .list_all_configs()
            .map_err(poem::Error::from)?;
        Ok(Json(configs.into_iter().map(Into::into).collect()))
    }

    #[oai(path = "/:id", method = "delete")]
    async fn delete(
        &self,
        state: Data<&Arc<AppState>>,
        id: Path<String>,
    ) -> poem::Result<Json<serde_json::Value>> {
        let sub_id = parse_subscription_id(&id.0)?;
        state
            .storage
            .delete_config(&sub_id)
            .map_err(poem::Error::from)?;
        Ok(Json(serde_json::json!({ "deleted": true })))
    }
}

// ─── OAuth ──────────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct OAuthApi;

#[OpenApi(prefix_path = "/api/oauth", tag = "ApiTags::OAuth")]
impl OAuthApi {
    #[oai(path = "/token", method = "post")]
    async fn exchange_token(
        &self,
        state: Data<&Arc<AppState>>,
        body: Json<ExchangeTokenRequest>,
    ) -> poem::Result<Json<serde_json::Value>> {
        let provider = match body.provider.as_str() {
            "gmail" => MailProvider::Gmail,
            "outlook" => MailProvider::Outlook,
            other => {
                return Err(poem::Error::from_string(
                    format!("unknown provider: {other}"),
                    poem::http::StatusCode::BAD_REQUEST,
                ))
            }
        };

        match (&body.code, &body.refresh_token) {
            // Direct mode
            (None, Some(refresh_token)) => {
                let access_token = body.access_token.as_deref().ok_or_else(|| {
                    poem::Error::from_string(
                        "access_token is required in direct mode",
                        poem::http::StatusCode::BAD_REQUEST,
                    )
                })?;
                state
                    .token_manager
                    .store(
                        &body.email,
                        provider.clone(),
                        access_token,
                        refresh_token,
                        body.expires_in.unwrap_or(3600),
                    )
                    .map_err(poem::Error::from)?;

                info!(
                    email = %body.email,
                    provider = %body.provider,
                    "OAuth token stored (direct mode)"
                );
            }
            // Code exchange mode
            (Some(code), _) => {
                let redirect_uri = body.redirect_uri.as_deref().ok_or_else(|| {
                    poem::Error::from_string(
                        "redirect_uri is required in code exchange mode",
                        poem::http::StatusCode::BAD_REQUEST,
                    )
                })?;
                state
                    .token_manager
                    .exchange_and_store(&body.email, provider.clone(), code, redirect_uri)
                    .await
                    .map_err(poem::Error::from)?;

                info!(
                    email = %body.email,
                    provider = %body.provider,
                    "OAuth token exchanged and stored"
                );
            }
            _ => {
                return Err(poem::Error::from_string(
                    "provide either `code` + `redirect_uri` (exchange mode) or `access_token` + `refresh_token` (direct mode)",
                    poem::http::StatusCode::BAD_REQUEST,
                ));
            }
        }

        // If tenant-provided OAuth credentials were supplied, sync them into existing subscription configs
        if let (Some(client_id), Some(client_secret)) =
            (body.client_id.as_deref(), body.client_secret.as_deref())
        {
            let encrypted = state
                .token_manager
                .encrypt_secret(client_secret)
                .map_err(poem::Error::from)?;
            if let Ok(configs) = state
                .storage
                .find_configs_by_email(&provider, &body.email)
            {
                for mut config in configs {
                    config.client_id = Some(client_id.to_string());
                    config.encrypted_client_secret = Some(encrypted.clone());
                    config.updated_at = chrono::Utc::now();
                    if let Err(e) = state.storage.update_config(&config) {
                        tracing::warn!(error = %e, id = %config.id, "update per-account OAuth creds failed");
                    }
                }
            }
        }

        Ok(Json(serde_json::json!({ "ok": true })))
    }
}

// ─── Gmail Receiver ──────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct GmailReceiverApi;

#[OpenApi(prefix_path = "/receiver/gmail", tag = "ApiTags::Receivers")]
impl GmailReceiverApi {
    #[oai(path = "/pubsub", method = "post")]
    async fn pubsub_push(
        &self,
        state: Data<&Arc<AppState>>,
        body: Json<Any<serde_json::Value>>,
    ) -> poem::Result<Json<serde_json::Value>> {
        let push_req: gmail::PubSubPushRequest =
            serde_json::from_value(body.0.0).map_err(|e| {
                poem::Error::from_string(e.to_string(), poem::http::StatusCode::BAD_REQUEST)
            })?;

        let notification = gmail::handle_pubsub_push(push_req)
            .await
            .map_err(poem::Error::from)?;

        crate::metrics::NOTIFICATIONS_RECEIVED
            .with_label_values(&["gmail"])
            .inc();

        info!(
            email = %notification.email_address,
            history_id = notification.history_id,
            "Gmail notification received"
        );

        let timer = crate::metrics::NOTIFICATION_DURATION
            .with_label_values(&["gmail"])
            .start_timer();

        let configs = state
            .storage
            .find_configs_by_email(&MailProvider::Gmail, &notification.email_address)
            .map_err(poem::Error::from)?;

        if configs.is_empty() {
            return Ok(Json(serde_json::json!({ "ok": true })));
        }

        for config in &configs {
            let access_token = match state
                .token_manager
                .get_access_token(&config.email, config.provider.clone())
                .await
            {
                Ok(t) => t,
                Err(e) => {
                    tracing::warn!(error = %e, email = %config.email, "no access token, skipping");
                    continue;
                }
            };

            // Fetch incremental message IDs
            let start_history_id = config.last_history_id.unwrap_or(
                notification.history_id.saturating_sub(10),
            );
            let msg_ids = gmail::fetch_new_message_ids(
                &state.http_client,
                &config.email,
                &access_token,
                start_history_id,
            )
            .await
            .map_err(poem::Error::from)?;

            let format_script = config
                .format
                .as_ref()
                .and_then(|f| state.format_registry.get(f));

            let user_script = match &config.vrl_script {
                Some(source) => Some(
                    state
                        .script_cache
                        .get_or_compile(source)
                        .await
                        .map_err(poem::Error::from)?,
                ),
                None => None,
            };

            for msg_id in &msg_ids {
                if !state
                    .storage
                    .try_mark_message_seen(&MailProvider::Gmail, &config.email, msg_id)
                    .unwrap_or(false)
                {
                    crate::metrics::DUPLICATES_SKIPPED
                        .with_label_values(&["gmail"])
                        .inc();
                    tracing::debug!(msg_id, "duplicate Gmail message, skipped");
                    continue;
                }

                let fetch_timer = crate::metrics::FETCH_MESSAGE_DURATION
                    .with_label_values(&["gmail"])
                    .start_timer();
                let msg_json = gmail::fetch_message(
                    &state.http_client,
                    &config.email,
                    &access_token,
                    msg_id,
                )
                .await
                .map_err(poem::Error::from)?;
                fetch_timer.observe_duration();
                crate::metrics::MESSAGES_FETCHED
                    .with_label_values(&["gmail"])
                    .inc();

                let mut payload = gmail::gmail_to_webhook(&msg_json, &config.email);
                payload.webhook_name = config.id.to_string();
                let raw = serde_json::to_value(&payload)
                    .unwrap_or_else(|_| serde_json::json!({}));

                let processed = pipeline::run_pipeline(raw, format_script, user_script.as_deref())
                    .await
                    .map_err(poem::Error::from)?;

                if let Some(payload) = processed {
                    let msg = DispatchMessage {
                        subscription_id: config.id.clone(),
                        target_url: config.target_url.clone(),
                        payload,
                        provider: "gmail".to_string(),
                        enqueued_at: chrono::Utc::now(),
                    };
                    let tx = state.dispatch_tx.clone();
                    tokio::spawn(async move {
                        if let Err(e) = tx.enqueue(msg).await {
                            tracing::error!(error = %e, "dispatch enqueue failed");
                        }
                    });
                }
            }

            // Update last_history_id
            if msg_ids.is_empty() || notification.history_id > start_history_id {
                let mut updated = config.clone();
                updated.last_history_id = Some(notification.history_id);
                updated.updated_at = chrono::Utc::now();
                if let Err(e) = state.storage.update_config(&updated) {
                    tracing::warn!(error = %e, "update last_history_id failed");
                }
            }

            info!(
                email = %config.email,
                message_count = msg_ids.len(),
                "Gmail messages processed"
            );
        }

        timer.observe_duration();
        Ok(Json(serde_json::json!({ "ok": true })))
    }
}

// ─── Outlook Receiver ────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct OutlookReceiverApi;

#[OpenApi(prefix_path = "/receiver/outlook", tag = "ApiTags::Receivers")]
impl OutlookReceiverApi {
    #[oai(path = "/notifications", method = "post")]
    async fn graph_notification(
        &self,
        state: Data<&Arc<AppState>>,
        validation_token: Query<Option<String>>,
        body: Json<Any<serde_json::Value>>,
    ) -> poem::Result<PlainText<String>> {
        if let Some(token) = outlook::handle_validation_or_notification(validation_token.0)
            .await
            .map_err(poem::Error::from)?
        {
            info!("Outlook Graph subscription validated");
            return Ok(PlainText(token));
        }

        let notifications = outlook::parse_notifications(body.0.0)
            .await
            .map_err(poem::Error::from)?;

        crate::metrics::NOTIFICATIONS_RECEIVED
            .with_label_values(&["outlook"])
            .inc_by(notifications.len() as f64);

        let timer = crate::metrics::NOTIFICATION_DURATION
            .with_label_values(&["outlook"])
            .start_timer();

        for notif in &notifications {
            info!(
                subscription_id = %notif.subscription_id,
                resource = %notif.resource,
                change_type = %notif.change_type,
                "Graph notification received"
            );

            let config = match state
                .storage
                .find_config_by_provider_subscription_id(&notif.subscription_id)
                .map_err(poem::Error::from)?
            {
                Some(c) => c,
                None => continue,
            };

            let expected_state = format!("zadok:{}", config.id);
            if let Err(e) = outlook::verify_client_state(notif, &expected_state) {
                tracing::warn!(
                    subscription_id = %notif.subscription_id,
                    error = %e,
                    "client_state verification failed"
                );
                continue;
            }

            // Dedup: use resource path as message_id
            if !state
                .storage
                .try_mark_message_seen(&MailProvider::Outlook, &config.email, &notif.resource)
                .unwrap_or(false)
            {
                crate::metrics::DUPLICATES_SKIPPED
                    .with_label_values(&["outlook"])
                    .inc();
                tracing::debug!(
                    resource = %notif.resource,
                    "duplicate Outlook notification, skipped"
                );
                continue;
            }

            let access_token = match state
                .token_manager
                .get_access_token(&config.email, config.provider.clone())
                .await
            {
                Ok(t) => t,
                Err(e) => {
                    tracing::warn!(error = %e, email = %config.email, "no access token, skipping");
                    continue;
                }
            };

            let fetch_timer = crate::metrics::FETCH_MESSAGE_DURATION
                .with_label_values(&["outlook"])
                .start_timer();
            let msg_json = outlook::fetch_message(
                &state.http_client,
                &access_token,
                &notif.resource,
            )
            .await
            .map_err(poem::Error::from)?;
            fetch_timer.observe_duration();
            crate::metrics::MESSAGES_FETCHED
                .with_label_values(&["outlook"])
                .inc();

            let format_script = config
                .format
                .as_ref()
                .and_then(|f| state.format_registry.get(f));

            let user_script = match &config.vrl_script {
                Some(source) => Some(
                    state
                        .script_cache
                        .get_or_compile(source)
                        .await
                        .map_err(poem::Error::from)?,
                ),
                None => None,
            };

            let mut payload = outlook::outlook_to_webhook(&msg_json, &config.email);
            payload.webhook_name = config.id.to_string();
            let raw = serde_json::to_value(&payload)
                .unwrap_or_else(|_| serde_json::json!({}));

            let processed = pipeline::run_pipeline(raw, format_script, user_script.as_deref())
                .await
                .map_err(poem::Error::from)?;

            if let Some(payload) = processed {
                let msg = DispatchMessage {
                    subscription_id: config.id.clone(),
                    target_url: config.target_url.clone(),
                    payload,
                    provider: "outlook".to_string(),
                    enqueued_at: chrono::Utc::now(),
                };
                let tx = state.dispatch_tx.clone();
                tokio::spawn(async move {
                    if let Err(e) = tx.enqueue(msg).await {
                        tracing::error!(error = %e, "dispatch enqueue failed");
                    }
                });
            }
        }

        timer.observe_duration();
        Ok(PlainText(String::new()))
    }
}

// ─── Admin API ─────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct AdminApi;

#[OpenApi(prefix_path = "/api/admin", tag = "ApiTags::Subscriptions")]
impl AdminApi {
    /// Reset encryption password. Deletes all old Tokens, requires OAuth re-authorization.
    #[oai(path = "/reset-encryption", method = "post")]
    async fn reset_encryption(
        &self,
        state: Data<&Arc<AppState>>,
        body: Json<serde_json::Value>,
    ) -> poem::Result<Json<serde_json::Value>> {
        let new_password = body
            .0
            .get("new_password")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                poem::Error::from_string(
                    "missing new_password",
                    poem::http::StatusCode::BAD_REQUEST,
                )
            })?;

        let _ = CryptoStore::reset_password(new_password).map_err(|e| {
            poem::Error::from_string(e.to_string(), poem::http::StatusCode::INTERNAL_SERVER_ERROR)
        })?;

        state.token_manager.revoke_all().map_err(|e| {
            poem::Error::from_string(e.to_string(), poem::http::StatusCode::INTERNAL_SERVER_ERROR)
        })?;

        info!("encryption password reset — all tokens revoked");
        Ok(Json(serde_json::json!({ "ok": true, "message": "password reset, all tokens revoked" })))
    }
}

#[poem::handler]
async fn metrics_handler() -> String {
    String::from_utf8(crate::metrics::export()).unwrap_or_default()
}

// ─── Utility Functions ───────────────────────────────────────────────────────────

fn parse_subscription_id(s: &str) -> poem::Result<SubscriptionId> {
    let uuid = uuid::Uuid::parse_str(s).map_err(|_| {
        poem::Error::from_string(
            format!("invalid subscription id: {s}"),
            poem::http::StatusCode::BAD_REQUEST,
        )
    })?;
    Ok(SubscriptionId(uuid))
}

// ─── OAuth Browser Flow (plain poem routes, not OpenAPI) ──────────────────────────

#[derive(Deserialize)]
struct OAuthAuthorizeParams {
    provider: String,
    email: String,
}

#[derive(Deserialize)]
struct OAuthCallbackParams {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

#[poem::handler]
async fn oauth_authorize(
    state: Data<&Arc<AppState>>,
    PoemQuery(params): PoemQuery<OAuthAuthorizeParams>,
) -> poem::Result<Redirect> {
    let base = std::env::var("NOTIFICATION_BASE_URL")
        .unwrap_or_else(|_| "http://localhost:3000".into());
    let redirect_uri = format!("{base}/api/oauth/callback");

    let state_json = serde_json::json!({
        "email": params.email,
        "provider": params.provider,
    });
    let state_enc = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&state_json).map_err(|e| {
            poem::Error::from_string(e.to_string(), poem::http::StatusCode::INTERNAL_SERVER_ERROR)
        })?);

    let provider = match params.provider.as_str() {
        "gmail" => MailProvider::Gmail,
        "outlook" => MailProvider::Outlook,
        other => {
            return Err(poem::Error::from_string(
                format!("unknown provider: {other}"),
                poem::http::StatusCode::BAD_REQUEST,
            ));
        }
    };

    // Prefer tenant client_id, fall back to global env
    let client_id = state
        .token_manager
        .resolve_client_id(&provider, &params.email)
        .unwrap_or_else(|_| match provider {
            MailProvider::Gmail => std::env::var("GMAIL_CLIENT_ID").unwrap_or_default(),
            MailProvider::Outlook => std::env::var("OUTLOOK_CLIENT_ID").unwrap_or_default(),
        });

    let auth_url = match provider {
        MailProvider::Gmail => {
            format!(
                "https://accounts.google.com/o/oauth2/v2/auth\
                 ?client_id={client_id}\
                 &redirect_uri={redirect_uri}\
                 &response_type=code\
                 &scope=https://www.googleapis.com/auth/gmail.metadata\
                 &access_type=offline\
                 &prompt=consent\
                 &state={state_enc}"
            )
        }
        MailProvider::Outlook => {
            format!(
                "https://login.microsoftonline.com/common/oauth2/v2.0/authorize\
                 ?client_id={client_id}\
                 &redirect_uri={redirect_uri}\
                 &response_type=code\
                 &scope=https://graph.microsoft.com/Mail.Read%20offline_access\
                 &state={state_enc}"
            )
        }
    };
    Ok(Redirect::temporary(auth_url))
}

#[poem::handler]
async fn oauth_callback(
    state: Data<&Arc<AppState>>,
    PoemQuery(params): PoemQuery<OAuthCallbackParams>,
) -> poem::Result<PlainText<String>> {
    if let Some(err) = params.error {
        return Ok(PlainText(format!("Authorization failed: {err}")));
    }

    let code = params.code.ok_or_else(|| {
        poem::Error::from_string("missing authorization code", poem::http::StatusCode::BAD_REQUEST)
    })?;

    let state_json = params.state.ok_or_else(|| {
        poem::Error::from_string("missing state parameter", poem::http::StatusCode::BAD_REQUEST)
    })?;

    let state_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(state_json.as_bytes())
        .map_err(|e| {
            poem::Error::from_string(
                format!("invalid state encoding: {e}"),
                poem::http::StatusCode::BAD_REQUEST,
            )
        })?;

    let state_val: serde_json::Value =
        serde_json::from_slice(&state_bytes).map_err(|e| {
            poem::Error::from_string(
                format!("invalid state JSON: {e}"),
                poem::http::StatusCode::BAD_REQUEST,
            )
        })?;

    let email = state_val["email"]
        .as_str()
        .ok_or_else(|| poem::Error::from_string("missing email in state", poem::http::StatusCode::BAD_REQUEST))?;
    let provider_str = state_val["provider"]
        .as_str()
        .ok_or_else(|| poem::Error::from_string("missing provider in state", poem::http::StatusCode::BAD_REQUEST))?;

    let provider = match provider_str {
        "gmail" => MailProvider::Gmail,
        "outlook" => MailProvider::Outlook,
        other => {
            return Err(poem::Error::from_string(
                format!("unknown provider: {other}"),
                poem::http::StatusCode::BAD_REQUEST,
            ));
        }
    };

    let base = std::env::var("NOTIFICATION_BASE_URL")
        .unwrap_or_else(|_| "http://localhost:3000".into());
    let redirect_uri = format!("{base}/api/oauth/callback");

    state
        .token_manager
        .exchange_and_store(email, provider, &code, &redirect_uri)
        .await
        .map_err(poem::Error::from)?;

    info!(
        email = %email,
        provider = %provider_str,
        "OAuth callback completed"
    );

    Ok(PlainText(format!(
        "Authorization successful for {email} ({provider_str}). You can close this window."
    )))
}

// ─── OpenAPI Service Builder ─────────────────────────────────────────────────────

pub fn build_api_service(
    state: Arc<AppState>,
) -> impl poem::Endpoint {
    let api_service = OpenApiService::new(
        (SubscriptionApi, OAuthApi, GmailReceiverApi, OutlookReceiverApi, AdminApi),
        "Zadok",
        env!("CARGO_PKG_VERSION"),
    )
    .server("http://localhost:3000");

    let ui = api_service.swagger_ui();
    let api_routes = api_service.with(poem::middleware::AddData::new(state.clone()));

    poem::Route::new()
        .at("/metrics", poem::get(metrics_handler))
        .at(
            "/api/oauth/authorize",
            poem::get(oauth_authorize).with(poem::middleware::AddData::new(state.clone())),
        )
        .at(
            "/api/oauth/callback",
            poem::get(oauth_callback).with(poem::middleware::AddData::new(state)),
        )
        .nest("/", api_routes)
        .nest("/docs", ui)
}
