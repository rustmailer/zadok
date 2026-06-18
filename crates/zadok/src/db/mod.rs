//! Storage layer backed by memdb.
//!
//! Provides four Collections:
//! - `configs`: subscription configs, key = SubscriptionId
//! - `deliveries`: delivery records, key = UUID
//! - `tokens`: OAuth2 Tokens, key = "{provider}:{email}"
//! - `seen`: dedup records, key = "{provider}:{email}:{message_id}"

use std::time::Duration;

use chrono::{DateTime, Utc};
use memdb::{Collection, MemDb};
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use uuid::Uuid;

use crate::error::{InvalidInputSnafu, StorageSnafu, AppError};

// ─── Domain types ──────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SubscriptionId(pub Uuid);

impl SubscriptionId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl std::fmt::Display for SubscriptionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MailProvider {
    Gmail,
    Outlook,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscriptionConfig {
    pub id: SubscriptionId,
    pub provider: MailProvider,
    pub email: String,
    pub target_url: String,
    pub vrl_script: Option<String>,
    /// Built-in format name: "discord" | "slack" | "telegram"
    pub format: Option<String>,
    /// Tenant-provided OAuth2 client_id (None falls back to global default)
    pub client_id: Option<String>,
    /// Tenant-provided OAuth2 client_secret, stored encrypted
    pub encrypted_client_secret: Option<String>,
    pub provider_subscription_id: Option<String>,
    pub subscription_expires_at: Option<DateTime<Utc>>,
    /// Gmail: most recently processed historyId, used for incremental fetching
    pub last_history_id: Option<u64>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeliveryRecord {
    pub id: Uuid,
    pub subscription_id: SubscriptionId,
    pub status_code: u16,
    pub error: Option<String>,
    pub delivered_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OAuth2Token {
    pub email: String,
    pub provider: MailProvider,
    pub encrypted_access_token: String,
    pub encrypted_refresh_token: String,
    pub expires_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

// ─── Storage ───────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct Storage {
    configs: Collection,
    deliveries: Collection,
    tokens: Collection,
    seen: Collection,
}

impl Storage {
    pub fn new(db: &MemDb) -> Self {
        Self {
            configs: db.collection("configs"),
            deliveries: db.collection("deliveries"),
            tokens: db.collection("tokens"),
            seen: db.collection("seen"),
        }
    }

    // ── Seen messages (dedup) ─────────────────────────────────────────────

    /// Try to mark a message as processed. key = `{provider}:{email}:{message_id}`.
    /// `insert`'s DuplicateKey guarantee provides atomic dedup.
    /// Persisted to memdb, survives restarts.
    pub fn try_mark_message_seen(
        &self,
        provider: &MailProvider,
        email: &str,
        message_id: &str,
    ) -> Result<bool, AppError> {
        let key = format!("{:?}:{}:{}", provider, email, message_id).to_lowercase();
        let now = chrono::Utc::now();
        // Store key and email in value for future per-account cleanup
        let entry = serde_json::json!({
            "key": &key,
            "email": email,
            "provider": format!("{:?}", provider),
            "message_id": message_id,
            "at": now.to_rfc3339(),
        });
        match self.seen.insert(key, &entry) {
            Ok(()) => Ok(true),
            Err(_) => Ok(false), // DuplicateKey → already processed
        }
    }

    /// Clean up processed records older than `ttl` to control memory.
    pub fn cleanup_seen_messages(&self, ttl: Duration) -> Result<usize, AppError> {
        let cutoff = chrono::Utc::now()
            - chrono::Duration::from_std(ttl)
                .map_err(|_| InvalidInputSnafu { message: "duration overflow".to_string() }.build())?;
        let cutoff_str = cutoff.to_rfc3339();

        let expired: Vec<serde_json::Value> = self
            .seen
            .filter::<serde_json::Value, _>(|v| {
                v.get("at")
                    .and_then(|t| t.as_str())
                    .map(|t| t < cutoff_str.as_str())
                    .unwrap_or(true)
            })
            .context(StorageSnafu)?;

        let mut count = 0;
        for v in &expired {
            if let Some(key) = v.get("key").and_then(|k| k.as_str()) {
                if self.seen.delete(key).context(StorageSnafu)? {
                    count += 1;
                }
            }
        }
        Ok(count)
    }

    // ── Configs ──────────────────────────────────────────────────────────

    pub fn create_config(&self, config: &SubscriptionConfig) -> Result<SubscriptionConfig, AppError> {
        self.configs
            .insert(config.id.to_string(), config)
            .context(StorageSnafu)?;
        Ok(config.clone())
    }

    pub fn find_config_by_id(&self, id: &SubscriptionId) -> Result<Option<SubscriptionConfig>, AppError> {
        self.configs
            .get(&id.to_string())
            .context(StorageSnafu)
    }

    pub fn list_all_configs(&self) -> Result<Vec<SubscriptionConfig>, AppError> {
        self.configs
            .list_all()
            .context(StorageSnafu)
    }

    pub fn update_config(&self, config: &SubscriptionConfig) -> Result<SubscriptionConfig, AppError> {
        self.configs
            .upsert(config.id.to_string(), config)
            .context(StorageSnafu)?;
        Ok(config.clone())
    }

    pub fn delete_config(&self, id: &SubscriptionId) -> Result<(), AppError> {
        self.configs
            .delete(id.to_string())
            .context(StorageSnafu)?;
        Ok(())
    }

    pub fn find_configs_by_email(
        &self,
        provider: &MailProvider,
        email: &str,
    ) -> Result<Vec<SubscriptionConfig>, AppError> {
        let provider = provider.clone();
        let email = email.to_string();
        self.configs
            .filter::<SubscriptionConfig, _>(move |c| c.provider == provider && c.email == email)
            .context(StorageSnafu)
    }

    pub fn find_config_by_provider_subscription_id(
        &self,
        sub_id: &str,
    ) -> Result<Option<SubscriptionConfig>, AppError> {
        let sub_id = sub_id.to_string();
        let results: Vec<SubscriptionConfig> = self
            .configs
            .filter::<SubscriptionConfig, _>(move |c| {
                c.provider_subscription_id.as_deref() == Some(&sub_id)
            })
            .context(StorageSnafu)?;
        Ok(results.into_iter().next())
    }

    pub fn find_expiring_subscriptions(&self, within: Duration) -> Result<Vec<SubscriptionConfig>, AppError> {
        let now = Utc::now();
        let chrono_dur = chrono::Duration::from_std(within)
            .map_err(|_| InvalidInputSnafu { message: "duration overflow".to_string() }.build())?;
        let threshold = now + chrono_dur;
        self.configs
            .filter::<SubscriptionConfig, _>(|c| {
                c.subscription_expires_at
                    .map(|t| t <= threshold && t > now)
                    .unwrap_or(false)
            })
            .context(StorageSnafu)
    }

    // ── Deliveries ───────────────────────────────────────────────────────

    pub fn record_delivery(&self, record: &DeliveryRecord) -> Result<(), AppError> {
        self.deliveries
            .upsert(record.id.to_string(), record)
            .context(StorageSnafu)
    }

    pub fn list_deliveries_by_subscription(
        &self,
        sub_id: &SubscriptionId,
        limit: usize,
    ) -> Result<Vec<DeliveryRecord>, AppError> {
        let id_str = sub_id.to_string();
        let all: Vec<DeliveryRecord> = self
            .deliveries
            .filter(|r: &DeliveryRecord| r.subscription_id.to_string() == id_str)
            .context(StorageSnafu)?;
        Ok(all.into_iter().take(limit).collect())
    }

    /// Remove delivery records older than `ttl`.
    pub fn cleanup_deliveries(&self, ttl: Duration) -> Result<usize, AppError> {
        let cutoff = Utc::now()
            - chrono::Duration::from_std(ttl)
                .map_err(|_| InvalidInputSnafu { message: "duration overflow".to_string() }.build())?;

        let expired: Vec<DeliveryRecord> = self
            .deliveries
            .filter::<DeliveryRecord, _>(|r| r.delivered_at < cutoff)
            .context(StorageSnafu)?;

        let mut count = 0;
        for r in &expired {
            if self.deliveries.delete(r.id.to_string()).context(StorageSnafu)? {
                count += 1;
            }
        }
        Ok(count)
    }

    // ── Tokens ───────────────────────────────────────────────────────────

    fn token_key(provider: &MailProvider, email: &str) -> String {
        format!("{:?}:{}", provider, email).to_lowercase()
    }

    pub fn upsert_token(&self, token: &OAuth2Token) -> Result<(), AppError> {
        let key = Self::token_key(&token.provider, &token.email);
        self.tokens
            .upsert(key, token)
            .context(StorageSnafu)
    }

    pub fn find_token(
        &self,
        provider: &MailProvider,
        email: &str,
    ) -> Result<Option<OAuth2Token>, AppError> {
        let key = Self::token_key(provider, email);
        self.tokens
            .get(&key)
            .context(StorageSnafu)
    }

    pub fn delete_token(&self, provider: &MailProvider, email: &str) -> Result<(), AppError> {
        let key = Self::token_key(provider, email);
        self.tokens
            .delete(key)
            .context(StorageSnafu)?;
        Ok(())
    }

    pub fn find_expiring_tokens(&self, within: Duration) -> Result<Vec<OAuth2Token>, AppError> {
        let now = Utc::now();
        let chrono_dur = chrono::Duration::from_std(within)
            .map_err(|_| InvalidInputSnafu { message: "duration overflow".to_string() }.build())?;
        let threshold = now + chrono_dur;
        self.tokens
            .filter::<OAuth2Token, _>(|t| t.expires_at <= threshold && t.expires_at > now)
            .context(StorageSnafu)
    }

    pub fn list_all_tokens(&self) -> Result<Vec<OAuth2Token>, AppError> {
        self.tokens
            .list_all()
            .context(StorageSnafu)
    }

    pub fn delete_all_tokens(&self) -> Result<(), AppError> {
        let all = self.list_all_tokens()?;
        for t in &all {
            let key = Self::token_key(&t.provider, &t.email);
            self.tokens
                .delete(key)
                .context(StorageSnafu)?;
        }
        Ok(())
    }
}
