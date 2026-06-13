#![allow(dead_code)]
//! Token management & OAuth2 refresh.

use std::sync::Arc;

use chrono::Utc;
use reqwest::Client;
use serde::Deserialize;

use crate::crypto::CryptoStore;
use crate::db::{MailProvider, OAuth2Token, Storage};
use crate::error::{InvalidInputSnafu, NotFoundSnafu, ProviderSnafu, AppError};

// ─── OAuth2 response structures ──────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct OAuth2TokenResponse {
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: Option<String>,
    pub expires_in: Option<i64>,
}

// ─── OAuth2 Provider Trait ─────────────────────────────────────────────────

pub trait OAuth2Provider: Send + Sync {
    fn provider(&self) -> MailProvider;

    /// Exchange authorization code for access + refresh tokens.
    async fn exchange_code(
        &self,
        client: &Client,
        code: &str,
        redirect_uri: &str,
    ) -> Result<OAuth2TokenResponse, AppError>;

    /// Refresh access token using refresh_token.
    async fn refresh_token(
        &self,
        client: &Client,
        refresh_token: &str,
    ) -> Result<OAuth2TokenResponse, AppError>;
}

// ─── Gmail OAuth2 ─────────────────────────────────────────────────────────

pub struct GmailOAuth2 {
    pub client_id: String,
    pub client_secret: String,
}

impl GmailOAuth2 {
    pub fn from_env() -> Result<Self, AppError> {
        Ok(Self {
            client_id: std::env::var("GMAIL_CLIENT_ID")
                .map_err(|_| InvalidInputSnafu { message: "GMAIL_CLIENT_ID not set".to_string() }.build())?,
            client_secret: std::env::var("GMAIL_CLIENT_SECRET")
                .map_err(|_| InvalidInputSnafu { message: "GMAIL_CLIENT_SECRET not set".to_string() }.build())?,
        })
    }
}

impl OAuth2Provider for GmailOAuth2 {
    fn provider(&self) -> MailProvider {
        MailProvider::Gmail
    }

    async fn exchange_code(
        &self,
        client: &Client,
        code: &str,
        redirect_uri: &str,
    ) -> Result<OAuth2TokenResponse, AppError> {
        let resp = client
            .post("https://oauth2.googleapis.com/token")
            .form(&[
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
                ("code", code),
                ("grant_type", "authorization_code"),
                ("redirect_uri", redirect_uri),
            ])
            .send()
            .await
            .map_err(|e| ProviderSnafu { message: format!("Gmail OAuth2 code exchange: {e}") }.build())?;

        if !resp.status().is_success() {
            let body = resp.text().await.unwrap_or_default();
            return ProviderSnafu { message: format!("Gmail OAuth2 code exchange: {body}") }.fail();
        }

        resp.json::<OAuth2TokenResponse>()
            .await
            .map_err(|e| ProviderSnafu { message: format!("Gmail OAuth2 code exchange parse: {e}") }.build())
    }

    async fn refresh_token(
        &self,
        client: &Client,
        refresh_token: &str,
    ) -> Result<OAuth2TokenResponse, AppError> {
        let resp = client
            .post("https://oauth2.googleapis.com/token")
            .form(&[
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
                ("refresh_token", refresh_token),
                ("grant_type", "refresh_token"),
            ])
            .send()
            .await
            .map_err(|e| ProviderSnafu { message: format!("Gmail OAuth2 request: {e}") }.build())?;

        if !resp.status().is_success() {
            let body = resp.text().await.unwrap_or_default();
            return ProviderSnafu { message: format!("Gmail OAuth2: {body}") }.fail();
        }

        resp.json::<OAuth2TokenResponse>()
            .await
            .map_err(|e| ProviderSnafu { message: format!("Gmail OAuth2 parse: {e}") }.build())
    }
}

// ─── Outlook OAuth2 ───────────────────────────────────────────────────────

pub struct OutlookOAuth2 {
    pub client_id: String,
    pub client_secret: String,
}

impl OutlookOAuth2 {
    pub fn from_env() -> Result<Self, AppError> {
        Ok(Self {
            client_id: std::env::var("OUTLOOK_CLIENT_ID")
                .map_err(|_| InvalidInputSnafu { message: "OUTLOOK_CLIENT_ID not set".to_string() }.build())?,
            client_secret: std::env::var("OUTLOOK_CLIENT_SECRET")
                .map_err(|_| InvalidInputSnafu { message: "OUTLOOK_CLIENT_SECRET not set".to_string() }.build())?,
        })
    }
}

impl OAuth2Provider for OutlookOAuth2 {
    fn provider(&self) -> MailProvider {
        MailProvider::Outlook
    }

    async fn exchange_code(
        &self,
        client: &Client,
        code: &str,
        redirect_uri: &str,
    ) -> Result<OAuth2TokenResponse, AppError> {
        let resp = client
            .post("https://login.microsoftonline.com/common/oauth2/v2.0/token")
            .form(&[
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
                ("code", code),
                ("grant_type", "authorization_code"),
                ("redirect_uri", redirect_uri),
            ])
            .send()
            .await
            .map_err(|e| ProviderSnafu { message: format!("Outlook OAuth2 code exchange: {e}") }.build())?;

        if !resp.status().is_success() {
            let body = resp.text().await.unwrap_or_default();
            return ProviderSnafu { message: format!("Outlook OAuth2 code exchange: {body}") }.fail();
        }

        resp.json::<OAuth2TokenResponse>()
            .await
            .map_err(|e| ProviderSnafu { message: format!("Outlook OAuth2 code exchange parse: {e}") }.build())
    }

    async fn refresh_token(
        &self,
        client: &Client,
        refresh_token: &str,
    ) -> Result<OAuth2TokenResponse, AppError> {
        let resp = client
            .post("https://login.microsoftonline.com/common/oauth2/v2.0/token")
            .form(&[
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
                ("refresh_token", refresh_token),
                ("grant_type", "refresh_token"),
            ])
            .send()
            .await
            .map_err(|e| ProviderSnafu { message: format!("Outlook OAuth2 request: {e}") }.build())?;

        if !resp.status().is_success() {
            let body = resp.text().await.unwrap_or_default();
            return ProviderSnafu { message: format!("Outlook OAuth2: {body}") }.fail();
        }

        resp.json::<OAuth2TokenResponse>()
            .await
            .map_err(|e| ProviderSnafu { message: format!("Outlook OAuth2 parse: {e}") }.build())
    }
}

// ─── Provider enum (for dynamic dispatch without dyn) ───────────────────

enum AnyOAuth2Provider {
    Gmail(GmailOAuth2),
    Outlook(OutlookOAuth2),
}

// ─── TokenManager ─────────────────────────────────────────────────────────

pub struct TokenManager {
    crypto: Arc<CryptoStore>,
    storage: Storage,
    client: Client,
    gmail_oauth: GmailOAuth2,
    outlook_oauth: OutlookOAuth2,
}

impl TokenManager {
    pub fn new(
        crypto: Arc<CryptoStore>,
        storage: Storage,
        client: Client,
        gmail_oauth: GmailOAuth2,
        outlook_oauth: OutlookOAuth2,
    ) -> Self {
        Self {
            crypto,
            storage,
            client,
            gmail_oauth,
            outlook_oauth,
        }
    }

    // ── credential helpers ────────────────────────────────────────────────

    /// Encrypt client_secret (for API layer to use when storing tenant credentials).
    pub fn encrypt_secret(&self, secret: &str) -> Result<String, AppError> {
        self.crypto.encrypt(secret)
    }

    /// Resolve actual OAuth credentials for an account: prefer tenant-provided, fall back to global.
    fn resolve_credentials(
        &self,
        provider: &MailProvider,
        email: &str,
    ) -> Result<(String, String), AppError> {
        if let Some(config) = self
            .storage
            .find_configs_by_email(provider, email)?
            .into_iter()
            .find(|c| c.client_id.is_some() && c.encrypted_client_secret.is_some())
        {
            let secret = self.crypto.decrypt(&config.encrypted_client_secret.unwrap())?;
            return Ok((config.client_id.unwrap(), secret));
        }
        match provider {
            MailProvider::Gmail => Ok((
                self.gmail_oauth.client_id.clone(),
                self.gmail_oauth.client_secret.clone(),
            )),
            MailProvider::Outlook => Ok((
                self.outlook_oauth.client_id.clone(),
                self.outlook_oauth.client_secret.clone(),
            )),
        }
    }

    /// Look up an account's client_id (for OAuth authorize URL construction).
    pub fn resolve_client_id(
        &self,
        provider: &MailProvider,
        email: &str,
    ) -> Result<String, AppError> {
        self.resolve_credentials(provider, email).map(|(id, _)| id)
    }

    fn make_provider(
        &self,
        provider: &MailProvider,
        email: &str,
    ) -> Result<AnyOAuth2Provider, AppError> {
        let (client_id, client_secret) = self.resolve_credentials(provider, email)?;
        match provider {
            MailProvider::Gmail => Ok(AnyOAuth2Provider::Gmail(GmailOAuth2 {
                client_id,
                client_secret,
            })),
            MailProvider::Outlook => Ok(AnyOAuth2Provider::Outlook(OutlookOAuth2 {
                client_id,
                client_secret,
            })),
        }
    }

    async fn exchange_code_with(
        &self,
        oauth: &AnyOAuth2Provider,
        code: &str,
        redirect_uri: &str,
    ) -> Result<OAuth2TokenResponse, AppError> {
        match oauth {
            AnyOAuth2Provider::Gmail(p) => p.exchange_code(&self.client, code, redirect_uri).await,
            AnyOAuth2Provider::Outlook(p) => p.exchange_code(&self.client, code, redirect_uri).await,
        }
    }

    async fn refresh_token_with(
        &self,
        oauth: &AnyOAuth2Provider,
        refresh_token: &str,
    ) -> Result<OAuth2TokenResponse, AppError> {
        match oauth {
            AnyOAuth2Provider::Gmail(p) => p.refresh_token(&self.client, refresh_token).await,
            AnyOAuth2Provider::Outlook(p) => p.refresh_token(&self.client, refresh_token).await,
        }
    }

    // ── token operations ──────────────────────────────────────────────────

    /// Store Token: encrypt then persist.
    pub fn store(
        &self,
        email: &str,
        provider: MailProvider,
        access_token: &str,
        refresh_token: &str,
        expires_in_secs: i64,
    ) -> Result<(), AppError> {
        let now = Utc::now();
        let token = OAuth2Token {
            email: email.to_string(),
            provider,
            encrypted_access_token: self.crypto.encrypt(access_token)?,
            encrypted_refresh_token: self.crypto.encrypt(refresh_token)?,
            expires_at: now + chrono::Duration::seconds(expires_in_secs),
            created_at: now,
            updated_at: now,
        };
        self.storage.upsert_token(&token)
    }

    /// Exchange authorization code for token, encrypt, and persist.
    pub async fn exchange_and_store(
        &self,
        email: &str,
        provider: MailProvider,
        code: &str,
        redirect_uri: &str,
    ) -> Result<(), AppError> {
        let oauth = self.make_provider(&provider, email)?;
        let response = self.exchange_code_with(&oauth, code, redirect_uri).await?;

        let refresh_token = response.refresh_token.ok_or_else(|| {
            ProviderSnafu { message: "authorization code did not return a refresh_token".to_string() }.build()
        })?;

        self.store(
            email,
            provider,
            &response.access_token,
            &refresh_token,
            response.expires_in.unwrap_or(3600),
        )
    }

    /// Get access_token plaintext. Auto-refresh if expired or about to expire.
    pub async fn get_access_token(
        &self,
        email: &str,
        provider: MailProvider,
    ) -> Result<String, AppError> {
        let token = self
            .storage
            .find_token(&provider, email)?
            .ok_or_else(|| NotFoundSnafu { message: format!("token for {email}") }.build())?;

        let refresh_threshold = Utc::now() + chrono::Duration::minutes(5);
        if token.expires_at <= refresh_threshold {
            return self.refresh_and_store(email, provider, &token).await;
        }

        self.crypto.decrypt(&token.encrypted_access_token)
    }

    /// Exchange refresh_token for new access + refresh, encrypt and store.
    pub async fn refresh_and_store(
        &self,
        email: &str,
        provider: MailProvider,
        token: &OAuth2Token,
    ) -> Result<String, AppError> {
        let refresh_token = self.crypto.decrypt(&token.encrypted_refresh_token)?;
        let oauth = self.make_provider(&provider, email)?;
        let response = self.refresh_token_with(&oauth, &refresh_token).await?;

        let new_refresh = response.refresh_token.as_deref().unwrap_or(&refresh_token);
        self.store(
            email,
            provider,
            &response.access_token,
            new_refresh,
            response.expires_in.unwrap_or(3600),
        )?;
        Ok(response.access_token)
    }

    /// Scheduler callback: refresh a single token if it's about to expire.
    pub async fn refresh_if_expiring(&self, token: &OAuth2Token) -> Result<(), AppError> {
        let now = Utc::now();
        let refresh_threshold = now + chrono::Duration::minutes(10);
        if token.expires_at <= refresh_threshold {
            self.refresh_and_store(&token.email, token.provider.clone(), token)
                .await?;
        }
        Ok(())
    }

    pub fn list_all(&self) -> Result<Vec<OAuth2Token>, AppError> {
        self.storage.list_all_tokens()
    }

    pub fn revoke(&self, provider: &MailProvider, email: &str) -> Result<(), AppError> {
        self.storage.delete_token(provider, email)
    }

    pub fn revoke_all(&self) -> Result<(), AppError> {
        self.storage.delete_all_tokens()
    }
}
