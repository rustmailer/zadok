//! Background scheduled tasks: Token refresh + subscription renewal, every 5 minutes.
//!
//! Uses a semaphore to limit concurrency, avoiding timeouts when refreshing/renewing
//! thousands of accounts.

use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use tokio::sync::Semaphore;
use tracing::{error, info};

use crate::db::Storage;
use crate::token::TokenManager;

pub struct Scheduler {
    token_manager: Arc<TokenManager>,
    storage: Storage,
    client: Client,
    /// Gmail Pub/Sub topic name (used for renew_watch)
    gmail_topic: String,
}

impl Scheduler {
    pub fn new(
        token_manager: Arc<TokenManager>,
        storage: Storage,
        client: Client,
        gmail_topic: String,
    ) -> Self {
        Self {
            token_manager,
            storage,
            client,
            gmail_topic,
        }
    }

    pub async fn run(self) {
        let mut interval = tokio::time::interval(Duration::from_secs(300)); // 5 minutes
        interval.tick().await; // Skip first immediate tick

        let concurrency: usize = std::env::var("SCHEDULER_CONCURRENCY")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(50);
        let semaphore = Arc::new(Semaphore::new(concurrency));

        info!(concurrency, "scheduler started (interval = 5 min)");

        loop {
            interval.tick().await;

            // 1. Concurrently refresh expiring tokens (10 minutes ahead)
            match self
                .storage
                .find_expiring_tokens(Duration::from_secs(600))
            {
                Ok(tokens) => {
                    let count = tokens.len();
                    if count > 0 {
                        let handles: Vec<_> = tokens
                            .iter()
                            .cloned()
                            .map(|token| {
                                let permit = semaphore.clone().acquire_owned();
                                let tm = Arc::clone(&self.token_manager);
                                let provider_label = format!("{:?}", token.provider).to_lowercase();
                                tokio::spawn(async move {
                                    let _permit = permit.await;
                                    match tm.refresh_if_expiring(&token).await {
                                        Ok(()) => {
                                            crate::metrics::TOKEN_REFRESHES
                                                .with_label_values(&[&provider_label, "success"])
                                                .inc();
                                        }
                                        Err(e) => {
                                            crate::metrics::TOKEN_REFRESHES
                                                .with_label_values(&[&provider_label, "failed"])
                                                .inc();
                                            error!(
                                                email = %token.email,
                                                provider = ?token.provider,
                                                error = %e,
                                                "token refresh failed"
                                            )
                                        }
                                    }
                                })
                            })
                            .collect();
                        for h in handles {
                            let _ = h.await;
                        }
                        info!(count, "tokens refreshed");
                    }
                }
                Err(e) => error!(error = %e, "find_expiring_tokens failed"),
            }

            // 2. Concurrently renew expiring subscriptions (1 hour ahead)
            match self
                .storage
                .find_expiring_subscriptions(Duration::from_secs(3600))
            {
                Ok(subs) => {
                    let count = subs.len();
                    if count > 0 {
                        let handles: Vec<_> = subs
                            .iter()
                            .cloned()
                            .map(|sub| {
                                let permit = semaphore.clone().acquire_owned();
                                let tm = Arc::clone(&self.token_manager);
                                let client = self.client.clone();
                                let topic = self.gmail_topic.clone();
                                let provider_label = format!("{:?}", sub.provider).to_lowercase();
                                let store = self.storage.clone();
                                tokio::spawn(async move {
                                    let _permit = permit.await;
                                    let result = match sub.provider {
                                        crate::db::MailProvider::Gmail => {
                                            let token = tm
                                                .get_access_token(&sub.email, sub.provider.clone())
                                                .await;
                                            match token {
                                                Ok(at) => {
                                                    crate::receiver::gmail::renew_watch(
                                                        &client, &sub.email, &at, &topic,
                                                    )
                                                    .await
                                                }
                                                Err(e) => Err(e),
                                            }
                                        }
                                        crate::db::MailProvider::Outlook => {
                                            let sub_id = match &sub.provider_subscription_id {
                                                Some(id) => id.clone(),
                                                None => {
                                                    error!("Outlook subscription without provider_subscription_id");
                                                    return;
                                                }
                                            };
                                            let token = tm
                                                .get_access_token(&sub.email, sub.provider.clone())
                                                .await;
                                            match token {
                                                Ok(at) => {
                                                    crate::receiver::outlook::renew_subscription(
                                                        &client, &sub_id, &at,
                                                    )
                                                    .await
                                                }
                                                Err(e) => Err(e),
                                            }
                                        }
                                    };

                                    match result {
                                        Ok(new_expiry) => {
                                            crate::metrics::SUBSCRIPTION_RENEWALS
                                                .with_label_values(&[&provider_label, "success"])
                                                .inc();
                                            let mut updated = sub.clone();
                                            updated.subscription_expires_at = Some(new_expiry);
                                            updated.updated_at = chrono::Utc::now();
                                            if let Err(e) = store.update_config(&updated) {
                                                error!(error = %e, "update subscription config failed");
                                            }
                                        }
                                        Err(e) => {
                                            crate::metrics::SUBSCRIPTION_RENEWALS
                                                .with_label_values(&[&provider_label, "failed"])
                                                .inc();
                                            error!(
                                                subscription_id = %sub.id,
                                                error = %e,
                                                "subscription renewal failed"
                                            )
                                        }
                                    }
                                })
                            })
                            .collect();
                        for h in handles {
                            let _ = h.await;
                        }
                        info!(count, "subscriptions renewed");
                    }
                }
                Err(e) => error!(error = %e, "find_expiring_subscriptions failed"),
            }

            // 3. Clean up dedup records older than 24h
            match self
                .storage
                .cleanup_seen_messages(Duration::from_secs(86400))
            {
                Ok(0) => {}
                Ok(n) => info!(count = n, "cleaned up expired seen messages"),
                Err(e) => error!(error = %e, "cleanup_seen_messages failed"),
            }

            // 4. Clean up delivery records older than 7 days
            match self
                .storage
                .cleanup_deliveries(Duration::from_secs(7 * 86400))
            {
                Ok(0) => {}
                Ok(n) => info!(count = n, "cleaned up expired deliveries"),
                Err(e) => error!(error = %e, "cleanup_deliveries failed"),
            }

            // 5. Update gauge metrics
            if let Ok(configs) = self.storage.list_all_configs() {
                crate::metrics::ACTIVE_SUBSCRIPTIONS.set(configs.len() as i64);
            }
        }
    }
}
