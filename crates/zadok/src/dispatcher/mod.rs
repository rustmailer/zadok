//! mpsc queue Dispatcher.
//!
//! Webhook Handler → DispatchTx::enqueue().await → mpsc channel
//! → DispatcherWorker::run() consumes → retry → record DeliveryRecord.

use std::time::Duration;

use chrono::Utc;
use reqwest::Client;
use serde_json::Value as JsonValue;
use tracing::{error, info, warn};

use crate::db::{DeliveryRecord, Storage, SubscriptionId};
use crate::error::{AppError, DispatchSnafu};

const MAX_RETRIES: u32 = 3;
const INITIAL_BACKOFF_MS: u64 = 500;

// ─── Message structures ─────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct DispatchMessage {
    pub subscription_id: SubscriptionId,
    pub target_url: String,
    pub payload: JsonValue,
    pub provider: String,
    pub enqueued_at: chrono::DateTime<Utc>,
}

// ─── Sender ───────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct DispatchTx {
    tx: tokio::sync::mpsc::Sender<DispatchMessage>,
}

impl DispatchTx {
    /// Enqueue. Blocks when the queue is full (backpressure propagation).
    pub async fn enqueue(&self, msg: DispatchMessage) -> Result<(), AppError> {
        self.tx.send(msg).await.map_err(|_| {
            DispatchSnafu { message: "dispatch channel closed".to_string() }.build()
        })
    }
}

// ─── Worker ───────────────────────────────────────────────────────────────

pub struct DispatcherWorker {
    rx: tokio::sync::mpsc::Receiver<DispatchMessage>,
    client: Client,
    storage: Storage,
}

impl DispatcherWorker {
    pub fn new(
        capacity: usize,
        client: Client,
        storage: Storage,
    ) -> (Self, DispatchTx) {
        let (tx, rx) = tokio::sync::mpsc::channel(capacity);
        (Self { rx, client, storage }, DispatchTx { tx })
    }

    /// Infinite loop consuming the queue.
    pub async fn run(mut self) {
        info!("dispatcher worker started");
        while let Some(msg) = self.rx.recv().await {
            self.dispatch_with_retry(msg).await;
        }
        warn!("dispatch channel closed, worker exiting");
    }

    async fn dispatch_with_retry(&self, msg: DispatchMessage) {
        let timer = crate::metrics::DISPATCH_DURATION
            .with_label_values(&["attempt"])
            .start_timer();
        let mut last_error: Option<String> = None;
        let mut last_status: u16 = 0;

        for attempt in 0..MAX_RETRIES {
            if attempt > 0 {
                let backoff = INITIAL_BACKOFF_MS * 2u64.pow(attempt - 1);
                warn!(
                    attempt,
                    backoff_ms = backoff,
                    url = %msg.target_url,
                    "retrying dispatch"
                );
                tokio::time::sleep(Duration::from_millis(backoff)).await;
            }

            match self
                .client
                .post(&msg.target_url)
                .json(&msg.payload)
                .send()
                .await
            {
                Ok(resp) => {
                    last_status = resp.status().as_u16();
                    if resp.status().is_success() {
                        info!(
                            url = %msg.target_url,
                            status = last_status,
                            "webhook delivered"
                        );
                        crate::metrics::DISPATCHES
                            .with_label_values(&[&msg.provider, "success"])
                            .inc();
                        timer.observe_duration();
                        let record = DeliveryRecord {
                            id: uuid::Uuid::new_v4(),
                            subscription_id: msg.subscription_id,
                            status_code: last_status,
                            error: None,
                            delivered_at: Utc::now(),
                        };
                        let _ = self.storage.record_delivery(&record);
                        return;
                    } else {
                        let body = resp.text().await.unwrap_or_default();
                        last_error = Some(format!("HTTP {last_status}: {body}"));
                        error!(status = last_status, url = %msg.target_url, "dispatch failed");
                    }
                }
                Err(e) => {
                    last_error = Some(e.to_string());
                    error!(error = %e, url = %msg.target_url, "dispatch request error");
                }
            }
        }

        // All retries exhausted
        crate::metrics::DISPATCHES
            .with_label_values(&[&msg.provider, "failed"])
            .inc();
        timer.observe_duration();
        let err_msg = last_error.unwrap_or_else(|| "unknown error".into());
        let record = DeliveryRecord {
            id: uuid::Uuid::new_v4(),
            subscription_id: msg.subscription_id,
            status_code: last_status,
            error: Some(err_msg),
            delivered_at: Utc::now(),
        };
        let _ = self.storage.record_delivery(&record);
    }
}
