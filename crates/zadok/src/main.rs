//! # Zadok
//!
//! High-performance real-time email Webhook forwarding service.

mod api;
mod cache;
mod crypto;
mod db;
mod dispatcher;
mod error;
mod format;
mod metrics;
mod pipeline;
mod receiver;
mod scheduler;
mod token;
mod webhook;

use std::sync::Arc;

use cache::ScriptCache;
use crypto::CryptoStore;
use db::Storage;
use dispatcher::DispatcherWorker;
use memdb::{Durability, MemDb};
use poem::{EndpointExt, Server, listener::TcpListener, middleware::Tracing};
use reqwest::Client;
use scheduler::Scheduler;
use token::{GmailOAuth2, OutlookOAuth2, TokenManager};
use tracing::info;

pub struct AppState {
    pub storage: Storage,
    pub http_client: Client,
    pub dispatch_tx: dispatcher::DispatchTx,
    pub script_cache: ScriptCache,
    pub format_registry: format::FormatRegistry,
    pub crypto_store: Arc<CryptoStore>,
    pub token_manager: Arc<TokenManager>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "zadok=debug,poem=info".parse().unwrap()),
        )
        .init();

    info!(
        version = env!("CARGO_PKG_VERSION"),
        "starting Zadok"
    );

    // ── Storage layer ──────────────────────────────────────────────────────────
    let db = MemDb::open_with("data", Durability::batch(100))?;
    // Background: flush pending WAL entries every 10 minutes
    db.start_flush_worker(std::time::Duration::from_secs(600));
    // Background: take snapshot every 30 minutes
    db.start_snapshot_worker(std::time::Duration::from_secs(1800));

    let storage = Storage::new(&db);

    // ── Encryption ────────────────────────────────────────────────────────────
    let password = std::env::var("ENCRYPTION_PASSWORD").unwrap_or_else(|_| {
        eprintln!("WARNING: ENCRYPTION_PASSWORD not set, using empty password for dev");
        String::new()
    });

    let crypto_store = if std::path::Path::new("data/dek.enc").exists() {
        Arc::new(CryptoStore::unlock(&password)?)
    } else {
        let cs = CryptoStore::init(&password)?;
        info!("initialized new DEK (first run)");
        Arc::new(cs)
    };

    // ── HTTP client ─────────────────────────────────────────────────────
    let http_client = Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .expect("failed to build reqwest client");

    // ── OAuth2 providers ────────────────────────────────────────────────
    let gmail_oauth = GmailOAuth2::from_env().unwrap_or_else(|e| {
        tracing::warn!("Gmail OAuth2: {e} — Gmail features disabled");
        GmailOAuth2 {
            client_id: String::new(),
            client_secret: String::new(),
        }
    });
    let outlook_oauth = OutlookOAuth2::from_env().unwrap_or_else(|e| {
        tracing::warn!("Outlook OAuth2: {e} — Outlook features disabled");
        OutlookOAuth2 {
            client_id: String::new(),
            client_secret: String::new(),
        }
    });

    // ── TokenManager ────────────────────────────────────────────────────
    let token_manager = Arc::new(TokenManager::new(
        Arc::clone(&crypto_store),
        storage.clone(),
        http_client.clone(),
        gmail_oauth,
        outlook_oauth,
    ));

    // ── Dispatcher ──────────────────────────────────────────────────────
    let (worker, dispatch_tx) =
        DispatcherWorker::new(2048, http_client.clone(), storage.clone());
    tokio::spawn(worker.run());

    // ── Scheduler ───────────────────────────────────────────────────────
    let gmail_topic =
        std::env::var("GMAIL_PUBSUB_TOPIC").unwrap_or_else(|_| String::new());
    let scheduler = Scheduler::new(
        Arc::clone(&token_manager),
        storage.clone(),
        http_client.clone(),
        gmail_topic,
    );
    tokio::spawn(scheduler.run());

    // ── Format registry ─────────────────────────────────────────────────
    let format_registry = format::FormatRegistry::new();

    // ── AppState ────────────────────────────────────────────────────────
    let state = Arc::new(AppState {
        storage,
        http_client,
        dispatch_tx,
        script_cache: ScriptCache::default(),
        format_registry,
        crypto_store,
        token_manager,
    });

    // ── HTTP server ─────────────────────────────────────────────────────
    let app = api::build_api_service(state).with(Tracing);

    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:3000".into());
    info!(addr = %bind_addr, "listening");

    Server::new(TcpListener::bind(&bind_addr))
        .run(app)
        .await?;

    // Graceful shutdown: flush pending WAL
    db.flush()?;
    info!("shutdown complete");

    Ok(())
}
