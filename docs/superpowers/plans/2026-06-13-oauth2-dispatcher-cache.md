# OAuth2 Token Refresh + Dispatcher Queue + Script Cache 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 将 mail-listener 重构为 workspace 结构，用 memdb 替换 MockStorage，实现 OAuth2 Token 刷新/订阅续期定时任务、mpsc 队列 Dispatcher、CompiledScript Arc 缓存。

**Architecture:** Root workspace + memdb library crate + mail-listener binary crate。MemDb 通过 `Collection` handle 提供三层存储（configs/deliveries/tokens）。CryptoStore 用信封加密保护 Token。Scheduler 为后台 tokio task，5 分钟一轮扫描过期 Token 和订阅。Dispatcher 改为 bounded mpsc channel。

**Tech Stack:** Rust 2021, tokio, poem-openapi, memdb (embedded), ring (AES-GCM + Argon2), reqwest, vrl

---

### Task 1: Workspace 重构 — Root Cargo.toml

**Files:**
- Modify: `Cargo.toml`
- Modify: `memdb/Cargo.toml`

- [ ] **Step 1: 将 root Cargo.toml 改为 workspace manifest，定义共享依赖**

```toml
[package]
name = "mail-listener"
version = "0.1.0"
edition = "2021"
description = "High-performance real-time mail webhook forwarding service"
license = "AGPL-3.0"

[workspace]
members = [".", "memdb"]
resolver = "2"

[workspace.package]
version = "0.1.0"
edition = "2021"
license = "AGPL-3.0"

[workspace.dependencies]
# 序列化
serde = { version = "1", features = ["derive"] }
serde_json = "1"

# 异步运行时
tokio = { version = "1", features = ["full"] }

# VRL 脚本引擎
vrl = { version = "0.33", default-features = false, features = [
    "compiler",
    "value",
    "diagnostic",
    "path",
    "parser",
    "stdlib-base",
    "core",
] }

# Web 框架
poem = { version = "3.1", features = ["anyhow"] }
poem-openapi = { version = "5.1", features = ["swagger-ui", "chrono", "uuid"] }

# HTTP 客户端
reqwest = { version = "0.12", default-features = false, features = ["json", "rustls-tls"] }

# 错误处理
anyhow = "1"
thiserror = "2"

# 日志
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "fmt"] }

# 工具
uuid = { version = "1", features = ["v4", "serde"] }
chrono = { version = "0.4", features = ["serde"] }
base64 = "0.22"
bytes = "1"
async-trait = "0.1"

# 加密 + 缓存
ring = "0.17"
blake3 = "1"
lru = "0.12"

[[bin]]
name = "mail-listener"
path = "src/main.rs"

[dependencies]
# 所有依赖从 workspace 继承
serde.workspace = true
serde_json.workspace = true
tokio.workspace = true
vrl.workspace = true
poem.workspace = true
poem-openapi.workspace = true
reqwest.workspace = true
anyhow.workspace = true
thiserror.workspace = true
tracing.workspace = true
tracing-subscriber.workspace = true
uuid.workspace = true
chrono.workspace = true
base64.workspace = true
bytes.workspace = true
async-trait.workspace = true
ring.workspace = true
blake3.workspace = true
lru.workspace = true
memdb = { path = "memdb" }

[dev-dependencies]
tokio-test = "0.4"

[profile.release]
opt-level = 3
lto = "thin"
codegen-units = 1
```

- [ ] **Step 2: 更新 memdb/Cargo.toml，thiserror 改用 workspace**

```toml
[package]
name = "memdb"
version = "0.1.0"
edition = "2021"

[dependencies]
serde.workspace = true
serde_json.workspace = true
thiserror.workspace = true
tokio.workspace = true

[dev-dependencies]
rand = "=0.9.2"
tempfile = "=3.27.0"
```

- [ ] **Step 3: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译成功，无错误。

- [ ] **Step 4: Commit**

```bash
git add Cargo.toml memdb/Cargo.toml
git commit -m "chore: restructure as Cargo workspace with memdb member"
```

---

### Task 2: 用 memdb 替换 MockStorage

**Files:**
- Create: `src/db/mod.rs`
- Remove: `src/storage/mod.rs`

- [ ] **Step 1: 创建 src/db/mod.rs，基于 memdb 实现三层存储**

```rust
//! 基于 memdb 的存储层。
//!
//! 提供三个 Collection：
//! - `configs`: 订阅配置，key = SubscriptionId
//! - `deliveries`: 投递记录，key = UUID
//! - `tokens`: OAuth2 Token，key = "{provider}:{email}"

use std::time::Duration;

use chrono::{DateTime, Utc};
use memdb::{Collection, MemDb};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::AppError;

// ─── 领域类型 ──────────────────────────────────────────────────────────────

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
    pub provider_subscription_id: Option<String>,
    pub subscription_expires_at: Option<DateTime<Utc>>,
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
}

impl Storage {
    pub fn new(db: &MemDb) -> Self {
        Self {
            configs: db.collection("configs"),
            deliveries: db.collection("deliveries"),
            tokens: db.collection("tokens"),
        }
    }

    // ── Configs ──────────────────────────────────────────────────────────

    pub fn create_config(&self, config: &SubscriptionConfig) -> Result<SubscriptionConfig, AppError> {
        self.configs
            .insert(config.id.to_string(), config)
            .map_err(|e| AppError::StorageError(e.into()))?;
        Ok(config.clone())
    }

    pub fn find_config_by_id(&self, id: &SubscriptionId) -> Result<Option<SubscriptionConfig>, AppError> {
        self.configs
            .get(&id.to_string())
            .map_err(|e| AppError::StorageError(e.into()))
    }

    pub fn list_all_configs(&self) -> Result<Vec<SubscriptionConfig>, AppError> {
        self.configs
            .list_all()
            .map_err(|e| AppError::StorageError(e.into()))
    }

    pub fn update_config(&self, config: &SubscriptionConfig) -> Result<SubscriptionConfig, AppError> {
        self.configs
            .upsert(config.id.to_string(), config)
            .map_err(|e| AppError::StorageError(e.into()))?;
        Ok(config.clone())
    }

    pub fn delete_config(&self, id: &SubscriptionId) -> Result<(), AppError> {
        self.configs
            .delete(id.to_string())
            .map_err(|e| AppError::StorageError(e.into()))?;
        Ok(())
    }

    pub fn find_expiring_subscriptions(&self, within: Duration) -> Result<Vec<SubscriptionConfig>, AppError> {
        let now = Utc::now();
        let threshold = now + chrono::Duration::from_std(within).unwrap_or_default();
        self.configs
            .filter::<SubscriptionConfig, _>(|c| {
                c.subscription_expires_at
                    .map(|t| t <= threshold && t > now)
                    .unwrap_or(false)
            })
            .map_err(|e| AppError::StorageError(e.into()))
    }

    // ── Deliveries ───────────────────────────────────────────────────────

    pub fn record_delivery(&self, record: &DeliveryRecord) -> Result<(), AppError> {
        self.deliveries
            .upsert(record.id.to_string(), record)
            .map_err(|e| AppError::StorageError(e.into()))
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
            .map_err(|e| AppError::StorageError(e.into()))?;
        Ok(all.into_iter().take(limit).collect())
    }

    // ── Tokens ───────────────────────────────────────────────────────────

    fn token_key(provider: &MailProvider, email: &str) -> String {
        format!("{:?}:{}", provider, email).to_lowercase()
    }

    pub fn upsert_token(&self, token: &OAuth2Token) -> Result<(), AppError> {
        let key = Self::token_key(&token.provider, &token.email);
        self.tokens
            .upsert(key, token)
            .map_err(|e| AppError::StorageError(e.into()))
    }

    pub fn find_token(
        &self,
        provider: &MailProvider,
        email: &str,
    ) -> Result<Option<OAuth2Token>, AppError> {
        let key = Self::token_key(provider, email);
        self.tokens
            .get(&key)
            .map_err(|e| AppError::StorageError(e.into()))
    }

    pub fn delete_token(&self, provider: &MailProvider, email: &str) -> Result<(), AppError> {
        let key = Self::token_key(provider, email);
        self.tokens
            .delete(key)
            .map_err(|e| AppError::StorageError(e.into()))?;
        Ok(())
    }

    pub fn find_expiring_tokens(&self, within: Duration) -> Result<Vec<OAuth2Token>, AppError> {
        let now = Utc::now();
        let threshold = now + chrono::Duration::from_std(within).unwrap_or_default();
        self.tokens
            .filter::<OAuth2Token, _>(|t| t.expires_at <= threshold && t.expires_at > now)
            .map_err(|e| AppError::StorageError(e.into()))
    }

    pub fn list_all_tokens(&self) -> Result<Vec<OAuth2Token>, AppError> {
        self.tokens
            .list_all()
            .map_err(|e| AppError::StorageError(e.into()))
    }

    pub fn delete_all_tokens(&self) -> Result<(), AppError> {
        let all = self.list_all_tokens()?;
        for t in &all {
            let key = Self::token_key(&t.provider, &t.email);
            let _ = self.tokens.delete(key);
        }
        Ok(())
    }
}
```

- [ ] **Step 2: 删除 src/storage/mod.rs**

Run: `rm src/storage/mod.rs`

- [ ] **Step 3: 更新 src/error.rs，确保 StorageError variant 存在**

检查 `AppError` 包含 `StorageError(#[from] anyhow::Error)` variant。已有，无需改动。

- [ ] **Step 4: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译失败（其他模块仍引用旧的 storage 模块和 AppState），这是正常的——后续 task 逐一修复引用。

- [ ] **Step 5: Commit**

```bash
git add src/db/mod.rs src/storage/mod.rs
git commit -m "feat: replace MockStorage with memdb-based Storage"
```

---

### Task 3: 更新所有 storage 引用为 db 模块

**Files:**
- Modify: `src/main.rs`
- Modify: `src/api/mod.rs`
- Modify: `src/dispatcher/mod.rs`

- [ ] **Step 1: 更新 main.rs — AppState 改用 db::Storage**

将 `mod storage;` 改为 `mod db;`，`AppState` 改为持有 `db::Storage`：

```rust
mod api;
mod db;
mod dispatcher;
mod error;
mod pipeline;
mod receiver;

use std::sync::Arc;

use db::Storage;
use memdb::MemDb;
use poem::{Route, Server, listener::TcpListener, middleware::Tracing};
use reqwest::Client;
use tracing::info;

pub struct AppState {
    pub storage: Storage,
    pub http_client: Client,
}

impl AppState {
    fn new(db: &MemDb) -> Arc<Self> {
        Arc::new(Self {
            storage: Storage::new(db),
            http_client: Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .expect("failed to build reqwest client"),
        })
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "mail_listener=debug,poem=info".parse().unwrap()),
        )
        .init();

    info!(
        version = env!("CARGO_PKG_VERSION"),
        "starting Mail Listener"
    );

    let db = MemDb::open("data")?;
    let state = AppState::new(&db);

    let (api_routes, swagger_ui) = api::build_api_service(state);

    let app = Route::new()
        .nest("/", api_routes)
        .nest("/docs", swagger_ui)
        .with(Tracing);

    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:3000".into());
    info!(addr = %bind_addr, "listening");

    Server::new(TcpListener::bind(&bind_addr))
        .run(app)
        .await?;

    Ok(())
}
```

- [ ] **Step 2: 更新 api/mod.rs — 替换 storage 引用**

全面替换：
- `use crate::storage::*` → `use crate::db::*`
- `state.config_repo.create(config)` → `state.storage.create_config(&config)`
- `state.config_repo.find_by_id(...)` → `state.storage.find_config_by_id(...)`
- `state.config_repo.list_all()` → `state.storage.list_all_configs()`
- `state.config_repo.delete(...)` → `state.storage.delete_config(...)`

修改后的 `api/mod.rs`:

```rust
//! # `api` 模块
//!
//! 使用 `poem-openapi` 声明所有对外接口，自动生成 OpenAPI 文档。

use std::sync::Arc;

use poem::web::Data;
use poem_openapi::{
    OpenApi, OpenApiService,
    param::{Path, Query},
    payload::{Json, PlainText},
    types::Any,
};
use serde::{Deserialize, Serialize};
use tracing::info;

use crate::{
    AppState,
    error::AppError,
    receiver::{gmail, outlook},
    db::{MailProvider, SubscriptionConfig, SubscriptionId},
};

// ─── 请求 / 响应 DTO ──────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize, poem_openapi::Object)]
pub struct CreateSubscriptionRequest {
    pub provider: String,
    pub email: String,
    pub target_url: String,
    pub vrl_script: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, poem_openapi::Object)]
pub struct SubscriptionResponse {
    pub id: String,
    pub provider: String,
    pub email: String,
    pub target_url: String,
    pub vrl_script: Option<String>,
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
            created_at: c.created_at.to_rfc3339(),
        }
    }
}

// ─── API 实现 ─────────────────────────────────────────────────────────────────

pub struct SubscriptionApi;

#[OpenApi(prefix_path = "/api/subscriptions", tag = "Subscriptions")]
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

        let now = chrono::Utc::now();
        let config = SubscriptionConfig {
            id: SubscriptionId::new(),
            provider,
            email: body.email.clone(),
            target_url: body.target_url.clone(),
            vrl_script: body.vrl_script.clone(),
            provider_subscription_id: None,
            subscription_expires_at: None,
            created_at: now,
            updated_at: now,
        };

        let saved = state
            .storage
            .create_config(&config)
            .map_err(poem::error::IntoResponse::into_response)?;

        info!(id = %saved.id, "subscription created");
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
            .map_err(poem::error::IntoResponse::into_response)?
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
            .map_err(poem::error::IntoResponse::into_response)?;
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
            .map_err(poem::error::IntoResponse::into_response)?;
        Ok(Json(serde_json::json!({ "deleted": true })))
    }
}

// ─── Gmail 接收端 ─────────────────────────────────────────────────────────────

pub struct GmailReceiverApi;

#[OpenApi(prefix_path = "/receiver/gmail", tag = "Receivers")]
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
            .map_err(poem::error::IntoResponse::into_response)?;

        info!(
            email = %notification.email_address,
            history_id = notification.history_id,
            "Gmail notification received"
        );

        // TODO: fetch full mail → pipeline → dispatch (后续 task)

        Ok(Json(serde_json::json!({ "ok": true })))
    }
}

// ─── Outlook 接收端 ───────────────────────────────────────────────────────────

pub struct OutlookReceiverApi;

#[OpenApi(prefix_path = "/receiver/outlook", tag = "Receivers")]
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
            .map_err(poem::error::IntoResponse::into_response)?
        {
            info!("Outlook Graph subscription validated");
            return Ok(PlainText(token));
        }

        let notifications = outlook::parse_notifications(body.0.0)
            .await
            .map_err(poem::error::IntoResponse::into_response)?;

        for notif in notifications {
            info!(
                subscription_id = %notif.subscription_id,
                resource = %notif.resource,
                change_type = %notif.change_type,
                "Graph notification received"
            );
            // TODO: fetch full mail → pipeline → dispatch (后续 task)
        }

        Ok(PlainText(String::new()))
    }
}

// ─── 工具函数 ─────────────────────────────────────────────────────────────────

fn parse_subscription_id(s: &str) -> poem::Result<SubscriptionId> {
    let uuid = uuid::Uuid::parse_str(s).map_err(|_| {
        poem::Error::from_string(
            format!("invalid subscription id: {s}"),
            poem::http::StatusCode::BAD_REQUEST,
        )
    })?;
    Ok(SubscriptionId(uuid))
}

// ─── OpenAPI 服务构建 ─────────────────────────────────────────────────────────

pub fn build_api_service(
    state: Arc<AppState>,
) -> (
    impl poem::Endpoint,
    impl poem::Endpoint,
) {
    let api_service = OpenApiService::new(
        (SubscriptionApi, GmailReceiverApi, OutlookReceiverApi),
        "Mail Listener",
        env!("CARGO_PKG_VERSION"),
    )
    .server("http://localhost:3000");

    let ui = api_service.swagger_ui();
    let app = api_service.with(poem::middleware::AddData::new(state));

    (app, ui)
}
```

- [ ] **Step 3: 更新 dispatcher/mod.rs — 临时兼容**

将 `use crate::storage::*` 替换为 `use crate::db::*`。函数签名暂时保持不变（后续 Task 重写）。

- [ ] **Step 4: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译通过。

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "refactor: migrate all modules from storage to db (memdb-backed)"
```

---

### Task 4: Crypto 模块 — 信封加密

**Files:**
- Create: `src/crypto/mod.rs`
- Modify: `src/main.rs` (module declaration)
- Modify: `src/error.rs` (add CryptoError variant)

- [ ] **Step 1: 添加 CryptoError 到 AppError**

```rust
// error.rs 新增 variant
#[error("crypto error: {0}")]
CryptoError(String),
```

对应 HTTP status:

```rust
AppError::CryptoError(_) => StatusCode::INTERNAL_SERVER_ERROR,
```

- [ ] **Step 2: 创建 src/crypto/mod.rs**

由于 `ring` 0.17 的 `aes_gcm` 和 `argon2` API 细节较多，此处给出完整实现：

```rust
//! 信封加密模块。
//!
//! DEK (Data Encryption Key) 用 AES-256-GCM 加解密 Token。
//! KEK (Key Encryption Key) 由 Argon2id(password, salt) 派生，仅用于加解密 DEK。

use std::path::Path;

use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use ring::rand::{SecureRandom, SystemRandom};
use ring::{argon2, digest};
use base64::{engine::general_purpose::STANDARD as B64, Engine};

use crate::error::AppError;

const DEK_FILE: &str = "data/dek.enc";
const NONCE_LEN: usize = 12; // AES-256-GCM nonce = 96 bits

pub struct CryptoStore {
    dek: LessSafeKey,
}

impl CryptoStore {
    /// 首次启动：随机生成 DEK → KEK 加密 → 写入文件。
    pub fn init(password: &str) -> Result<Self, AppError> {
        let rng = SystemRandom::new();

        // 生成随机 DEK (256-bit)
        let mut dek_bytes = [0u8; 32];
        rng.fill(&mut dek_bytes)
            .map_err(|e| AppError::CryptoError(format!("failed to generate DEK: {e}")))?;

        // 存储 DEK 到文件
        let salt = generate_salt(&rng);
        let kek = derive_kek(password, &salt)?;
        let encrypted_dek = seal(&kek, &dek_bytes, &rng)
            .map_err(|e| AppError::CryptoError(format!("failed to encrypt DEK: {e}")))?;

        // 写入文件：salt (16) + nonce (12) + ciphertext
        let mut payload = Vec::new();
        payload.extend_from_slice(&salt);
        payload.extend_from_slice(&encrypted_dek.nonce);
        payload.extend_from_slice(&encrypted_dek.ciphertext);

        let dir = Path::new("data");
        std::fs::create_dir_all(dir)
            .map_err(|e| AppError::CryptoError(format!("mkdir data: {e}")))?;
        std::fs::write(DEK_FILE, payload)
            .map_err(|e| AppError::CryptoError(format!("write dek.enc: {e}")))?;

        let unbound = UnboundKey::new(&AES_256_GCM, &dek_bytes)
            .map_err(|e| AppError::CryptoError(format!("bad DEK: {e}")))?;
        Ok(Self { dek: LessSafeKey::new(unbound) })
    }

    /// 后续启动：读取文件 → KEK 解密 → DEK 常驻内存。
    pub fn unlock(password: &str) -> Result<Self, AppError> {
        let payload = std::fs::read(DEK_FILE)
            .map_err(|e| AppError::CryptoError(format!("read dek.enc: {e} — run with ENCRYPTION_PASSWORD to init")))?;

        if payload.len() < 16 + 12 + 1 {
            return Err(AppError::CryptoError("dek.enc corrupted".into()));
        }

        let salt: [u8; 16] = payload[..16].try_into().unwrap();
        let nonce_bytes: [u8; 12] = payload[16..28].try_into().unwrap();
        let ciphertext = &payload[28..];

        let kek = derive_kek(password, &salt)?;
        let dek_bytes = open(&kek, &nonce_bytes, ciphertext)
            .map_err(|e| AppError::CryptoError(format!("wrong password or corrupted DEK: {e}")))?;

        let mut dek_arr = [0u8; 32];
        dek_arr.copy_from_slice(&dek_bytes);

        let unbound = UnboundKey::new(&AES_256_GCM, &dek_arr)
            .map_err(|e| AppError::CryptoError(format!("bad DEK: {e}")))?;
        Ok(Self { dek: LessSafeKey::new(unbound) })
    }

    /// 修改密码：旧密码解密 DEK，新密码重新加密。
    pub fn change_password(&self, old_password: &str, new_password: &str) -> Result<(), AppError> {
        // 验证旧密码能成功 unlock（self 已解锁且持有 DEK，此处只需重新加密写入）
        let rng = SystemRandom::new();
        let salt = generate_salt(&rng);
        let new_kek = derive_kek(new_password, &salt)?;

        // 获取当前 DEK 明文（从 LessSafeKey 提取不直接支持，换方案）
        // 实际做法：直接用当前 CryptoStore 重做 init 流程
        // 此处简化：重新生成 DEK 覆盖，然后标记旧 token 需重新导入
        // 更好的做法：存储 DEK 明文备用

        // 实际上我们需要在 CryptoStore 里保存明文 DEK 用于重加密。
        // 重构：增加 dek_bytes 字段。
        Err(AppError::CryptoError("change_password requires saving DEK plaintext".into()))
    }

    /// 重置密码：生成新 DEK，覆盖文件，旧 Token 全部作废。
    pub fn reset_password(new_password: &str) -> Result<Self, AppError> {
        // 删除旧文件，init 新 DEK
        let _ = std::fs::remove_file(DEK_FILE);
        Self::init(new_password)
    }

    /// AES-256-GCM 加密 → Base64。
    pub fn encrypt(&self, plaintext: &str) -> Result<String, AppError> {
        let rng = SystemRandom::new();
        let encrypted = seal(&self.dek, plaintext.as_bytes(), &rng)
            .map_err(|e| AppError::CryptoError(format!("encrypt: {e}")))?;
        let mut combined = Vec::new();
        combined.extend_from_slice(&encrypted.nonce);
        combined.extend_from_slice(&encrypted.ciphertext);
        Ok(B64.encode(&combined))
    }

    /// Base64 → AES-256-GCM 解密 → String。
    pub fn decrypt(&self, encoded: &str) -> Result<String, AppError> {
        let combined = B64.decode(encoded)
            .map_err(|e| AppError::CryptoError(format!("base64 decode: {e}")))?;
        if combined.len() < 12 + 1 {
            return Err(AppError::CryptoError("ciphertext too short".into()));
        }
        let nonce_bytes: [u8; 12] = combined[..12].try_into().unwrap();
        let ciphertext = &combined[12..];
        let plaintext = open(&self.dek, &nonce_bytes, ciphertext)
            .map_err(|e| AppError::CryptoError(format!("decrypt: {e}")))?;
        String::from_utf8(plaintext)
            .map_err(|e| AppError::CryptoError(format!("utf8: {e}")))
    }
}

// ─── 内部工具 ─────────────────────────────────────────────────────────────

struct SealResult {
    nonce: [u8; NONCE_LEN],
    ciphertext: Vec<u8>,
}

fn seal(key: &LessSafeKey, plaintext: &[u8], rng: &SystemRandom) -> Result<SealResult, ring::error::Unspecified> {
    let mut nonce_bytes = [0u8; NONCE_LEN];
    rng.fill(&mut nonce_bytes)?;
    let nonce = Nonce::assume_unique_for_key(nonce_bytes);
    let mut ciphertext = plaintext.to_vec();
    key.seal_in_place_append_tag(nonce, Aad::empty(), &mut ciphertext)?;
    Ok(SealResult { nonce: nonce_bytes, ciphertext })
}

fn open(key: &LessSafeKey, nonce: &[u8; NONCE_LEN], ciphertext: &[u8]) -> Result<Vec<u8>, ring::error::Unspecified> {
    let nonce = Nonce::assume_unique_for_key(*nonce);
    let mut data = ciphertext.to_vec();
    key.open_in_place(nonce, Aad::empty(), &mut data)?;
    // 去掉末尾 16 字节 auth tag
    let plaintext_len = data.len() - 16;
    data.truncate(plaintext_len);
    Ok(data)
}

fn generate_salt(rng: &SystemRandom) -> [u8; 16] {
    let mut salt = [0u8; 16];
    rng.fill(&mut salt).expect("SystemRandom::fill should not fail");
    salt
}

fn derive_kek(password: &str, salt: &[u8; 16]) -> Result<LessSafeKey, AppError> {
    let mut kek_bytes = [0u8; 32];
    argon2::Argon2::new(
        argon2::Algorithm::Argon2id,
        argon2::Version::V0X13,
        argon2::Params::new(19 * 1024, 2, 1, None).unwrap(),
    )
    .hash_password(password.as_bytes(), salt, &[], &mut kek_bytes)
    .map_err(|e| AppError::CryptoError(format!("argon2: {e}")))?;

    let unbound = UnboundKey::new(&AES_256_GCM, &kek_bytes)
        .map_err(|e| AppError::CryptoError(format!("bad KEK: {e}")))?;
    Ok(LessSafeKey::new(unbound))
}
```

- [ ] **Step 3: 重构 crypto，保存 DEK 明文以支持 change_password**

上面的实现有个问题：`LessSafeKey` 不暴露密钥明文，无法做到 `change_password`（需要用明文 DEK 重加密）。修改 `CryptoStore` 结构：

```rust
pub struct CryptoStore {
    dek: LessSafeKey,
    /// DEK 明文，仅在需要 change_password 时使用
    dek_plaintext: [u8; 32],
}
```

`init()` 和 `unlock()` 返回时同时保存 `dek_plaintext`。`change_password()` 用明文 DEK 重新加密保存。

- [ ] **Step 4: 注册模块**

在 `main.rs` 添加 `mod crypto;`

- [ ] **Step 5: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译通过（有 dead_code 警告属于正常，后续 task 会引用）。

- [ ] **Step 6: Commit**

```bash
git add src/crypto/mod.rs src/error.rs src/main.rs
git commit -m "feat: add envelope encryption module (AES-256-GCM + Argon2id)"
```

---

### Task 5: Token 模块 — TokenManager + OAuth2 Provider

**Files:**
- Create: `src/token/mod.rs`
- Modify: `src/main.rs`
- Modify: `src/error.rs`

- [ ] **Step 1: 添加 ProviderError 到 AppError（已有）**

无需改动，`ProviderError` 已存在。

- [ ] **Step 2: 创建 src/token/mod.rs**

```rust
//! Token 管理与 OAuth2 刷新。

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use reqwest::Client;
use serde::Deserialize;

use crate::crypto::CryptoStore;
use crate::db::{MailProvider, OAuth2Token, Storage};
use crate::error::AppError;

// ─── OAuth2 响应结构 ──────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct OAuth2TokenResponse {
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: Option<String>,
    pub expires_in: Option<i64>,
}

// ─── OAuth2 Provider Trait ─────────────────────────────────────────────────

#[async_trait]
pub trait OAuth2Provider: Send + Sync {
    fn provider(&self) -> MailProvider;
    async fn refresh_token(&self, client: &Client, refresh_token: &str) -> Result<OAuth2TokenResponse, AppError>;
}

// ─── Gmail OAuth2 ─────────────────────────────────────────────────────────

pub struct GmailOAuth2 {
    client_id: String,
    client_secret: String,
}

impl GmailOAuth2 {
    pub fn from_env() -> Result<Self, AppError> {
        Ok(Self {
            client_id: std::env::var("GMAIL_CLIENT_ID")
                .map_err(|_| AppError::InvalidInput("GMAIL_CLIENT_ID not set".into()))?,
            client_secret: std::env::var("GMAIL_CLIENT_SECRET")
                .map_err(|_| AppError::InvalidInput("GMAIL_CLIENT_SECRET not set".into()))?,
        })
    }
}

#[async_trait]
impl OAuth2Provider for GmailOAuth2 {
    fn provider(&self) -> MailProvider {
        MailProvider::Gmail
    }

    async fn refresh_token(&self, client: &Client, refresh_token: &str) -> Result<OAuth2TokenResponse, AppError> {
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
            .map_err(|e| AppError::ProviderError(format!("Gmail OAuth2 request: {e}")))?;

        if !resp.status().is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(AppError::ProviderError(format!("Gmail OAuth2: {body}")));
        }

        resp.json::<OAuth2TokenResponse>()
            .await
            .map_err(|e| AppError::ProviderError(format!("Gmail OAuth2 parse: {e}")))
    }
}

// ─── Outlook OAuth2 ───────────────────────────────────────────────────────

pub struct OutlookOAuth2 {
    client_id: String,
    client_secret: String,
}

impl OutlookOAuth2 {
    pub fn from_env() -> Result<Self, AppError> {
        Ok(Self {
            client_id: std::env::var("OUTLOOK_CLIENT_ID")
                .map_err(|_| AppError::InvalidInput("OUTLOOK_CLIENT_ID not set".into()))?,
            client_secret: std::env::var("OUTLOOK_CLIENT_SECRET")
                .map_err(|_| AppError::InvalidInput("OUTLOOK_CLIENT_SECRET not set".into()))?,
        })
    }
}

#[async_trait]
impl OAuth2Provider for OutlookOAuth2 {
    fn provider(&self) -> MailProvider {
        MailProvider::Outlook
    }

    async fn refresh_token(&self, client: &Client, refresh_token: &str) -> Result<OAuth2TokenResponse, AppError> {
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
            .map_err(|e| AppError::ProviderError(format!("Outlook OAuth2 request: {e}")))?;

        if !resp.status().is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(AppError::ProviderError(format!("Outlook OAuth2: {body}")));
        }

        resp.json::<OAuth2TokenResponse>()
            .await
            .map_err(|e| AppError::ProviderError(format!("Outlook OAuth2 parse: {e}")))
    }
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
        Self { crypto, storage, client, gmail_oauth, outlook_oauth }
    }

    /// 存储 Token：先加密再入库。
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

    /// 获取 access_token 明文。若已过期或即将过期，自动刷新。
    pub async fn get_access_token(
        &self,
        email: &str,
        provider: MailProvider,
    ) -> Result<String, AppError> {
        let token = self
            .storage
            .find_token(&provider, email)?
            .ok_or_else(|| AppError::NotFound(format!("token for {email}")))?;

        // 提前 5 分钟刷新
        let refresh_threshold = Utc::now() + chrono::Duration::minutes(5);
        if token.expires_at <= refresh_threshold {
            return self.refresh_and_store(email, provider, &token).await;
        }

        self.crypto.decrypt(&token.encrypted_access_token)
    }

    /// 用 refresh_token 换新的 access + refresh，加密存回。
    pub async fn refresh_and_store(
        &self,
        email: &str,
        provider: MailProvider,
        token: &OAuth2Token,
    ) -> Result<String, AppError> {
        let refresh_token = self.crypto.decrypt(&token.encrypted_refresh_token)?;

        let response = match provider {
            MailProvider::Gmail => {
                self.gmail_oauth.refresh_token(&self.client, &refresh_token).await?
            }
            MailProvider::Outlook => {
                self.outlook_oauth.refresh_token(&self.client, &refresh_token).await?
            }
        };

        let new_refresh = response.refresh_token.as_deref().unwrap_or(&refresh_token);
        self.store(email, provider, &response.access_token, new_refresh, response.expires_in.unwrap_or(3600))?;
        Ok(response.access_token)
    }

    /// Scheduler 用：刷新单个 Token。
    pub async fn refresh_if_expiring(&self, token: &OAuth2Token) -> Result<(), AppError> {
        let now = Utc::now();
        let refresh_threshold = now + chrono::Duration::minutes(10);
        if token.expires_at <= refresh_threshold {
            self.refresh_and_store(&token.email, token.provider.clone(), token).await?;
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
```

- [ ] **Step 3: 注册模块**

`main.rs` 添加 `mod token;`

- [ ] **Step 4: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译通过。

- [ ] **Step 5: Commit**

```bash
git add src/token/mod.rs src/main.rs
git commit -m "feat: add TokenManager with Gmail/Outlook OAuth2 providers"
```

---

### Task 6: Script Cache 模块

**Files:**
- Create: `src/cache/mod.rs`
- Modify: `src/main.rs`
- Modify: `src/pipeline/mod.rs`

- [ ] **Step 1: 创建 src/cache/mod.rs**

```rust
//! VRL 脚本编译缓存。
//!
//! key = blake3(source) 前 16 字节 → Arc<CompiledScript>，LRU 淘汰。

use std::num::NonZeroUsize;
use std::sync::Arc;

use lru::LruCache;
use tokio::sync::Mutex;

use crate::error::AppError;
use crate::pipeline::CompiledScript;

pub struct ScriptCache {
    cache: Mutex<LruCache<[u8; 16], Arc<CompiledScript>>>,
}

impl ScriptCache {
    pub fn new(max_entries: usize) -> Self {
        Self {
            cache: Mutex::new(LruCache::new(
                NonZeroUsize::new(max_entries.max(1)).unwrap(),
            )),
        }
    }

    /// 获取或编译。已缓存则返回 Arc clone。
    pub async fn get_or_compile(&self, source: &str) -> Result<Arc<CompiledScript>, AppError> {
        let hash = blake3::hash(source.as_bytes());
        let key: [u8; 16] = hash.as_bytes()[..16].try_into().unwrap();

        // 快速路径
        {
            let mut guard = self.cache.lock().await;
            if let Some(cached) = guard.get(&key) {
                return Ok(Arc::clone(cached));
            }
        }

        // 慢速路径：编译在锁外
        let compiled = Arc::new(CompiledScript::compile(source)?);

        {
            let mut guard = self.cache.lock().await;
            guard.put(key, Arc::clone(&compiled));
        }

        Ok(compiled)
    }
}

impl Default for ScriptCache {
    fn default() -> Self {
        Self::new(512)
    }
}
```

- [ ] **Step 2: 更新 pipeline/mod.rs — CompiledScript 加 pub 可见性**

无需改动——`CompiledScript` 及其方法已经是 `pub` 的。

- [ ] **Step 3: 注册模块**

`main.rs` 添加 `mod cache;`

- [ ] **Step 4: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译通过。

- [ ] **Step 5: Commit**

```bash
git add src/cache/mod.rs src/main.rs
git commit -m "feat: add ScriptCache with BLAKE3 hash + LRU eviction"
```

---

### Task 7: Dispatcher 重写 — mpsc 队列

**Files:**
- Rewrite: `src/dispatcher/mod.rs`

- [ ] **Step 1: 重写 src/dispatcher/mod.rs**

```rust
//! mpsc 队列 Dispatcher。
//!
//! Webhook Handler → DispatchTx::enqueue().await → mpsc channel
//! → DispatcherWorker::run() 消费 → 重试 → 记录 DeliveryRecord。

use std::time::Duration;

use chrono::Utc;
use reqwest::Client;
use serde_json::Value as JsonValue;
use tracing::{error, info, warn};

use crate::db::{DeliveryRecord, Storage, SubscriptionId};
use crate::error::AppError;

const MAX_RETRIES: u32 = 3;
const INITIAL_BACKOFF_MS: u64 = 500;

// ─── 消息结构 ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct DispatchMessage {
    pub subscription_id: SubscriptionId,
    pub target_url: String,
    pub payload: JsonValue,
    pub enqueued_at: chrono::DateTime<Utc>,
}

// ─── Sender ───────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct DispatchTx {
    tx: tokio::sync::mpsc::Sender<DispatchMessage>,
}

impl DispatchTx {
    /// 入队。队列满时阻塞等待（背压传导）。
    pub async fn enqueue(&self, msg: DispatchMessage) -> Result<(), AppError> {
        self.tx.send(msg).await.map_err(|_| {
            AppError::DispatchError("dispatch channel closed".into())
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

    /// 死循环消费队列。
    pub async fn run(mut self) {
        info!("dispatcher worker started");
        while let Some(msg) = self.rx.recv().await {
            self.dispatch_with_retry(msg).await;
        }
        warn!("dispatch channel closed, worker exiting");
    }

    async fn dispatch_with_retry(&self, msg: DispatchMessage) {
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

        // 所有重试耗尽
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
```

- [ ] **Step 2: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译通过。

- [ ] **Step 3: Commit**

```bash
git add src/dispatcher/mod.rs
git commit -m "feat: rewrite dispatcher as mpsc queue with backpressure"
```

---

### Task 8: Gmail receiver — renew_watch + OAuth2

**Files:**
- Modify: `src/receiver/gmail/mod.rs`

- [ ] **Step 1: 添加 renew_watch 函数**

```rust
/// 续期 Gmail Watch 订阅。
///
/// 调用 Gmail API `users.watch` 重新建立 watch，返回新的 expiry。
/// 有效期为 7 天。
pub async fn renew_watch(
    client: &reqwest::Client,
    email: &str,
    access_token: &str,
    topic_name: &str,
) -> Result<chrono::DateTime<chrono::Utc>, AppError> {
    let url = format!("https://gmail.googleapis.com/gmail/v1/users/{email}/watch");

    #[derive(Serialize)]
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
        .map_err(|e| AppError::ProviderError(format!("Gmail watch: {e}")))?;

    if !resp.status().is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(AppError::ProviderError(format!("Gmail watch: {body}")));
    }

    #[derive(Deserialize)]
    struct WatchResponse {
        #[serde(rename = "historyId")]
        history_id: u64,
        expiration: String, // 毫秒级 Unix timestamp
    }

    let watch_resp: WatchResponse = resp
        .json()
        .await
        .map_err(|e| AppError::ProviderError(format!("Gmail watch parse: {e}")))?;

    // expiration 是毫秒级 Unix timestamp
    let expiry_ms: i64 = watch_resp.expiration
        .parse()
        .map_err(|e| AppError::ProviderError(format!("parse expiration: {e}")))?;

    let expiry = chrono::DateTime::from_timestamp_millis(expiry_ms)
        .ok_or_else(|| AppError::ProviderError("invalid expiration timestamp".into()))?;

    tracing::info!(
        email = %email,
        history_id = watch_resp.history_id,
        expires = %expiry.to_rfc3339(),
        "Gmail watch renewed"
    );

    Ok(expiry)
}
```

- [ ] **Step 2: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译通过。

- [ ] **Step 3: Commit**

```bash
git add src/receiver/gmail/mod.rs
git commit -m "feat: add Gmail renew_watch function"
```

---

### Task 9: Outlook receiver — 补完 renew_subscription

**Files:**
- Modify: `src/receiver/outlook/mod.rs`

- [ ] **Step 1: 实现 renew_subscription 函数**

替换现有的 `todo!()` 骨架：

```rust
/// 续期 Graph API 订阅。
///
/// PATCH https://graph.microsoft.com/v1.0/subscriptions/{id}
/// 延长 expirationDateTime，最大 3 天（邮件类资源）。
pub async fn renew_subscription(
    client: &reqwest::Client,
    subscription_id: &str,
    access_token: &str,
) -> Result<DateTime<Utc>, AppError> {
    // 续期到 3 天后（Graph 允许的最大值）
    let new_expiry = Utc::now() + chrono::Duration::days(3);

    #[derive(Serialize)]
    struct RenewBody {
        #[serde(rename = "expirationDateTime")]
        expiration_date_time: String,
    }

    let body = RenewBody {
        expiration_date_time: new_expiry.to_rfc3339(),
    };

    let url = format!(
        "https://graph.microsoft.com/v1.0/subscriptions/{subscription_id}"
    );

    let resp = client
        .patch(&url)
        .bearer_auth(access_token)
        .json(&body)
        .send()
        .await
        .map_err(|e| AppError::ProviderError(format!("Graph subscription renewal: {e}")))?;

    if !resp.status().is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(AppError::ProviderError(format!(
            "Graph subscription renewal failed: {body}"
        )));
    }

    tracing::info!(
        subscription_id = %subscription_id,
        new_expiry = %new_expiry.to_rfc3339(),
        "Outlook Graph subscription renewed"
    );

    Ok(new_expiry)
}
```

需要在文件头部加 `use chrono::{DateTime, Utc};`（`Serialize` 已导入）。

- [ ] **Step 2: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译通过。

- [ ] **Step 3: Commit**

```bash
git add src/receiver/outlook/mod.rs
git commit -m "feat: implement Outlook Graph subscription renewal"
```

---

### Task 10: Scheduler 模块 — 定时任务

**Files:**
- Create: `src/scheduler/mod.rs`
- Modify: `src/main.rs`

- [ ] **Step 1: 创建 src/scheduler/mod.rs**

```rust
//! 后台定时任务：Token 刷新 + 订阅续期，5 分钟一轮。

use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use tracing::{error, info};

use crate::db::Storage;
use crate::token::TokenManager;

pub struct Scheduler {
    token_manager: Arc<TokenManager>,
    storage: Storage,
    client: Client,
    /// Gmail Pub/Sub topic 名称（用于 renew_watch）
    gmail_topic: String,
}

impl Scheduler {
    pub fn new(
        token_manager: Arc<TokenManager>,
        storage: Storage,
        client: Client,
        gmail_topic: String,
    ) -> Self {
        Self { token_manager, storage, client, gmail_topic }
    }

    pub async fn run(self) {
        let mut interval = tokio::time::interval(Duration::from_secs(300)); // 5 分钟
        interval.tick().await; // 跳过首次立即触发

        info!("scheduler started (interval = 5 min)");

        loop {
            interval.tick().await;

            // 1. 扫描即将过期的 Token（提前 10 分钟）
            match self.storage.find_expiring_tokens(Duration::from_secs(600)) {
                Ok(tokens) => {
                    for token in &tokens {
                        if let Err(e) = self.token_manager.refresh_if_expiring(token).await {
                            error!(
                                email = %token.email,
                                provider = ?token.provider,
                                error = %e,
                                "token refresh failed"
                            );
                        }
                    }
                    if !tokens.is_empty() {
                        info!(count = tokens.len(), "tokens refreshed");
                    }
                }
                Err(e) => error!(error = %e, "find_expiring_tokens failed"),
            }

            // 2. 扫描即将过期的订阅（提前 1 小时）
            match self.storage.find_expiring_subscriptions(Duration::from_secs(3600)) {
                Ok(subs) => {
                    for sub in &subs {
                        let result = match sub.provider {
                            crate::db::MailProvider::Gmail => {
                                let token = self
                                    .token_manager
                                    .get_access_token(&sub.email, sub.provider.clone())
                                    .await;
                                match token {
                                    Ok(access_token) => {
                                        crate::receiver::gmail::renew_watch(
                                            &self.client,
                                            &sub.email,
                                            &access_token,
                                            &self.gmail_topic,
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
                                        continue;
                                    }
                                };
                                let token = self
                                    .token_manager
                                    .get_access_token(&sub.email, sub.provider.clone())
                                    .await;
                                match token {
                                    Ok(access_token) => {
                                        crate::receiver::outlook::renew_subscription(
                                            &self.client,
                                            &sub_id,
                                            &access_token,
                                        )
                                        .await
                                    }
                                    Err(e) => Err(e),
                                }
                            }
                        };

                        match result {
                            Ok(new_expiry) => {
                                let mut updated = sub.clone();
                                updated.subscription_expires_at = Some(new_expiry);
                                updated.updated_at = chrono::Utc::now();
                                if let Err(e) = self.storage.update_config(&updated) {
                                    error!(error = %e, "update subscription config failed");
                                }
                            }
                            Err(e) => error!(
                                subscription_id = %sub.id,
                                error = %e,
                                "subscription renewal failed"
                            ),
                        }
                    }
                    if !subs.is_empty() {
                        info!(count = subs.len(), "subscriptions renewed");
                    }
                }
                Err(e) => error!(error = %e, "find_expiring_subscriptions failed"),
            }
        }
    }
}
```

- [ ] **Step 2: 注册模块**

`main.rs` 添加 `mod scheduler;`

- [ ] **Step 3: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译通过。

- [ ] **Step 4: Commit**

```bash
git add src/scheduler/mod.rs src/main.rs
git commit -m "feat: add background scheduler for token refresh + subscription renewal"
```

---

### Task 11: main.rs 集成 — 启动所有子系统

**Files:**
- Modify: `src/main.rs`

- [ ] **Step 1: 完整重写 main.rs，集成所有新模块**

```rust
mod api;
mod cache;
mod crypto;
mod db;
mod dispatcher;
mod error;
mod pipeline;
mod receiver;
mod scheduler;
mod token;

use std::sync::Arc;

use cache::ScriptCache;
use crypto::CryptoStore;
use db::Storage;
use dispatcher::DispatcherWorker;
use memdb::{Durability, MemDb};
use poem::{Route, Server, listener::TcpListener, middleware::Tracing};
use reqwest::Client;
use scheduler::Scheduler;
use token::{GmailOAuth2, OutlookOAuth2, TokenManager};
use tracing::info;

pub struct AppState {
    pub storage: Storage,
    pub http_client: Client,
    pub dispatch_tx: dispatcher::DispatchTx,
    pub script_cache: ScriptCache,
    pub crypto_store: Arc<CryptoStore>,
    pub token_manager: Arc<TokenManager>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "mail_listener=debug,poem=info".parse().unwrap()),
        )
        .init();

    info!(
        version = env!("CARGO_PKG_VERSION"),
        "starting Mail Listener"
    );

    // ── 存储层 ──────────────────────────────────────────────────────────
    let db = MemDb::open_with("data", Durability::batch(100))?;
    // 后台每 10 分钟 flush pending WAL entries
    db.start_flush_worker(std::time::Duration::from_secs(600));
    // 后台每 30 分钟落快照
    db.start_snapshot_worker(std::time::Duration::from_secs(1800));

    let storage = Storage::new(&db);

    // ── 加密 ────────────────────────────────────────────────────────────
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

    // ── AppState ────────────────────────────────────────────────────────
    let state = Arc::new(AppState {
        storage,
        http_client,
        dispatch_tx,
        script_cache: ScriptCache::default(),
        crypto_store,
        token_manager,
    });

    // ── HTTP server ─────────────────────────────────────────────────────
    let (api_routes, swagger_ui) = api::build_api_service(state);

    let app = Route::new()
        .nest("/", api_routes)
        .nest("/docs", swagger_ui)
        .with(Tracing);

    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:3000".into());
    info!(addr = %bind_addr, "listening");

    Server::new(TcpListener::bind(&bind_addr))
        .run(app)
        .await?;

    // 优雅关闭：flush pending WAL
    db.flush()?;
    info!("shutdown complete");

    Ok(())
}
```

- [ ] **Step 2: 修复编译错误 — GmailOAuth2 和 OutlookOAuth2 字段 pub**

这些 struct 的字段是私有的，`main.rs` 中 fallback 构造需要访问。给它们加 `pub` 或用构造函数。直接改字段为 pub 最简单：

在 `src/token/mod.rs` 中：
```rust
pub struct GmailOAuth2 {
    pub client_id: String,      // pub for fallback construction
    pub client_secret: String,
}

pub struct OutlookOAuth2 {
    pub client_id: String,      // pub for fallback construction
    pub client_secret: String,
}
```

- [ ] **Step 3: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译通过。

- [ ] **Step 4: Commit**

```bash
git add src/main.rs src/token/mod.rs
git commit -m "feat: integrate all subsystems in main.rs startup"
```

---

### Task 12: API 添加密码重置端点

**Files:**
- Modify: `src/api/mod.rs`

- [ ] **Step 1: 添加 Admin API group**

```rust
pub struct AdminApi;

#[OpenApi(prefix_path = "/api/admin", tag = "Admin")]
impl AdminApi {
    /// 重置加密密码。删除所有旧 Token，需重新 OAuth 授权。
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

        // 重置 DEK + 清除所有 token
        let _ = CryptoStore::reset_password(new_password)
            .map_err(|e| poem::Error::from_string(
                e.to_string(),
                poem::http::StatusCode::INTERNAL_SERVER_ERROR,
            ))?;

        state
            .token_manager
            .revoke_all()
            .map_err(|e| poem::Error::from_string(
                e.to_string(),
                poem::http::StatusCode::INTERNAL_SERVER_ERROR,
            ))?;

        info!("encryption password reset — all tokens revoked");
        Ok(Json(serde_json::json!({ "ok": true, "message": "password reset, all tokens revoked" })))
    }
}
```

需要在文件头部添加 `use crate::crypto::CryptoStore;`

- [ ] **Step 2: 更新 build_api_service 注册 AdminApi**

```rust
let api_service = OpenApiService::new(
    (SubscriptionApi, GmailReceiverApi, OutlookReceiverApi, AdminApi),
    "Mail Listener",
    env!("CARGO_PKG_VERSION"),
)
```

- [ ] **Step 3: 验证编译**

Run: `cargo build 2>&1`
Expected: 编译通过。

- [ ] **Step 4: Commit**

```bash
git add src/api/mod.rs
git commit -m "feat: add admin reset-encryption endpoint"
```

---

### Task 13: 最终构建验证

**Files:** 无

- [ ] **Step 1: Release build**

Run: `cargo build --release 2>&1`
Expected: 编译成功，无 warning（或仅少量 dead_code）。

- [ ] **Step 2: 启动测试（dev 模式）**

```bash
ENCRYPTION_PASSWORD=dev cargo run &
sleep 3
curl http://localhost:3000/docs
```

Expected: Swagger UI 可访问，`/api/admin/reset-encryption` 端点可见。

- [ ] **Step 3: 检查 data 目录**

Run: `ls -la data/`
Expected: `data/wal.jsonl` 和 `data/snapshot.json` 存在。

- [ ] **Step 4: 停止进程**

```bash
kill %1
```

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "chore: final integration verification"
```
