# Design Spec: OAuth2 Token Refresh + Dispatcher Queue + Script Cache

**Date**: 2026-06-13
**Status**: approved

## Overview

给 mail-listener 添加三个子系统：

1. **信封加密 + OAuth2 Token 刷新 + 订阅续期后台定时任务**
2. **Dispatcher 改为 tokio::sync::mpsc 队列，支持背压控制**
3. **CompiledScript 用 Arc + LRU 缓存，避免相同脚本重复编译**

---

## 1. Crypto Module (`src/crypto/mod.rs`)

### 职责

信封加密（Envelope Encryption），只负责 Token 的加解密。

### 架构

```
DEK (随机 256-bit)
  ├── ciphertext（存磁盘: data/dek.enc）
  └── 内存明文（启动后解密一次）

KEK = Argon2id(password, salt)
  └── 只用来加/解密 DEK
```

### 接口

| 操作 | 说明 |
|------|------|
| `CryptoStore::init(password)` | 首次启动：随机生成 DEK → KEK 加密 → 写入 `dek.enc` |
| `CryptoStore::unlock(password)` | 后续启动：读取 `dek.enc` → KEK 解密 → DEK 常驻内存 |
| `change_password(old, new)` | 用旧密码解密 DEK，新密码重新加密 |
| `reset_password(new)` | 生成新 DEK，覆盖 `dek.enc`，旧 Token 全部作废 |
| `encrypt(plaintext) -> String` | DEK → AES-256-GCM → Base64 ciphertext |
| `decrypt(ciphertext: &str) -> String` | Base64 decode → AES-256-GCM → plaintext |

### 密码来源

启动时从环境变量 `ENCRYPTION_PASSWORD` 读取。若 `dek.enc` 不存在 → 自动 `init()`，首次启动；若存在 → `unlock()` 解密，密码错误则 panic 退出。

### 依赖

- `ring` (AEAD + Argon2)

### 密码重置 API

```
POST /api/admin/reset-encryption
Body: { "new_password": "xxx" }

→ CryptoStore::reset_password(new_password)
→ 清空所有旧 token 记录
→ 用户需重新 OAuth 授权
```

---

## 2. Token Storage + Refresh (`src/token/mod.rs`)

### 数据结构

```rust
struct OAuth2Token {
    email: String,                        // 按 email 索引
    provider: MailProvider,
    encrypted_access_token: String,       // AES-256-GCM Base64
    encrypted_refresh_token: String,      // AES-256-GCM Base64
    expires_at: DateTime<Utc>,
    refresh_before: Duration,             // 默认 5 分钟
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}
```

### TokenRepository Trait (加到 `src/storage/mod.rs`)

```rust
#[async_trait]
pub trait TokenRepository: Send + Sync + 'static {
    async fn upsert_token(&self, token: OAuth2Token) -> Result<(), AppError>;
    async fn find_token(&self, provider: MailProvider, email: &str) -> Result<Option<OAuth2Token>, AppError>;
    async fn delete_token(&self, provider: MailProvider, email: &str) -> Result<(), AppError>;
    async fn find_expiring_tokens(&self, within: Duration) -> Result<Vec<OAuth2Token>, AppError>;
    async fn delete_all(&self) -> Result<(), AppError>;
}
```

### TokenManager（业务层）

持有 `Arc<CryptoStore>` + `Arc<dyn TokenRepository>`。

| 操作 | 说明 |
|------|------|
| `store(email, provider, access, refresh, expires)` | 加密 access + refresh → upsert 入库 |
| `get_access_token(email, provider)` | 解密 → 若快过期自动 refresh → 返回 access_token |
| `refresh(email, provider)` | 用 refresh_token 换新的 → 加密存回 |
| `list_all()` | 列出所有 token（不含明文） |
| `revoke(email, provider)` | 删除 |
| `revoke_all()` | 全部删除（密码重置时调用） |

### OAuth2 Provider Trait

```rust
#[async_trait]
trait OAuth2Provider: Send + Sync {
    async fn refresh_token(&self, refresh_token: &str) -> Result<OAuth2TokenResponse, AppError>;
    fn provider(&self) -> MailProvider;
}
```

各 provider 对接各自的 OAuth2 endpoint：
- Gmail: `POST https://oauth2.googleapis.com/token`
- Outlook: `POST https://login.microsoftonline.com/common/oauth2/v2.0/token`

### OAuth2 Client 配置

`client_id` / `client_secret` 从环境变量读取，每个 provider 独立：

```rust
struct GmailOAuth2Config {
    client_id: String,      // from env GMAIL_CLIENT_ID
    client_secret: String,  // from env GMAIL_CLIENT_SECRET
}

struct OutlookOAuth2Config {
    client_id: String,      // from env OUTLOOK_CLIENT_ID
    client_secret: String,  // from env OUTLOOK_CLIENT_SECRET
}
```

### MockStorage 扩展

`MockStorage` 额外实现 `TokenRepository`，内部用 `HashMap<(MailProvider, String), OAuth2Token>` 存储。

---

## 3. Scheduler (`src/scheduler/mod.rs`)

### 职责

后台常驻 tokio task，5 分钟一轮：

1. 扫描即将过期的 Token（提前 10 分钟刷新）
2. 扫描即将过期的提供方订阅（提前 1 小时续期）

### 订阅配置扩展

`SubscriptionConfig` 新增两个字段：

```rust
pub struct SubscriptionConfig {
    // ...existing fields...
    /// 被监听的邮箱地址（按 email 关联 Token）
    pub email: String,
    /// 提供方订阅过期时间（Gmail watch 7天 / Outlook 3天）
    pub subscription_expires_at: Option<DateTime<Utc>>,
}
```

`ConfigRepository` 新增方法：

```rust
async fn find_expiring_subscriptions(&self, within: Duration) -> Result<Vec<SubscriptionConfig>, AppError>;
```

### 伪代码

```text
loop {
    expiring_tokens = token_repo.find_expiring_tokens(10 min)

    for token in expiring_tokens {
        provider.refresh_token(&token.refresh_token)
        token_manager.store(new_token)
    }

    expiring_subs = config_repo.find_expiring_subscriptions(1 hour)

    for sub in expiring_subs {
        token = token_manager.get_access_token(sub.email, sub.provider)
        match sub.provider {
            Gmail   -> gmail::renew_watch(&sub.email, &token)
            Outlook -> outlook::renew_subscription(&sub.provider_subscription_id, &token)
        }
        config_repo.update(updated_sub)
    }

    sleep(5 min)
}
```

### 订阅续期 API

| Provider | API | 最大有效期 | 实现位置 |
|----------|-----|-----------|---------|
| Gmail | `POST users/{email}/watch` | 7 天 | `receiver/gmail/mod.rs` |
| Outlook | `PATCH /v1.0/subscriptions/{id}` | 3 天 | `receiver/outlook/mod.rs`（补完骨架）|

### 启动

`main.rs` 中 `tokio::spawn(scheduler.run())`。

---

## 4. Dispatcher Queue (`src/dispatcher/mod.rs`)

### 改造

从同步调用 + 内联重试 → mpsc 队列 + 后台 worker。

### 消息结构

```rust
struct DispatchMessage {
    subscription_id: SubscriptionId,
    target_url: String,
    payload: JsonValue,
    enqueued_at: DateTime<Utc>,
}
```

### DispatcherWorker

```rust
pub struct DispatcherWorker {
    rx: tokio::sync::mpsc::Receiver<DispatchMessage>,
    client: Client,
    metadata_repo: Arc<dyn MetadataRepository>,
}
```

### DispatchTx（Clone，放入 AppState）

```rust
#[derive(Clone)]
pub struct DispatchTx {
    tx: tokio::sync::mpsc::Sender<DispatchMessage>,
}
```

| 参数 | 默认值 |
|------|--------|
| `queue_capacity` | 2048 |
| `max_retries` | 3 |
| `initial_backoff_ms` | 500 |

### 行为

- `DispatchTx::enqueue(msg)` — 入队，队列满时 `.await` 阻塞等待
- `DispatcherWorker::run()` — 死循环消费，带指数退避重试，记录 DeliveryRecord
- 消息不丢失，背压自然传导到 webhook handler

### 启动

```rust
let (worker, dispatch_tx) = DispatcherWorker::new(2048, client, metadata_repo);
tokio::spawn(worker.run());
// dispatch_tx 放入 AppState
```

---

## 5. Script Cache (`src/cache/mod.rs`)

### 职责

相同 VRL 源码只编译一次，Arc 共享，LRU 淘汰。

### 结构

```rust
pub struct ScriptCache {
    cache: Mutex<LruCache<[u8; 16], Arc<CompiledScript>>>,
}
```

| 配置 | 默认值 |
|------|--------|
| `max_entries` | 512 |

### 算法

1. 对 source 做 BLAKE3 hash，取前 16 字节作为 key
2. 快速路径：cache 命中 → `Arc::clone()` 返回（仅原子引用计数）
3. 慢速路径：cache miss → 锁外编译 → 写入 LRU → 返回 Arc

### 集成

- `AppState` 新增 `script_cache: ScriptCache`
- Pipeline 调用改为 `state.script_cache.get_or_compile(source).await?`

### 依赖

- `blake3`
- `lru`

---

## 6. Workspace 重构

### 结构

```
mail-listener/               (workspace root + binary crate)
├── Cargo.toml               (workspace manifest + binary package)
├── memdb/                   (library crate)
│   ├── Cargo.toml
│   └── src/
└── src/                     (binary crate source)
```

Root `Cargo.toml` 改为 workspace manifest，`[workspace] members = [".", "memdb"]`。共享依赖（serde, serde_json, tokio, thiserror）定义在 `[workspace.dependencies]`，binary crate 用 `workspace = true` 引用。

### memdb 替换 MockStorage

- `storage/mod.rs` 不再包含 `MockStorage`，改为基于 `memdb::MemDb` + `memdb::Collection` 实现 `ConfigRepository`、`MetadataRepository`、`TokenRepository`
- 三个 trait 各对应一个 `Collection`：`"configs"` / `"deliveries"` / `"tokens"`
- 不需要 `Arc<RwLock<HashMap>>`，memdb 内部已有 `Arc<Mutex<Inner>>` 管理并发

### memdb 启动

`main.rs` 中 `MemDb::open("data")` 启动，自动恢复 snapshot + replay WAL。可选启动 `start_snapshot_worker` 定时落快照。

---

## 7. AppState 变更

```rust
pub struct AppState {
    pub db: MemDb,                                 // new: 统一存储
    pub http_client: Client,
    pub dispatch_tx: DispatchTx,                   // new
    pub script_cache: ScriptCache,                 // new
    pub crypto_store: Arc<CryptoStore>,            // new
    pub token_manager: Arc<TokenManager>,          // new
}
```

不再需要独立的 `config_repo` / `metadata_repo` / `token_repo` Arc trait objects — 改为直接持有一个 `MemDb`，各处通过 `db.collection("configs")` 等方法拿 handle。如需 trait 抽象可后续再加。

---

## 8. 新增依赖

```toml
[workspace.dependencies]
ring    = "0.17"    # AES-256-GCM + Argon2id
blake3  = "1"       # Script 源码 hash
lru     = "0.12"    # Script 缓存淘汰
```

---

## 9. 文件变更清单

| 操作 | 文件 |
|------|------|
| 重写 | `Cargo.toml` (workspace manifest) |
| 修改 | `memdb/Cargo.toml` (workspace deps 对齐) |
| 删除 | `src/storage/mod.rs` (MockStorage 移除，trait 保留或简化) |
| 新增 | `src/db/mod.rs` (基于 memdb 的 Repository 实现) |
| 新增 | `src/crypto/mod.rs` |
| 新增 | `src/token/mod.rs` |
| 新增 | `src/scheduler/mod.rs` |
| 新增 | `src/cache/mod.rs` |
| 重写 | `src/dispatcher/mod.rs` |
| 修改 | `src/pipeline/mod.rs` |
| 修改 | `src/receiver/gmail/mod.rs` (+ renew_watch, OAuth2 provider) |
| 修改 | `src/receiver/outlook/mod.rs` (+ renew_subscription 实现, OAuth2 provider) |
| 修改 | `src/main.rs` (workspace 启动流程) |
| 修改 | `src/api/mod.rs` (+ reset-encryption endpoint) |
