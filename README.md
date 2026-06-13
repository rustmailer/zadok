# Zadok

Ultra-low latency, real-time mail-to-webhook gateway powered by Rust & VRL.
Bridging your email infrastructure to AI Agents in milliseconds.

**Status:** alpha (API-stable, actively developed)

## How it works

```
Email arrives ──▶ Gmail/Outlook ──▶ Push notification ──▶ Zadok
                                                              │
                                                     Fetch full message
                                                              │
                                                     Optional VRL transform
                                                              │
                                                     POST JSON to your URL
```

Zadok handles the OAuth2 dance, Pub/Sub topic registration, incremental polling, dedup, and retries. You get a clean webhook payload compatible with the [Unipile](https://unipile.com) format.

## Quick start

### Prerequisites

- Rust 1.80+
- Google Cloud project with Gmail API enabled (for Gmail)
- Azure AD app registration (for Outlook)

### 1. Clone and build

```bash
git clone https://github.com/rustmailer/zadok.git
cd zadok
cargo build --release
```

### 2. Configure

```bash
export ENCRYPTION_PASSWORD="your-strong-password"
export GMAIL_CLIENT_ID="..."
export GMAIL_CLIENT_SECRET="..."
export GMAIL_PUBSUB_TOPIC="projects/your-project/topics/gmail-notifications"
export OUTLOOK_CLIENT_ID="..."
export OUTLOOK_CLIENT_SECRET="..."
```

### 3. Run

```bash
./target/release/zadok
```

Server starts on `http://localhost:3000`. Swagger UI at `/docs`.

### 4. Authorize and subscribe

```bash
# Step 1: OAuth (browser flow)
open http://localhost:3000/api/oauth/authorize?provider=gmail&email=you@gmail.com

# Step 2: Create subscription
curl -X POST http://localhost:3000/api/subscriptions/ \
  -H 'Content-Type: application/json' \
  -d '{
    "provider": "gmail",
    "email": "you@gmail.com",
    "target_url": "https://your-app.example.com/webhook"
  }'
```

Done. Incoming emails are now forwarded to your `target_url`.

## Webhook payload format

```json
{
  "email_id": "provider-assigned-id",
  "account_id": "you@gmail.com",
  "event": "mail_received",
  "webhook_name": "subscription-uuid",
  "date": "2026-06-14T10:00:00Z",
  "from_attendee": {
    "display_name": "Alice",
    "identifier": "alice@example.com",
    "identifier_type": "EMAIL_ADDRESS"
  },
  "to_attendees": [{"display_name": "You", "identifier": "you@gmail.com", "identifier_type": "EMAIL_ADDRESS"}],
  "cc_attendees": [],
  "bcc_attendees": [],
  "reply_to_attendees": [],
  "provider_id": "\"...\"",
  "message_id": "<abc123@mail.gmail.com>",
  "has_attachments": false,
  "subject": "Hello from Alice",
  "body": "<html>...</html>",
  "body_plain": "Hello!",
  "attachments": [],
  "folders": ["INBOX"],
  "role": "to",
  "is_complete": true,
  "origin": "zadok"
}
```

## VRL scripting

Optionally include a `vrl_script` field in your subscription to filter or transform payloads before delivery. Scripts run in [Vector Remap Language](https://vector.dev/docs/reference/vrl/):

```vrl
# Drop messages without "urgent" in subject
if !contains(string!(.subject), "urgent") {
  abort
}

# Add metadata
.processed = true
.processed_at = now()
```

A script that calls `abort` drops the message — no webhook is delivered.

## API reference

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/oauth/authorize` | Start OAuth2 browser flow |
| `GET` | `/api/oauth/callback` | OAuth2 redirect handler |
| `POST` | `/api/oauth/token` | Exchange/store tokens directly |
| `POST` | `/api/subscriptions/` | Create a subscription |
| `GET` | `/api/subscriptions/` | List all subscriptions |
| `GET` | `/api/subscriptions/:id` | Get subscription by ID |
| `DELETE` | `/api/subscriptions/:id` | Delete a subscription |
| `POST` | `/receiver/gmail/pubsub` | Gmail Pub/Sub push endpoint |
| `POST` | `/receiver/outlook/notifications` | Outlook Graph notifications |
| `GET` | `/metrics` | Prometheus metrics |
| `POST` | `/api/admin/reset-encryption` | Rotate encryption key |

Full OpenAPI spec at `/docs` (Swagger UI).

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `BIND_ADDR` | `0.0.0.0:3000` | Listen address |
| `ENCRYPTION_PASSWORD` | `""` | Password for envelope encryption (**set this in production**) |
| `GMAIL_CLIENT_ID` | — | Google OAuth2 client ID |
| `GMAIL_CLIENT_SECRET` | — | Google OAuth2 client secret |
| `GMAIL_PUBSUB_TOPIC` | — | Gmail Pub/Sub topic (e.g. `projects/foo/topics/bar`) |
| `OUTLOOK_CLIENT_ID` | — | Microsoft OAuth2 client ID |
| `OUTLOOK_CLIENT_SECRET` | — | Microsoft OAuth2 client secret |
| `NOTIFICATION_BASE_URL` | `http://localhost:3000` | Public base URL for callbacks |
| `SCHEDULER_CONCURRENCY` | `50` | Max concurrent background tasks |

## Observability

Prometheus metrics at `GET /metrics`. All counters, histograms, and gauges use the `zadok_` prefix. A [Grafana dashboard](./grafana-dashboard.json) is included.

## Architecture

Zadok is a single Rust binary backed by [memdb](https://github.com/rustmailer/memdb), an embedded in-memory database with WAL persistence and periodic snapshots.

- **Storage:** 4 collections — `configs`, `tokens`, `seen` (dedup), `deliveries` (audit log)
- **Encryption:** Argon2id + AES-256-GCM envelope encryption for OAuth tokens
- **Dispatch:** tokio mpsc channel, 3 retries with exponential backoff
- **Scheduler:** background worker refreshing tokens, renewing subscriptions, cleaning up expired records

## License

[Apache 2.0](LICENSE)
