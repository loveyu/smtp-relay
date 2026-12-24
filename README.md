# smtp-relay

Lightweight asynchronous **SMTP-to-HTTP relay** written in Rust with durable local file spooling.

Accepts emails from any standard SMTP client (`EHLO`, `AUTH PLAIN`/`LOGIN`, `MAIL FROM`, `RCPT TO`, `DATA`), atomically persists them to a local spool directory, immediately replies `250 OK`, and forwards raw MIME payloads asynchronously via HTTPS `POST` to a central mail API with exponential backoff and idempotency keys.

## Features

- **Low footprint**: Single static binary (`x86_64-unknown-linux-musl`), pure Rust TLS (`rustls`), ~5 MB RSS.
- **Durable file spool**: Atomic `tmp -> pending -> sending -> dead` transitions with crash recovery on restart.
- **Reliable async forwarding**: Exponential backoff on network/5xx/408/429 errors; permanent 4xx moves directly to `dead/`.
- **Idempotent retries**: Every queued message gets a unique `message_id` sent both in JSON and `X-Relay-Message-Id`.
- **Flexible configuration**: YAML config file (`--config` or `SMTP_RELAY_CONFIG`), environment variable overrides, or pure environment variables.
- **Per-account routing**: Authenticate local senders via SMTP `AUTH` and map each account to a logical `route` (with optional per-account upstream overrides).
- **Optional health endpoint**: Minimal HTTP `GET /healthz` returning spool queue counters without exposing secrets.

## Quick Start

### Option 1: YAML Configuration

```bash
cp config.example.yaml config.yaml
# Edit config.yaml with your upstream URL, headers, and local SMTP accounts
./smtp-relay --config ./config.yaml
```

### Option 2: Pure Environment Variables

```bash
SMTP_RELAY_NODE="edge-01" \
SMTP_RELAY_SMTP_LISTEN_ADDR="127.0.0.1:1025" \
SMTP_RELAY_SPOOL_DIR="./spool" \
SMTP_RELAY_UPSTREAM_URL="https://api.example.com/api/notify/email/relay" \
SMTP_RELAY_UPSTREAM_HEADER_X_AUTH_TOKEN="your-secret-token" \
SMTP_RELAY_SMTP_USER="app" \
SMTP_RELAY_SMTP_PASS="strong-password" \
SMTP_RELAY_SMTP_ROUTE="app" \
./smtp-relay
```

When both a YAML file and environment variables are provided, environment variables take precedence.

## Configuration Reference

See [config.example.yaml](./config.example.yaml) for the full YAML schema.

### Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `SMTP_RELAY_CONFIG` | *(none)* | Optional path to YAML config file |
| `SMTP_RELAY_NODE` | `default` | Logical node identifier included in every payload |
| `SMTP_RELAY_SMTP_LISTEN_ADDR` | `127.0.0.1:1025` | SMTP listen address |
| `SMTP_RELAY_SMTP_HOSTNAME` | `smtp-relay.local` | Hostname advertised in `220` / `EHLO` |
| `SMTP_RELAY_SMTP_AUTH_REQUIRED` | `true` | Require `AUTH PLAIN` or `AUTH LOGIN` before `MAIL FROM` |
| `SMTP_RELAY_SMTP_MAX_MESSAGE_BYTES` | `10485760` | Maximum raw MIME size in bytes (10 MiB) |
| `SMTP_RELAY_SMTP_MAX_RECIPIENTS` | `100` | Maximum recipients per transaction |
| `SMTP_RELAY_SMTP_MAX_CONNECTIONS` | `64` | Maximum concurrent SMTP connections |
| `SMTP_RELAY_SMTP_IO_TIMEOUT_SECS` | `30` | Per-command I/O timeout in seconds |
| `SMTP_RELAY_SPOOL_DIR` | `./spool` | Directory for `pending/`, `sending/`, `dead/`, `tmp/` |
| `SMTP_RELAY_SPOOL_SCAN_INTERVAL_SECS` | `5` | Background retry scan interval |
| `SMTP_RELAY_SPOOL_MAX_ATTEMPTS` | `10` | Max delivery attempts before moving to `dead/` |
| `SMTP_RELAY_SPOOL_INITIAL_BACKOFF_SECS` | `5` | Initial retry delay (doubles each retry) |
| `SMTP_RELAY_SPOOL_MAX_BACKOFF_SECS` | `1800` | Maximum retry backoff cap |
| `SMTP_RELAY_SPOOL_WORKERS` | `2` | Concurrent HTTP forwarding workers |
| `SMTP_RELAY_UPSTREAM_URL` | *(required)* | Default HTTP `POST` target URL |
| `SMTP_RELAY_UPSTREAM_TIMEOUT_SECS` | `15` | Upstream HTTP request timeout |
| `SMTP_RELAY_UPSTREAM_SUCCESS_JSON_FIELD` | *(none)* | Optional JSON response field to assert on `2xx` (e.g. `code`) |
| `SMTP_RELAY_UPSTREAM_SUCCESS_JSON_EQUALS` | *(none)* | Expected JSON value for the asserted field (e.g. `0`, `true`, `ok`) |
| `SMTP_RELAY_UPSTREAM_HEADERS` | *(none)* | JSON object of custom headers merged into `upstream.headers` |
| `SMTP_RELAY_UPSTREAM_HEADER_<NAME>` | *(none)* | Single header shortcut (`X_AUTH_TOKEN` -> `x-auth-token`) |
| `SMTP_RELAY_HEALTH_LISTEN_ADDR` | *(disabled)* | Optional `/healthz` listen address (e.g. `127.0.0.1:1026`) |
| `SMTP_RELAY_ACCOUNTS` | *(none)* | JSON array overriding `accounts` |
| `SMTP_RELAY_SMTP_USER` / `SMTP_RELAY_SMTP_PASS` / `SMTP_RELAY_SMTP_ROUTE` | *(none)* | Single-account shortcut for env-only setups |

## Upstream HTTP Contract

`smtp-relay` sends an `application/json` `POST` request to the configured upstream URL with custom headers plus `X-Relay-Message-Id: <message_id>`:

```json
{
  "message_id": "550e8400-e29b-41d4-a716-446655440000",
  "node": "edge-01",
  "route": "app-notifications",
  "auth_user": "app-notifications",
  "mail_from": "noreply@example.com",
  "rcpt_to": ["recipient@example.com"],
  "raw_base64": "RnJvbTogbm9yZXBseUBleGFtcGxlLmNvbQ0K...",
  "received_at": 1766539200,
  "attempt": 1
}
```

### Delivery Semantics

- **Success**: HTTP `2xx` (and optional `success_json_field == success_json_equals` check passes) -> spool file deleted.
- **Permanent failure**: HTTP `4xx` except `408` and `429` -> moved to `spool/dead/` with `last_error`.
- **Retryable failure**: Network/timeout errors, HTTP `408`/`429`/`5xx`, or failed JSON assertion -> retried with exponential backoff up to `max_attempts`, then moved to `spool/dead/`.

## Building

```bash
cargo test
cargo build --release
```

Static Linux x86_64 build:

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
```

## License

MIT
