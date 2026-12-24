use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::Serialize;
use tokio::sync::{watch, Notify};

use crate::config::Config;
use crate::spool::{now_unix_secs, ClaimedMessage, Spool};

/// 转发到上游 HTTP 接口的标准 JSON 载荷。
#[derive(Debug, Serialize)]
struct RelayPayload<'a> {
    message_id: &'a str,
    node: &'a str,
    route: Option<&'a str>,
    auth_user: Option<&'a str>,
    mail_from: &'a str,
    rcpt_to: &'a [String],
    raw_base64: String,
    received_at: u64,
    attempt: u32,
}

enum DeliveryOutcome {
    Delivered,
    RetryableError(String),
    PermanentError(String),
}

/// 启动多个后台转发 worker，消费 spool 中的待投递邮件。
pub async fn run_workers(
    cfg: Arc<Config>,
    spool: Spool,
    wake_workers: Arc<Notify>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(cfg.upstream.timeout_secs))
        .user_agent(concat!("smtp-relay/", env!("CARGO_PKG_VERSION")))
        .build()?;

    let mut handles = Vec::with_capacity(cfg.spool.workers);
    for worker_id in 0..cfg.spool.workers {
        let cfg = cfg.clone();
        let spool = spool.clone();
        let wake = wake_workers.clone();
        let shutdown = shutdown.clone();
        let client = client.clone();

        handles.push(tokio::spawn(async move {
            worker_loop(worker_id, client, cfg, spool, wake, shutdown).await;
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }

    Ok(())
}

async fn worker_loop(
    worker_id: usize,
    client: reqwest::Client,
    cfg: Arc<Config>,
    spool: Spool,
    wake: Arc<Notify>,
    mut shutdown: watch::Receiver<bool>,
) {
    let scan_interval = Duration::from_secs(cfg.spool.scan_interval_secs.max(1));

    loop {
        if *shutdown.borrow() {
            break;
        }

        match spool.claim_next_due().await {
            Ok(Some(mut claimed)) => {
                claimed.meta.attempts += 1;
                let outcome = deliver_once(&client, &cfg, &claimed).await;
                match outcome {
                    DeliveryOutcome::Delivered => {
                        tracing::info!(
                            worker_id,
                            message_id = %claimed.meta.message_id,
                            route = ?claimed.meta.route,
                            attempts = claimed.meta.attempts,
                            "relayed message to upstream"
                        );
                        if let Err(err) = spool.mark_done(&claimed).await {
                            tracing::error!(
                                worker_id,
                                message_id = %claimed.meta.message_id,
                                error = %err,
                                "failed to delete delivered spool file"
                            );
                        }
                    }
                    DeliveryOutcome::PermanentError(reason) => {
                        claimed.meta.last_error = Some(reason.clone());
                        tracing::error!(
                            worker_id,
                            message_id = %claimed.meta.message_id,
                            attempts = claimed.meta.attempts,
                            error = %reason,
                            "permanent delivery failure, moving to dead spool"
                        );
                        if let Err(err) = spool.move_to_dead(&claimed).await {
                            tracing::error!(
                                worker_id,
                                message_id = %claimed.meta.message_id,
                                error = %err,
                                "failed to move message to dead spool"
                            );
                        }
                    }
                    DeliveryOutcome::RetryableError(reason) => {
                        claimed.meta.last_error = Some(reason.clone());
                        if claimed.meta.attempts >= cfg.spool.max_attempts {
                            tracing::error!(
                                worker_id,
                                message_id = %claimed.meta.message_id,
                                attempts = claimed.meta.attempts,
                                error = %reason,
                                "max delivery attempts reached, moving to dead spool"
                            );
                            if let Err(err) = spool.move_to_dead(&claimed).await {
                                tracing::error!(
                                    worker_id,
                                    message_id = %claimed.meta.message_id,
                                    error = %err,
                                    "failed to move exhausted message to dead spool"
                                );
                            }
                        } else {
                            let delay = compute_backoff_secs(
                                claimed.meta.attempts,
                                cfg.spool.initial_backoff_secs,
                                cfg.spool.max_backoff_secs,
                            );
                            claimed.meta.next_attempt_at = now_unix_secs().saturating_add(delay);
                            tracing::warn!(
                                worker_id,
                                message_id = %claimed.meta.message_id,
                                attempts = claimed.meta.attempts,
                                retry_in_secs = delay,
                                error = %reason,
                                "temporary delivery failure, scheduled retry"
                            );
                            if let Err(err) = spool.requeue(&claimed).await {
                                tracing::error!(
                                    worker_id,
                                    message_id = %claimed.meta.message_id,
                                    error = %err,
                                    "failed to requeue message"
                                );
                            }
                        }
                    }
                }
                // 队列可能还有待投递邮件，立即尝试下一封。
                continue;
            }
            Ok(None) => {}
            Err(err) => {
                tracing::error!(worker_id, error = %err, "error scanning pending spool");
            }
        }

        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            _ = wake.notified() => {}
            _ = tokio::time::sleep(scan_interval) => {}
        }
    }
}

async fn deliver_once(
    client: &reqwest::Client,
    cfg: &Config,
    claimed: &ClaimedMessage,
) -> DeliveryOutcome {
    let msg = &claimed.meta;
    let (url, raw_headers) = cfg.resolve_upstream(msg.auth_user.as_deref());
    let mut header_map = HeaderMap::new();
    for (k, v) in raw_headers {
        let Ok(name) = HeaderName::from_bytes(k.as_bytes()) else {
            return DeliveryOutcome::PermanentError(format!("invalid upstream header name: {k}"));
        };
        let Ok(val) = HeaderValue::from_str(&v) else {
            return DeliveryOutcome::PermanentError(format!(
                "invalid upstream header value for {k}"
            ));
        };
        header_map.insert(name, val);
    }
    if let Ok(val) = HeaderValue::from_str(&msg.message_id) {
        header_map.insert(HeaderName::from_static("x-relay-message-id"), val);
    }

    let payload = RelayPayload {
        message_id: &msg.message_id,
        node: &msg.node,
        route: msg.route.as_deref(),
        auth_user: msg.auth_user.as_deref(),
        mail_from: &msg.mail_from,
        rcpt_to: &msg.rcpt_to,
        raw_base64: BASE64.encode(&claimed.raw_bytes),
        received_at: msg.received_at,
        attempt: msg.attempts,
    };

    let response = match client
        .post(url)
        .headers(header_map)
        .json(&payload)
        .send()
        .await
    {
        Ok(resp) => resp,
        // 剥离 URL 防止上游 URL Query 中携带的 token/secret 落入日志或磁盘 spool。
        Err(err) => {
            return DeliveryOutcome::RetryableError(format!(
                "request failed: {}",
                err.without_url()
            ));
        }
    };

    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    let snippet = truncate_for_log(&body, 300);

    if status.is_success() {
        if let (Some(field), Some(expected)) = (
            cfg.upstream.success_json_field.as_deref(),
            cfg.upstream.success_json_equals.as_ref(),
        ) {
            match serde_json::from_str::<serde_json::Value>(&body) {
                Ok(json) if json.get(field) == Some(expected) => DeliveryOutcome::Delivered,
                Ok(_) => DeliveryOutcome::RetryableError(format!(
                    "upstream JSON assertion failed ({field} != {expected}): {snippet}"
                )),
                Err(err) => DeliveryOutcome::RetryableError(format!(
                    "upstream response is not valid JSON ({err}): {snippet}"
                )),
            }
        } else {
            DeliveryOutcome::Delivered
        }
    } else if status.is_client_error() && status.as_u16() != 408 && status.as_u16() != 429 {
        // 4xx（除超时 408 与限流 429）通常属于鉴权/参数错误，重试无意义，直接进死信。
        DeliveryOutcome::PermanentError(format!("HTTP {status}: {snippet}"))
    } else {
        DeliveryOutcome::RetryableError(format!("HTTP {status}: {snippet}"))
    }
}

fn compute_backoff_secs(attempt: u32, initial_secs: u64, max_secs: u64) -> u64 {
    let shift = attempt.saturating_sub(1).min(20);
    let factor = 1u64 << shift;
    initial_secs
        .saturating_mul(factor)
        .min(max_secs.max(initial_secs))
}

fn truncate_for_log(input: &str, max_chars: usize) -> String {
    let mut out: String = input.chars().take(max_chars).collect();
    if input.chars().count() > max_chars {
        out.push_str("...");
    }
    out
}
