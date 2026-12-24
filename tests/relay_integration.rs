use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Mutex, Notify};

use smtp_relay::config::{
    AccountConfig, Config, HealthConfig, SmtpConfig, SpoolConfig, UpstreamConfig,
};
use smtp_relay::{forwarder, health, smtp, spool};

async fn read_smtp_reply(reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>) -> String {
    let mut out = String::new();
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await.unwrap();
        assert!(n > 0, "unexpected EOF reading SMTP reply");
        out.push_str(&line);
        let bytes = line.as_bytes();
        if bytes.len() >= 4 && bytes[3] == b' ' {
            break;
        }
    }
    out
}

async fn send_cmd(
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    cmd: &str,
) -> String {
    writer.write_all(cmd.as_bytes()).await.unwrap();
    writer.write_all(b"\r\n").await.unwrap();
    writer.flush().await.unwrap();
    read_smtp_reply(reader).await
}

/// 启动可控的本地 Mock HTTP 服务端：前 `fail_times` 次返回 503，之后返回指定状态码和 JSON。
async fn start_mock_upstream(
    fail_times: usize,
    final_status: &'static str,
    final_body: &'static str,
) -> (
    String,
    Arc<Mutex<Vec<(String, serde_json::Value)>>>,
    Arc<AtomicUsize>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let counter = Arc::new(AtomicUsize::new(0));

    let cap_clone = captured.clone();
    let cnt_clone = counter.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let cap = cap_clone.clone();
            let cnt = cnt_clone.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_length = 0usize;

                loop {
                    let n = stream.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let headers_str = String::from_utf8_lossy(&buf[..pos]);
                            for line in headers_str.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.eq_ignore_ascii_case("content-length") {
                                        content_length = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(end) = header_end {
                        if buf.len() >= end + content_length {
                            break;
                        }
                    }
                }

                let end = header_end.unwrap_or(buf.len());
                let headers_str = String::from_utf8_lossy(&buf[..end]).into_owned();
                let body_bytes = &buf[end..buf.len().min(end + content_length)];
                if let Ok(json) = serde_json::from_slice::<serde_json::Value>(body_bytes) {
                    cap.lock().await.push((headers_str, json));
                }

                let call_idx = cnt.fetch_add(1, Ordering::SeqCst);
                let (status, body) = if call_idx < fail_times {
                    ("503 Service Unavailable", r#"{"code":503,"msg":"retry"}"#)
                } else {
                    (final_status, final_body)
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    (format!("http://{addr}/relay"), captured, counter)
}

#[tokio::test]
async fn end_to_end_smtp_auth_spool_retry_and_forward() {
    let (upstream_url, captured, counter) =
        start_mock_upstream(1, "200 OK", r#"{"code":0,"msg":"ok"}"#).await;

    let spool_dir = tempdir().unwrap();
    let smtp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let smtp_addr = smtp_listener.local_addr().unwrap();
    let health_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let health_addr = health_listener.local_addr().unwrap();

    let mut headers = BTreeMap::new();
    headers.insert("x-auth-token".into(), "test-secret-token".into());

    let cfg = Arc::new(Config {
        node: "test-node".into(),
        smtp: SmtpConfig {
            listen_addr: smtp_addr.to_string(),
            hostname: "relay.test".into(),
            auth_required: true,
            max_message_bytes: 1024 * 1024,
            max_recipients: 10,
            max_connections: 16,
            io_timeout_secs: 10,
        },
        spool: SpoolConfig {
            dir: spool_dir.path().to_path_buf(),
            scan_interval_secs: 1,
            max_attempts: 4,
            initial_backoff_secs: 1,
            max_backoff_secs: 2,
            workers: 1,
        },
        upstream: UpstreamConfig {
            url: upstream_url,
            timeout_secs: 5,
            headers,
            success_json_field: Some("code".into()),
            success_json_equals: Some(serde_json::json!(0)),
        },
        health: Some(HealthConfig {
            listen_addr: health_addr.to_string(),
        }),
        accounts: vec![AccountConfig {
            username: "svc-user".into(),
            password: "svc-password".into(),
            route: Some("blog-mail".into()),
            upstream_url: None,
            upstream_headers: None,
        }],
    });
    cfg.validate().unwrap();

    let sp = spool::Spool::init(spool_dir.path()).await.unwrap();
    let wake = Arc::new(Notify::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let smtp_task = tokio::spawn(smtp::serve(
        smtp_listener,
        cfg.clone(),
        sp.clone(),
        wake.clone(),
        shutdown_rx.clone(),
    ));
    let worker_task = tokio::spawn(forwarder::run_workers(
        cfg.clone(),
        sp.clone(),
        wake.clone(),
        shutdown_rx.clone(),
    ));
    let health_task = tokio::spawn(health::serve(
        health_listener,
        cfg.clone(),
        sp.clone(),
        shutdown_rx.clone(),
    ));

    // 通过原生 TCP 发送一封完整 ESMTP 邮件（含 AUTH PLAIN 与 dot-stuffing）。
    let stream = TcpStream::connect(smtp_addr).await.unwrap();
    let (rh, mut wh) = stream.into_split();
    let mut reader = BufReader::new(rh);

    let greeting = read_smtp_reply(&mut reader).await;
    assert!(greeting.starts_with("220 "));

    let ehlo = send_cmd(&mut wh, &mut reader, "EHLO client.test").await;
    assert!(ehlo.contains("AUTH PLAIN LOGIN"));

    // 未认证时应拒绝 MAIL FROM。
    let unauth = send_cmd(&mut wh, &mut reader, "MAIL FROM:<a@example.com>").await;
    assert!(unauth.starts_with("530 "));

    // 使用 AUTH PLAIN 认证。
    let plain = BASE64.encode(b"\0svc-user\0svc-password");
    let auth_resp = send_cmd(&mut wh, &mut reader, &format!("AUTH PLAIN {plain}")).await;
    assert!(auth_resp.starts_with("235 "));

    assert!(send_cmd(
        &mut wh,
        &mut reader,
        "MAIL FROM:<sender@example.com> SIZE=64"
    )
    .await
    .starts_with("250 "));
    assert!(send_cmd(&mut wh, &mut reader, "RCPT TO:<rcpt@example.com>")
        .await
        .starts_with("250 "));
    assert!(send_cmd(&mut wh, &mut reader, "DATA")
        .await
        .starts_with("354 "));

    wh.write_all(
        b"From: sender@example.com\r\nTo: rcpt@example.com\r\nSubject: Hello\r\n\r\n..leading dot line\r\n.\r\n",
    )
    .await
    .unwrap();
    wh.flush().await.unwrap();
    let queued = read_smtp_reply(&mut reader).await;
    assert!(queued.starts_with("250 2.0.0 Ok: queued as "));

    let quit = send_cmd(&mut wh, &mut reader, "QUIT").await;
    assert!(quit.starts_with("221 "));

    // 等待首次 503 后的自动退避重试成功（最多 6 秒）。
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        if counter.load(Ordering::SeqCst) >= 2 && sp.stats().await.unwrap().pending == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for retry delivery"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let items = captured.lock().await;
    assert_eq!(items.len(), 2);
    let (hdrs, payload) = &items[1];
    assert!(hdrs
        .to_ascii_lowercase()
        .contains("x-auth-token: test-secret-token"));
    assert!(hdrs.to_ascii_lowercase().contains("x-relay-message-id:"));
    assert_eq!(payload["node"], "test-node");
    assert_eq!(payload["route"], "blog-mail");
    assert_eq!(payload["auth_user"], "svc-user");
    assert_eq!(payload["mail_from"], "sender@example.com");
    assert_eq!(payload["rcpt_to"], serde_json::json!(["rcpt@example.com"]));
    assert_eq!(payload["attempt"], 2);
    // 重试必须携带同一个幂等 message_id。
    assert_eq!(items[0].1["message_id"], items[1].1["message_id"]);

    let raw_bytes = BASE64
        .decode(payload["raw_base64"].as_str().unwrap())
        .unwrap();
    let raw_text = String::from_utf8(raw_bytes).unwrap();
    assert!(raw_text.contains("\r\n.leading dot line\r\n"));

    // 校验 /healthz 接口。
    let health_resp = reqwest::get(format!("http://{health_addr}/healthz"))
        .await
        .unwrap()
        .json::<serde_json::Value>()
        .await
        .unwrap();
    assert_eq!(health_resp["status"], "ok");
    assert_eq!(health_resp["spool"]["pending"], 0);
    assert_eq!(health_resp["spool"]["dead"], 0);

    let _ = shutdown_tx.send(true);
    wake.notify_waiters();
    let _ = smtp_task.await;
    let _ = worker_task.await;
    let _ = health_task.await;
}

#[tokio::test]
async fn permanent_4xx_moves_message_to_dead_without_retry() {
    let (upstream_url, _captured, counter) =
        start_mock_upstream(0, "403 Forbidden", r#"{"code":403,"msg":"denied"}"#).await;

    let spool_dir = tempdir().unwrap();
    let cfg = Arc::new(Config {
        node: "test-node".into(),
        smtp: SmtpConfig {
            auth_required: false,
            ..SmtpConfig::default()
        },
        spool: SpoolConfig {
            dir: spool_dir.path().to_path_buf(),
            scan_interval_secs: 1,
            max_attempts: 5,
            initial_backoff_secs: 1,
            max_backoff_secs: 2,
            workers: 1,
        },
        upstream: UpstreamConfig {
            url: upstream_url,
            timeout_secs: 5,
            headers: BTreeMap::new(),
            success_json_field: None,
            success_json_equals: None,
        },
        health: None,
        accounts: Vec::new(),
    });

    let sp = spool::Spool::init(spool_dir.path()).await.unwrap();
    sp.enqueue(
        "test-node".into(),
        None,
        None,
        "sender@example.com".into(),
        vec!["rcpt@example.com".into()],
        b"Subject: fail\r\n\r\nbody",
    )
    .await
    .unwrap();

    let wake = Arc::new(Notify::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(forwarder::run_workers(
        cfg,
        sp.clone(),
        wake.clone(),
        shutdown_rx,
    ));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        if sp.stats().await.unwrap().dead == 1 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert_eq!(counter.load(Ordering::SeqCst), 1);
    let _ = shutdown_tx.send(true);
    wake.notify_waiters();
    let _ = worker_task.await;
}

#[tokio::test]
async fn network_error_strips_upstream_url_query_credentials() {
    // 绑定临时端口后立即释放，确保连接被确定性拒绝并携带带密钥的 Query 参数。
    let temp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = temp.local_addr().unwrap().port();
    drop(temp);

    let spool_dir = tempdir().unwrap();
    let cfg = Arc::new(Config {
        node: "test-node".into(),
        smtp: SmtpConfig {
            auth_required: false,
            ..SmtpConfig::default()
        },
        spool: SpoolConfig {
            dir: spool_dir.path().to_path_buf(),
            scan_interval_secs: 1,
            max_attempts: 1,
            initial_backoff_secs: 1,
            max_backoff_secs: 1,
            workers: 1,
        },
        upstream: UpstreamConfig {
            url: format!("http://127.0.0.1:{dead_port}/relay?token=super-secret-query-token"),
            timeout_secs: 2,
            headers: BTreeMap::new(),
            success_json_field: None,
            success_json_equals: None,
        },
        health: None,
        accounts: Vec::new(),
    });

    let sp = spool::Spool::init(spool_dir.path()).await.unwrap();
    sp.enqueue(
        "test-node".into(),
        None,
        None,
        "sender@example.com".into(),
        vec!["rcpt@example.com".into()],
        b"Subject: secret-check\r\n\r\nbody",
    )
    .await
    .unwrap();

    let wake = Arc::new(Notify::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(forwarder::run_workers(
        cfg,
        sp.clone(),
        wake.clone(),
        shutdown_rx,
    ));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        if sp.stats().await.unwrap().dead == 1 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let mut entries = tokio::fs::read_dir(spool_dir.path().join("dead"))
        .await
        .unwrap();
    let mut checked = false;
    while let Some(entry) = entries.next_entry().await.unwrap() {
        let p = entry.path();
        if p.file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|n| n.ends_with(".meta.json"))
        {
            let content = tokio::fs::read_to_string(&p).await.unwrap();
            assert!(!content.contains("super-secret-query-token"));
            assert!(content.contains("request failed:"));
            checked = true;
        }
    }
    assert!(checked);

    let _ = shutdown_tx.send(true);
    wake.notify_waiters();
    let _ = worker_task.await;
}
