use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::timeout;

use crate::config::Config;
use crate::spool::{Spool, SpoolStats};

#[derive(Serialize)]
struct HealthResponse<'a> {
    status: &'a str,
    node: &'a str,
    version: &'a str,
    spool: SpoolStats,
}

/// 提供极简 HTTP/1.1 `/healthz` 接口（零额外 Web 框架依赖），仅返回节点与队列计数。
pub async fn serve(
    listener: TcpListener,
    cfg: Arc<Config>,
    spool: Spool,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    continue;
                };
                let cfg = cfg.clone();
                let spool = spool.clone();
                tokio::spawn(async move {
                    let _ = handle_health_conn(stream, cfg, spool).await;
                });
            }
        }
    }
    Ok(())
}

async fn handle_health_conn(mut stream: TcpStream, cfg: Arc<Config>, spool: Spool) -> Result<()> {
    let mut buf = [0u8; 1024];
    let n = timeout(Duration::from_secs(5), stream.read(&mut buf)).await??;
    let req = String::from_utf8_lossy(&buf[..n]);
    let first_line = req.lines().next().unwrap_or_default();

    let (status_line, body) = if first_line.starts_with("GET /healthz ")
        || first_line.starts_with("GET /health ")
        || first_line.starts_with("GET / ")
    {
        match spool.stats().await {
            Ok(stats) => {
                let payload = HealthResponse {
                    status: "ok",
                    node: &cfg.node,
                    version: env!("CARGO_PKG_VERSION"),
                    spool: stats,
                };
                ("200 OK", serde_json::to_string(&payload)?)
            }
            Err(err) => (
                "500 Internal Server Error",
                serde_json::json!({ "status": "error", "error": err.to_string() }).to_string(),
            ),
        }
    } else {
        (
            "404 Not Found",
            serde_json::json!({ "status": "not_found" }).to_string(),
        )
    };

    let response = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    timeout(
        Duration::from_secs(5),
        stream.write_all(response.as_bytes()),
    )
    .await??;
    Ok(())
}
