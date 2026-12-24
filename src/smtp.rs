use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Notify, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::config::{AuthenticatedRoute, Config};
use crate::spool::Spool;

/// 单条 SMTP 命令行的最大字节数（防止恶意超长行消耗内存）。
const MAX_COMMAND_LINE_BYTES: usize = 8192;
/// DATA 阶段单行最大字节数（宽松兼容非标准客户端生成的大行）。
const MAX_DATA_LINE_BYTES: usize = 1024 * 1024;

#[derive(Default)]
struct SessionState {
    helo_seen: bool,
    auth: Option<AuthenticatedRoute>,
    mail_from: Option<String>,
    rcpt_to: Vec<String>,
}

impl SessionState {
    fn reset_transaction(&mut self) {
        self.mail_from = None;
        self.rcpt_to.clear();
    }
}

/// 启动 ESMTP 服务端监听；收到 shutdown 后停止接收并等待在途连接完成落盘（最多 10 秒）。
pub async fn serve(
    listener: TcpListener,
    cfg: Arc<Config>,
    spool: Spool,
    wake_workers: Arc<Notify>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let conn_limit = Arc::new(Semaphore::new(cfg.smtp.max_connections));
    let mut active_conns: JoinSet<()> = JoinSet::new();

    loop {
        while active_conns.try_join_next().is_some() {}

        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    tracing::info!(active = active_conns.len(), "SMTP server stopping accept loop");
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::error!(error = %err, "failed to accept SMTP connection");
                        continue;
                    }
                };

                let Ok(permit) = conn_limit.clone().try_acquire_owned() else {
                    tracing::warn!(peer = %peer, "rejecting SMTP connection: max_connections reached");
                    let mut stream = stream;
                    let _ = stream.write_all(b"421 4.7.0 Too many connections\r\n").await;
                    continue;
                };

                let cfg = cfg.clone();
                let spool = spool.clone();
                let wake = wake_workers.clone();
                active_conns.spawn(async move {
                    let _permit = permit;
                    if let Err(err) = handle_connection(stream, peer, cfg, spool, wake).await {
                        tracing::debug!(peer = %peer, error = %err, "SMTP session ended with error");
                    }
                });
            }
        }
    }

    if !active_conns.is_empty() {
        let drain_result = timeout(Duration::from_secs(10), async {
            while active_conns.join_next().await.is_some() {}
        })
        .await;
        if drain_result.is_err() {
            tracing::warn!(
                remaining = active_conns.len(),
                "timed out draining active SMTP connections, aborting remaining"
            );
            active_conns.abort_all();
        }
    }

    Ok(())
}

async fn handle_connection(
    stream: TcpStream,
    peer: SocketAddr,
    cfg: Arc<Config>,
    spool: Spool,
    wake_workers: Arc<Notify>,
) -> Result<()> {
    let io_timeout = Duration::from_secs(cfg.smtp.io_timeout_secs);
    let (read_half, mut writer) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut state = SessionState::default();

    write_line(
        &mut writer,
        io_timeout,
        &format!("220 {} ESMTP smtp-relay ready", cfg.smtp.hostname),
    )
    .await?;

    loop {
        let Some(raw_line) =
            read_limited_line(&mut reader, io_timeout, MAX_COMMAND_LINE_BYTES).await?
        else {
            break;
        };

        let line = trim_crlf(&raw_line);
        if line.is_empty() {
            write_line(&mut writer, io_timeout, "500 5.5.2 Empty command").await?;
            continue;
        }

        let (cmd_raw, arg) = split_command(line);
        let cmd = cmd_raw.to_ascii_uppercase();

        match cmd.as_str() {
            "EHLO" => {
                if arg.is_empty() {
                    write_line(&mut writer, io_timeout, "501 5.5.4 Syntax: EHLO hostname").await?;
                    continue;
                }
                state.helo_seen = true;
                state.reset_transaction();
                let mut lines = vec![
                    format!("250-{}", cfg.smtp.hostname),
                    format!("250-SIZE {}", cfg.smtp.max_message_bytes),
                    "250-8BITMIME".to_string(),
                ];
                if !cfg.accounts.is_empty() {
                    lines.push("250-AUTH PLAIN LOGIN".to_string());
                }
                lines.push("250 OK".to_string());
                for resp in lines {
                    write_line(&mut writer, io_timeout, &resp).await?;
                }
            }
            "HELO" => {
                if arg.is_empty() {
                    write_line(&mut writer, io_timeout, "501 5.5.4 Syntax: HELO hostname").await?;
                    continue;
                }
                state.helo_seen = true;
                state.reset_transaction();
                write_line(
                    &mut writer,
                    io_timeout,
                    &format!("250 {}", cfg.smtp.hostname),
                )
                .await?;
            }
            "AUTH" => {
                if state.auth.is_some() {
                    write_line(&mut writer, io_timeout, "503 5.5.1 Already authenticated").await?;
                    continue;
                }
                handle_auth(&mut reader, &mut writer, io_timeout, arg, &cfg, &mut state).await?;
            }
            "MAIL" => {
                if cfg.smtp.auth_required && state.auth.is_none() {
                    write_line(&mut writer, io_timeout, "530 5.7.0 Authentication required")
                        .await?;
                    continue;
                }
                let Some((addr, size_param)) = parse_mail_from(arg) else {
                    write_line(
                        &mut writer,
                        io_timeout,
                        "501 5.5.4 Syntax: MAIL FROM:<address>",
                    )
                    .await?;
                    continue;
                };
                if let Some(declared_size) = size_param {
                    if declared_size > cfg.smtp.max_message_bytes {
                        write_line(
                            &mut writer,
                            io_timeout,
                            "552 5.3.4 Message size exceeds fixed maximum message size",
                        )
                        .await?;
                        continue;
                    }
                }
                state.reset_transaction();
                state.mail_from = Some(addr);
                write_line(&mut writer, io_timeout, "250 2.1.0 Ok").await?;
            }
            "RCPT" => {
                if state.mail_from.is_none() {
                    write_line(&mut writer, io_timeout, "503 5.5.1 Need MAIL command").await?;
                    continue;
                }
                let Some(addr) = parse_rcpt_to(arg) else {
                    write_line(
                        &mut writer,
                        io_timeout,
                        "501 5.5.4 Syntax: RCPT TO:<address>",
                    )
                    .await?;
                    continue;
                };
                if state.rcpt_to.len() >= cfg.smtp.max_recipients {
                    write_line(&mut writer, io_timeout, "452 4.5.3 Too many recipients").await?;
                    continue;
                }
                state.rcpt_to.push(addr);
                write_line(&mut writer, io_timeout, "250 2.1.5 Ok").await?;
            }
            "DATA" => {
                if state.mail_from.is_none() || state.rcpt_to.is_empty() {
                    write_line(
                        &mut writer,
                        io_timeout,
                        "503 5.5.1 Need MAIL and RCPT commands",
                    )
                    .await?;
                    continue;
                }
                write_line(
                    &mut writer,
                    io_timeout,
                    "354 End data with <CR><LF>.<CR><LF>",
                )
                .await?;

                match read_data_block(&mut reader, io_timeout, cfg.smtp.max_message_bytes).await? {
                    DataReadResult::Message(raw) => {
                        let mail_from = state.mail_from.clone().unwrap_or_default();
                        let rcpt_to = state.rcpt_to.clone();
                        let route = state.auth.as_ref().map(|a| a.route.clone());
                        let auth_user = state.auth.as_ref().map(|a| a.username.clone());

                        match spool
                            .enqueue(
                                cfg.node.clone(),
                                route.clone(),
                                auth_user.clone(),
                                mail_from,
                                rcpt_to.clone(),
                                &raw,
                            )
                            .await
                        {
                            Ok(message_id) => {
                                tracing::info!(
                                    peer = %peer,
                                    message_id = %message_id,
                                    route = ?route,
                                    rcpt_count = rcpt_to.len(),
                                    size_bytes = raw.len(),
                                    "queued SMTP message"
                                );
                                state.reset_transaction();
                                // 立即唤醒后台转发 worker，避免等待轮询周期。
                                wake_workers.notify_one();
                                write_line(
                                    &mut writer,
                                    io_timeout,
                                    &format!("250 2.0.0 Ok: queued as {message_id}"),
                                )
                                .await?;
                            }
                            Err(err) => {
                                tracing::error!(peer = %peer, error = %err, "failed to enqueue message to spool");
                                state.reset_transaction();
                                write_line(
                                    &mut writer,
                                    io_timeout,
                                    "451 4.3.0 Temporary spool error",
                                )
                                .await?;
                            }
                        }
                    }
                    DataReadResult::TooLarge => {
                        state.reset_transaction();
                        write_line(
                            &mut writer,
                            io_timeout,
                            "552 5.3.4 Message size exceeds fixed maximum message size",
                        )
                        .await?;
                    }
                    DataReadResult::Eof => {
                        break;
                    }
                }
            }
            "RSET" => {
                state.reset_transaction();
                write_line(&mut writer, io_timeout, "250 2.0.0 Ok").await?;
            }
            "NOOP" => {
                write_line(&mut writer, io_timeout, "250 2.0.0 Ok").await?;
            }
            "QUIT" => {
                write_line(&mut writer, io_timeout, "221 2.0.0 Bye").await?;
                break;
            }
            _ => {
                write_line(&mut writer, io_timeout, "502 5.5.1 Command not implemented").await?;
            }
        }
    }

    Ok(())
}

async fn handle_auth<R, W>(
    reader: &mut BufReader<R>,
    writer: &mut W,
    io_timeout: Duration,
    arg: &str,
    cfg: &Config,
    state: &mut SessionState,
) -> Result<()>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let (mech_raw, initial) = split_command(arg);
    let mech = mech_raw.to_ascii_uppercase();

    match mech.as_str() {
        "PLAIN" => {
            let b64 = if initial.is_empty() {
                write_line(writer, io_timeout, "334 ").await?;
                let Some(resp) =
                    read_limited_line(reader, io_timeout, MAX_COMMAND_LINE_BYTES).await?
                else {
                    return Ok(());
                };
                trim_crlf(&resp).to_string()
            } else {
                initial.to_string()
            };

            if b64 == "*" {
                write_line(writer, io_timeout, "501 5.7.0 Authentication cancelled").await?;
                return Ok(());
            }

            let Ok(decoded) = BASE64.decode(b64.as_bytes()) else {
                write_line(writer, io_timeout, "501 5.5.2 Invalid base64").await?;
                return Ok(());
            };
            // RFC 4616 PLAIN 格式：[authzid] \0 authcid \0 passwd
            let parts: Vec<&[u8]> = decoded.split(|b| *b == 0).collect();
            if parts.len() != 3 {
                write_line(writer, io_timeout, "501 5.5.2 Invalid AUTH PLAIN payload").await?;
                return Ok(());
            }
            let (Ok(user), Ok(pass)) =
                (std::str::from_utf8(parts[1]), std::str::from_utf8(parts[2]))
            else {
                write_line(writer, io_timeout, "501 5.5.2 Invalid UTF-8 credentials").await?;
                return Ok(());
            };

            if let Some(authed) = cfg.authenticate(user, pass) {
                state.auth = Some(authed);
                write_line(writer, io_timeout, "235 2.7.0 Authentication successful").await?;
            } else {
                write_line(
                    writer,
                    io_timeout,
                    "535 5.7.8 Authentication credentials invalid",
                )
                .await?;
            }
        }
        "LOGIN" => {
            let user_b64 = if initial.is_empty() {
                // "VXNlcm5hbWU6" = base64("Username:")
                write_line(writer, io_timeout, "334 VXNlcm5hbWU6").await?;
                let Some(resp) =
                    read_limited_line(reader, io_timeout, MAX_COMMAND_LINE_BYTES).await?
                else {
                    return Ok(());
                };
                trim_crlf(&resp).to_string()
            } else {
                initial.to_string()
            };
            if user_b64 == "*" {
                write_line(writer, io_timeout, "501 5.7.0 Authentication cancelled").await?;
                return Ok(());
            }
            let Ok(user_bytes) = BASE64.decode(user_b64.as_bytes()) else {
                write_line(writer, io_timeout, "501 5.5.2 Invalid base64").await?;
                return Ok(());
            };
            let Ok(user) = String::from_utf8(user_bytes) else {
                write_line(writer, io_timeout, "501 5.5.2 Invalid UTF-8 username").await?;
                return Ok(());
            };

            // "UGFzc3dvcmQ6" = base64("Password:")
            write_line(writer, io_timeout, "334 UGFzc3dvcmQ6").await?;
            let Some(pass_line) =
                read_limited_line(reader, io_timeout, MAX_COMMAND_LINE_BYTES).await?
            else {
                return Ok(());
            };
            let pass_b64 = trim_crlf(&pass_line);
            if pass_b64 == "*" {
                write_line(writer, io_timeout, "501 5.7.0 Authentication cancelled").await?;
                return Ok(());
            }
            let Ok(pass_bytes) = BASE64.decode(pass_b64.as_bytes()) else {
                write_line(writer, io_timeout, "501 5.5.2 Invalid base64").await?;
                return Ok(());
            };
            let Ok(pass) = String::from_utf8(pass_bytes) else {
                write_line(writer, io_timeout, "501 5.5.2 Invalid UTF-8 password").await?;
                return Ok(());
            };

            if let Some(authed) = cfg.authenticate(&user, &pass) {
                state.auth = Some(authed);
                write_line(writer, io_timeout, "235 2.7.0 Authentication successful").await?;
            } else {
                write_line(
                    writer,
                    io_timeout,
                    "535 5.7.8 Authentication credentials invalid",
                )
                .await?;
            }
        }
        _ => {
            write_line(
                writer,
                io_timeout,
                "504 5.5.4 Unrecognized authentication type",
            )
            .await?;
        }
    }

    Ok(())
}

enum DataReadResult {
    Message(Vec<u8>),
    TooLarge,
    Eof,
}

/// 流式读取 DATA 区块并执行 RFC 5321 dot-unstuffing；超出体积上限时仍排空至结束行以便复用连接。
async fn read_data_block<R>(
    reader: &mut BufReader<R>,
    io_timeout: Duration,
    max_bytes: usize,
) -> Result<DataReadResult>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut out = Vec::new();
    let mut exceeded = false;

    loop {
        let Some(raw) = read_limited_bytes(reader, io_timeout, MAX_DATA_LINE_BYTES).await? else {
            return Ok(DataReadResult::Eof);
        };

        if raw == b".\r\n" || raw == b".\n" {
            break;
        }

        if !exceeded {
            // RFC 5321 §4.5.2: 以双点开头的行去掉首字符 '.'。
            let slice = if raw.starts_with(b"..") {
                &raw[1..]
            } else {
                &raw[..]
            };
            if out.len() + slice.len() > max_bytes {
                exceeded = true;
                out.clear();
            } else {
                out.extend_from_slice(slice);
            }
        }
    }

    if exceeded {
        Ok(DataReadResult::TooLarge)
    } else {
        Ok(DataReadResult::Message(out))
    }
}

async fn write_line<W>(writer: &mut W, io_timeout: Duration, line: &str) -> Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    timeout(io_timeout, async {
        writer.write_all(line.as_bytes()).await?;
        writer.write_all(b"\r\n").await?;
        writer.flush().await?;
        Ok::<(), std::io::Error>(())
    })
    .await
    .map_err(|_| anyhow::anyhow!("SMTP write timeout"))??;
    Ok(())
}

async fn read_limited_line<R>(
    reader: &mut BufReader<R>,
    io_timeout: Duration,
    max_bytes: usize,
) -> Result<Option<String>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let Some(bytes) = read_limited_bytes(reader, io_timeout, max_bytes).await? else {
        return Ok(None);
    };
    Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
}

/// 按行读取字节，遇到 `\n` 停止，超过 `max_bytes` 直接报错断开，避免内存耗尽。
async fn read_limited_bytes<R>(
    reader: &mut BufReader<R>,
    io_timeout: Duration,
    max_bytes: usize,
) -> Result<Option<Vec<u8>>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    timeout(io_timeout, async {
        let mut buf = Vec::new();
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                if buf.is_empty() {
                    return Ok(None);
                }
                return Ok(Some(buf));
            }
            if let Some(pos) = available.iter().position(|b| *b == b'\n') {
                let take = pos + 1;
                if buf.len() + take > max_bytes {
                    return Err(anyhow::anyhow!("SMTP line exceeds maximum length"));
                }
                buf.extend_from_slice(&available[..take]);
                reader.consume(take);
                return Ok(Some(buf));
            }
            let len = available.len();
            if buf.len() + len > max_bytes {
                return Err(anyhow::anyhow!("SMTP line exceeds maximum length"));
            }
            buf.extend_from_slice(available);
            reader.consume(len);
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("SMTP read timeout"))?
}

fn trim_crlf(s: &str) -> &str {
    s.trim_end_matches(&['\r', '\n'][..])
}

fn split_command(line: &str) -> (&str, &str) {
    match line.find(|c: char| c.is_ascii_whitespace()) {
        Some(idx) => (&line[..idx], line[idx..].trim()),
        None => (line, ""),
    }
}

fn parse_mail_from(arg: &str) -> Option<(String, Option<usize>)> {
    let rest = strip_ascii_prefix(arg, "FROM:")?.trim();
    let (addr, params) = extract_address_and_params(rest, true)?;
    let mut size_param = None;
    for token in params.split_ascii_whitespace() {
        if let Some(val) = strip_ascii_prefix(token, "SIZE=") {
            size_param = val.parse::<usize>().ok();
        }
    }
    Some((addr, size_param))
}

fn parse_rcpt_to(arg: &str) -> Option<String> {
    let rest = strip_ascii_prefix(arg, "TO:")?.trim();
    let (addr, _) = extract_address_and_params(rest, false)?;
    Some(addr)
}

fn strip_ascii_prefix<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() < prefix.len() {
        return None;
    }
    if s[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

/// 解析 `<addr>` 或裸地址 `addr` 及其后的 ESMTP 扩展参数；MAIL FROM 允许空退信地址 `<>`。
fn extract_address_and_params(input: &str, allow_empty: bool) -> Option<(String, &str)> {
    if let Some(rest) = input.strip_prefix('<') {
        let end = rest.find('>')?;
        let addr = rest[..end].trim();
        if addr.is_empty() && !allow_empty {
            return None;
        }
        let params = rest[end + 1..].trim();
        Some((addr.to_string(), params))
    } else {
        let (addr, params) = split_command(input);
        if addr.is_empty() {
            return None;
        }
        Some((addr.to_string(), params))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_mail_from_and_rcpt_to_variants() {
        assert_eq!(
            parse_mail_from("FROM:<user@example.com> SIZE=1234 BODY=8BITMIME"),
            Some(("user@example.com".to_string(), Some(1234)))
        );
        assert_eq!(parse_mail_from("from:<>"), Some((String::new(), None)));
        assert_eq!(
            parse_rcpt_to("TO:<dest@example.com> NOTIFY=NEVER"),
            Some("dest@example.com".to_string())
        );
        assert_eq!(parse_rcpt_to("TO:<>"), None);
    }
}
