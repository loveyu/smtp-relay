use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde::{Deserialize, Serialize};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

/// 落盘在 spool 目录中的单封待转发邮件。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedMessage {
    pub message_id: String,
    pub node: String,
    pub route: Option<String>,
    pub auth_user: Option<String>,
    pub mail_from: String,
    pub rcpt_to: Vec<String>,
    pub raw_base64: String,
    pub size_bytes: usize,
    pub received_at: u64,
    pub attempts: u32,
    pub next_attempt_at: u64,
    pub last_error: Option<String>,
}

/// 队列各状态文件计数，用于健康检查与监控观测。
#[derive(Debug, Clone, Serialize)]
pub struct SpoolStats {
    pub pending: usize,
    pub sending: usize,
    pub dead: usize,
}

/// 基于本地目录与原子 rename 的持久化文件队列（pending / sending / dead）。
#[derive(Debug, Clone)]
pub struct Spool {
    pending_dir: PathBuf,
    sending_dir: PathBuf,
    dead_dir: PathBuf,
    tmp_dir: PathBuf,
}

impl Spool {
    /// 初始化 spool 子目录，并将上次异常退出残留在 sending/ 中的文件恢复回 pending/。
    pub async fn init(root: &Path) -> Result<Self> {
        let spool = Self {
            pending_dir: root.join("pending"),
            sending_dir: root.join("sending"),
            dead_dir: root.join("dead"),
            tmp_dir: root.join("tmp"),
        };

        for dir in [
            &spool.pending_dir,
            &spool.sending_dir,
            &spool.dead_dir,
            &spool.tmp_dir,
        ] {
            fs::create_dir_all(dir)
                .await
                .with_context(|| format!("failed to create spool dir: {}", dir.display()))?;
        }

        spool.recover_inflight().await?;
        Ok(spool)
    }

    /// 进程重启时把 sending/ 下未完成投递的邮件迁回 pending/，保证不丢信。
    async fn recover_inflight(&self) -> Result<()> {
        let mut entries = fs::read_dir(&self.sending_dir).await?;
        let mut recovered = 0usize;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) == Some("json") {
                if let Some(file_name) = path.file_name() {
                    let target = self.pending_dir.join(file_name);
                    fs::rename(&path, &target).await?;
                    recovered += 1;
                }
            }
        }
        if recovered > 0 {
            tracing::warn!(
                recovered,
                "recovered in-flight messages back to pending spool"
            );
        }
        Ok(())
    }

    /// 将新收到的邮件原子写入 pending/，返回生成的唯一 message_id。
    pub async fn enqueue(
        &self,
        node: String,
        route: Option<String>,
        auth_user: Option<String>,
        mail_from: String,
        rcpt_to: Vec<String>,
        raw_bytes: &[u8],
    ) -> Result<String> {
        let now = now_unix_secs();
        let message_id = Uuid::new_v4().to_string();
        let msg = QueuedMessage {
            message_id: message_id.clone(),
            node,
            route,
            auth_user,
            mail_from,
            rcpt_to,
            raw_base64: BASE64.encode(raw_bytes),
            size_bytes: raw_bytes.len(),
            received_at: now,
            attempts: 0,
            next_attempt_at: now,
            last_error: None,
        };

        let file_name = format!("{now:012}-{message_id}.json");
        let target = self.pending_dir.join(file_name);
        self.write_atomic(&target, &msg).await?;
        Ok(message_id)
    }

    /// 从 pending/ 中认领一封到达重试时间的邮件并原子移入 sending/。
    pub async fn claim_next_due(&self) -> Result<Option<(PathBuf, QueuedMessage)>> {
        let now = now_unix_secs();
        let mut files = Vec::new();
        let mut entries = fs::read_dir(&self.pending_dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) == Some("json") {
                files.push(path);
            }
        }
        // 按文件名（时间戳前缀）排序，优先投递较早入队的邮件。
        files.sort();

        for pending_path in files {
            let content = match fs::read_to_string(&pending_path).await {
                Ok(c) => c,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            };

            let msg: QueuedMessage = match serde_json::from_str(&content) {
                Ok(m) => m,
                Err(err) => {
                    tracing::error!(path = %pending_path.display(), error = %err, "corrupted spool file, moving to dead");
                    if let Some(name) = pending_path.file_name() {
                        let _ = fs::rename(&pending_path, self.dead_dir.join(name)).await;
                    }
                    continue;
                }
            };

            if msg.next_attempt_at > now {
                continue;
            }

            let Some(file_name) = pending_path.file_name() else {
                continue;
            };
            let sending_path = self.sending_dir.join(file_name);
            // 利用文件系统 rename 原子性防止多 worker 重复认领同一文件。
            match fs::rename(&pending_path, &sending_path).await {
                Ok(()) => return Ok(Some((sending_path, msg))),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            }
        }

        Ok(None)
    }

    /// 投递成功，清理 sending/ 对应文件。
    pub async fn mark_done(&self, sending_path: &Path) -> Result<()> {
        match fs::remove_file(sending_path).await {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err.into()),
        }
    }

    /// 投递失败且仍可重试：更新退避时间并原子写回 pending/，再移除 sending/ 原文件。
    pub async fn requeue(&self, sending_path: &Path, msg: &QueuedMessage) -> Result<()> {
        let file_name = sending_path
            .file_name()
            .context("sending path missing file name")?;
        let target = self.pending_dir.join(file_name);
        self.write_atomic(&target, msg).await?;
        let _ = fs::remove_file(sending_path).await;
        Ok(())
    }

    /// 不可恢复失败或超过最大重试次数：携带错误原因归档到 dead/。
    pub async fn move_to_dead(&self, sending_path: &Path, msg: &QueuedMessage) -> Result<()> {
        let file_name = sending_path
            .file_name()
            .context("sending path missing file name")?;
        let target = self.dead_dir.join(file_name);
        self.write_atomic(&target, msg).await?;
        let _ = fs::remove_file(sending_path).await;
        Ok(())
    }

    /// 统计当前各目录文件数。
    pub async fn stats(&self) -> Result<SpoolStats> {
        Ok(SpoolStats {
            pending: count_json_files(&self.pending_dir).await?,
            sending: count_json_files(&self.sending_dir).await?,
            dead: count_json_files(&self.dead_dir).await?,
        })
    }

    async fn write_atomic(&self, target: &Path, msg: &QueuedMessage) -> Result<()> {
        let payload = serde_json::to_vec_pretty(msg)?;
        let tmp_name = format!(".{}.tmp", Uuid::new_v4());
        let tmp_path = self.tmp_dir.join(tmp_name);

        let mut file = fs::File::create(&tmp_path).await?;
        file.write_all(&payload).await?;
        file.sync_all().await?;
        drop(file);

        fs::rename(&tmp_path, target).await?;
        Ok(())
    }
}

async fn count_json_files(dir: &Path) -> Result<usize> {
    let mut count = 0usize;
    let mut entries = fs::read_dir(dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        if entry.path().extension().and_then(|s| s.to_str()) == Some("json") {
            count += 1;
        }
    }
    Ok(count)
}

pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn spool_enqueue_claim_recover_and_dead_lifecycle() {
        let dir = tempdir().unwrap();
        let spool = Spool::init(dir.path()).await.unwrap();

        let id = spool
            .enqueue(
                "edge-01".into(),
                Some("app".into()),
                Some("app".into()),
                "sender@example.com".into(),
                vec!["rcpt@example.com".into()],
                b"Subject: hi\r\n\r\nhello",
            )
            .await
            .unwrap();

        let (sending_path, mut msg) = spool.claim_next_due().await.unwrap().unwrap();
        assert_eq!(msg.message_id, id);
        assert_eq!(spool.stats().await.unwrap().sending, 1);

        // 模拟进程重启恢复：sending 中的文件应回到 pending。
        let recovered_spool = Spool::init(dir.path()).await.unwrap();
        let stats = recovered_spool.stats().await.unwrap();
        assert_eq!(stats.pending, 1);
        assert_eq!(stats.sending, 0);

        let (sending_path2, _) = recovered_spool.claim_next_due().await.unwrap().unwrap();
        assert_eq!(sending_path2.file_name(), sending_path.file_name());
        msg.last_error = Some("400 bad request".into());
        recovered_spool
            .move_to_dead(&sending_path2, &msg)
            .await
            .unwrap();

        let final_stats = recovered_spool.stats().await.unwrap();
        assert_eq!(final_stats.pending, 0);
        assert_eq!(final_stats.dead, 1);
    }
}
