use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

const META_SUFFIX: &str = ".meta.json";
const EML_SUFFIX: &str = ".eml";

/// 仅包含轻量调度元数据的持久化对象（不含邮件正文，避免轮询扫描读取大文件）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedMessageMeta {
    pub message_id: String,
    pub node: String,
    pub route: Option<String>,
    pub auth_user: Option<String>,
    pub mail_from: String,
    pub rcpt_to: Vec<String>,
    pub size_bytes: usize,
    pub received_at: u64,
    pub attempts: u32,
    pub next_attempt_at: u64,
    pub last_error: Option<String>,
}

/// 已被某个 worker 认领、处于 sending/ 中的完整邮件上下文。
#[derive(Debug, Clone)]
pub struct ClaimedMessage {
    pub stem: String,
    pub meta_path: PathBuf,
    pub eml_path: PathBuf,
    pub meta: QueuedMessageMeta,
    pub raw_bytes: Vec<u8>,
}

/// 队列各状态邮件计数，用于健康检查与监控观测。
#[derive(Debug, Clone, Serialize)]
pub struct SpoolStats {
    pub pending: usize,
    pub sending: usize,
    pub dead: usize,
}

/// 基于本地目录与原子 rename 的持久化文件队列（元数据 .meta.json 与原始字节 .eml 分离）。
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

    /// 进程重启时先恢复 .eml 再恢复 .meta.json，保证 worker 扫描到 .meta.json 时正文已就绪。
    async fn recover_inflight(&self) -> Result<()> {
        let mut eml_files = Vec::new();
        let mut meta_files = Vec::new();
        let mut entries = fs::read_dir(&self.sending_dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if let Some(name) = path
                .file_name()
                .and_then(|s| s.to_str())
                .map(str::to_string)
            {
                if name.ends_with(EML_SUFFIX) {
                    eml_files.push((path, name));
                } else if name.ends_with(META_SUFFIX) {
                    meta_files.push((path, name));
                }
            }
        }

        for (src, name) in eml_files {
            let _ = fs::rename(&src, self.pending_dir.join(name)).await;
        }

        let mut recovered = 0usize;
        for (src, name) in meta_files {
            fs::rename(&src, self.pending_dir.join(name)).await?;
            recovered += 1;
        }

        if recovered > 0 {
            sync_dir(&self.pending_dir).await;
            tracing::warn!(
                recovered,
                "recovered in-flight messages back to pending spool"
            );
        }
        Ok(())
    }

    /// 先原子写入原始 .eml，再原子写入轻量 .meta.json，返回生成的唯一 message_id。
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
        let stem = format!("{now:012}-{message_id}");

        let meta = QueuedMessageMeta {
            message_id: message_id.clone(),
            node,
            route,
            auth_user,
            mail_from,
            rcpt_to,
            size_bytes: raw_bytes.len(),
            received_at: now,
            attempts: 0,
            next_attempt_at: now,
            last_error: None,
        };

        let eml_target = self.pending_dir.join(format!("{stem}{EML_SUFFIX}"));
        let meta_target = self.pending_dir.join(format!("{stem}{META_SUFFIX}"));

        // 先写 .eml 再写 .meta.json：若写 .meta.json 失败则清理刚落盘的 .eml。
        self.write_atomic_bytes(&eml_target, raw_bytes).await?;
        let meta_bytes = serde_json::to_vec_pretty(&meta)?;
        if let Err(err) = self.write_atomic_bytes(&meta_target, &meta_bytes).await {
            let _ = fs::remove_file(&eml_target).await;
            return Err(err);
        }

        Ok(message_id)
    }

    /// 轮询阶段仅读取轻量 .meta.json 判断是否到期，认领成功后再加载对应的 .eml 正文。
    pub async fn claim_next_due(&self) -> Result<Option<ClaimedMessage>> {
        let now = now_unix_secs();
        let mut meta_files = Vec::new();
        let mut entries = fs::read_dir(&self.pending_dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if path
                .file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|n| n.ends_with(META_SUFFIX))
            {
                meta_files.push(path);
            }
        }
        meta_files.sort();

        for pending_meta in meta_files {
            let Some(file_name) = pending_meta.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let Some(stem) = file_name.strip_suffix(META_SUFFIX) else {
                continue;
            };

            let content = match fs::read_to_string(&pending_meta).await {
                Ok(c) => c,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            };

            let meta: QueuedMessageMeta = match serde_json::from_str(&content) {
                Ok(m) => m,
                Err(err) => {
                    tracing::error!(path = %pending_meta.display(), error = %err, "corrupted spool metadata, moving to dead");
                    let _ = fs::rename(&pending_meta, self.dead_dir.join(file_name)).await;
                    let pending_eml = self.pending_dir.join(format!("{stem}{EML_SUFFIX}"));
                    let _ = fs::rename(
                        &pending_eml,
                        self.dead_dir.join(format!("{stem}{EML_SUFFIX}")),
                    )
                    .await;
                    continue;
                }
            };

            if meta.next_attempt_at > now {
                continue;
            }

            let sending_meta = self.sending_dir.join(file_name);
            // 利用文件系统 rename 原子性防止多 worker 重复认领同一封邮件。
            match fs::rename(&pending_meta, &sending_meta).await {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            }

            let pending_eml = self.pending_dir.join(format!("{stem}{EML_SUFFIX}"));
            let sending_eml = self.sending_dir.join(format!("{stem}{EML_SUFFIX}"));
            if let Err(err) = fs::rename(&pending_eml, &sending_eml).await {
                tracing::error!(stem = %stem, error = %err, "missing or unreadable .eml payload for claimed metadata, moving to dead");
                let mut dead_meta = meta;
                dead_meta.last_error = Some(format!("missing eml payload: {err}"));
                let _ = self
                    .write_atomic_bytes(
                        &self.dead_dir.join(file_name),
                        &serde_json::to_vec_pretty(&dead_meta)?,
                    )
                    .await;
                let _ = fs::remove_file(&sending_meta).await;
                continue;
            }

            let raw_bytes = match fs::read(&sending_eml).await {
                Ok(bytes) => bytes,
                Err(err) => {
                    tracing::error!(stem = %stem, error = %err, "failed to read claimed .eml payload, moving to dead");
                    let mut dead_meta = meta;
                    dead_meta.last_error = Some(format!("failed to read eml payload: {err}"));
                    let _ = fs::rename(
                        &sending_eml,
                        self.dead_dir.join(format!("{stem}{EML_SUFFIX}")),
                    )
                    .await;
                    let _ = self
                        .write_atomic_bytes(
                            &self.dead_dir.join(file_name),
                            &serde_json::to_vec_pretty(&dead_meta)?,
                        )
                        .await;
                    let _ = fs::remove_file(&sending_meta).await;
                    continue;
                }
            };

            return Ok(Some(ClaimedMessage {
                stem: stem.to_string(),
                meta_path: sending_meta,
                eml_path: sending_eml,
                meta,
                raw_bytes,
            }));
        }

        Ok(None)
    }

    /// 投递成功，清理 sending/ 下的 .meta.json 与 .eml。
    pub async fn mark_done(&self, claimed: &ClaimedMessage) -> Result<()> {
        remove_if_exists(&claimed.meta_path).await?;
        remove_if_exists(&claimed.eml_path).await?;
        Ok(())
    }

    /// 投递失败且仍可重试：先将 .eml 移回 pending/，再原子写回更新后的 .meta.json 并移除 sending/ 旧元数据。
    pub async fn requeue(&self, claimed: &ClaimedMessage) -> Result<()> {
        let target_eml = self
            .pending_dir
            .join(format!("{}{EML_SUFFIX}", claimed.stem));
        let target_meta = self
            .pending_dir
            .join(format!("{}{META_SUFFIX}", claimed.stem));
        fs::rename(&claimed.eml_path, &target_eml).await?;
        let meta_bytes = serde_json::to_vec_pretty(&claimed.meta)?;
        self.write_atomic_bytes(&target_meta, &meta_bytes).await?;
        remove_if_exists(&claimed.meta_path).await?;
        Ok(())
    }

    /// 不可恢复失败或超过最大重试次数：归档 .eml 与携带错误原因的 .meta.json 到 dead/。
    pub async fn move_to_dead(&self, claimed: &ClaimedMessage) -> Result<()> {
        let target_eml = self.dead_dir.join(format!("{}{EML_SUFFIX}", claimed.stem));
        let target_meta = self.dead_dir.join(format!("{}{META_SUFFIX}", claimed.stem));
        let _ = fs::rename(&claimed.eml_path, &target_eml).await;
        let meta_bytes = serde_json::to_vec_pretty(&claimed.meta)?;
        self.write_atomic_bytes(&target_meta, &meta_bytes).await?;
        remove_if_exists(&claimed.meta_path).await?;
        Ok(())
    }

    /// 统计当前各目录中的邮件数（仅按 .meta.json 计数）。
    pub async fn stats(&self) -> Result<SpoolStats> {
        Ok(SpoolStats {
            pending: count_meta_files(&self.pending_dir).await?,
            sending: count_meta_files(&self.sending_dir).await?,
            dead: count_meta_files(&self.dead_dir).await?,
        })
    }

    /// 原子落盘：写临时文件 + sync_all + rename + sync 父目录，任意阶段失败自动清理临时文件。
    async fn write_atomic_bytes(&self, target: &Path, payload: &[u8]) -> Result<()> {
        let tmp_name = format!(".{}.tmp", Uuid::new_v4());
        let tmp_path = self.tmp_dir.join(tmp_name);

        let write_result = async {
            let mut file = fs::File::create(&tmp_path).await?;
            file.write_all(payload).await?;
            file.sync_all().await?;
            drop(file);
            fs::rename(&tmp_path, target).await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;

        if let Err(err) = write_result {
            let _ = fs::remove_file(&tmp_path).await;
            return Err(err);
        }

        if let Some(parent) = target.parent() {
            sync_dir(parent).await;
        }
        Ok(())
    }
}

async fn remove_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

async fn sync_dir(dir: &Path) {
    if let Ok(handle) = fs::File::open(dir).await {
        let _ = handle.sync_all().await;
    }
}

async fn count_meta_files(dir: &Path) -> Result<usize> {
    let mut count = 0usize;
    let mut entries = fs::read_dir(dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        if entry
            .path()
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|n| n.ends_with(META_SUFFIX))
        {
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

        let claimed = spool.claim_next_due().await.unwrap().unwrap();
        assert_eq!(claimed.meta.message_id, id);
        assert_eq!(claimed.raw_bytes, b"Subject: hi\r\n\r\nhello");
        assert_eq!(spool.stats().await.unwrap().sending, 1);

        // 模拟进程重启恢复：sending 中的 .meta.json 与 .eml 均应回到 pending。
        let recovered_spool = Spool::init(dir.path()).await.unwrap();
        let stats = recovered_spool.stats().await.unwrap();
        assert_eq!(stats.pending, 1);
        assert_eq!(stats.sending, 0);

        let mut claimed2 = recovered_spool.claim_next_due().await.unwrap().unwrap();
        assert_eq!(claimed2.stem, claimed.stem);
        assert_eq!(claimed2.raw_bytes, b"Subject: hi\r\n\r\nhello");
        claimed2.meta.last_error = Some("400 bad request".into());
        recovered_spool.move_to_dead(&claimed2).await.unwrap();

        let final_stats = recovered_spool.stats().await.unwrap();
        assert_eq!(final_stats.pending, 0);
        assert_eq!(final_stats.dead, 1);
    }
}
