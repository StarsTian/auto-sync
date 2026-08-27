// 同步数据库：记录已同步文件的 size/mtime/hash，用于检测重命名以减少重传。
//
// 持久化为 JSON 文件，存放在 `target/.autosync/sync.db`。
// 仅在 `config.detect_renames` 启用时加载与更新，默认关闭。
//
// **重命名检测原理**：源文件 A 重命名为 B 后，should_copy(B) 返回 true（目标无 B）。
// 计算其 hash，在 db 中查找相同 (hash, size) 的旧记录（对应旧名 A）。若目标侧 A
// 仍存在，则直接 rename A→B（同设备秒级），跳过整文件复制。同步后更新 db。
//
// **内存安全**：
// - load 限制文件大小上限（MAX_DB_SIZE=100MB），防止恶意/损坏文件耗尽内存
// - records 数量上限（MAX_RECORDS=500000），超过则丢弃新记录并在日志中提示
// - save 使用临时文件+原子 rename，防止中途崩溃导致 JSON 半截损坏

use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

/// sync.db 文件最大字节数（100MB）。超过则视为损坏，返回空 db 避免 OOM。
const MAX_DB_SIZE: u64 = 100 * 1024 * 1024;

/// records 最大条目数。每个条目约 ~100 字节（路径+元数据），500k 条目约 50MB，可接受。
const MAX_RECORDS: usize = 500_000;

/// 单个文件的同步记录
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileRecord {
    /// 文件大小（字节）
    pub size: u64,
    /// 修改时间（Unix 秒）
    pub mtime: u64,
    /// xxh3 哈希
    pub hash: u64,
}

/// 同步数据库：rel_path → FileRecord
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SyncDb {
    /// 以相对路径（正斜杠分隔）为 key
    pub records: HashMap<String, FileRecord>,
    /// 因超过 MAX_RECORDS 而丢弃的记录数（用于诊断）
    #[serde(default)]
    pub truncated_records: u64,
}

impl SyncDb {
    /// 从文件加载；文件不存在、过大或解析失败时返回空 db（不报错，容错优先）
    pub fn load(path: &Path) -> Self {
        let meta = match fs::metadata(path) {
            Ok(m) => m,
            Err(_) => return Self::default(),
        };
        if meta.len() > MAX_DB_SIZE {
            tracing::warn!(
                "同步数据库文件过大 ({} bytes > {} bytes 上限)，忽略并重建",
                meta.len(),
                MAX_DB_SIZE
            );
            return Self::default();
        }
        match fs::read(path) {
            Ok(data) => {
                match serde_json::from_slice::<Self>(&data) {
                    Ok(db) => db,
                    Err(e) => {
                        // L10: 解析失败（文件损坏）不再静默丢弃，记录警告后重建空 db。
                        // 此前 unwrap_or_default 会无提示地丢失所有重命名检测历史。
                        tracing::warn!(
                            "同步数据库解析失败，已重建空数据库: {}（原文件可能因崩溃损坏）",
                            e
                        );
                        Self::default()
                    }
                }
            }
            Err(_) => Self::default(),
        }
    }

    /// 原子保存到文件：先写临时文件，再 rename 覆盖目标，防止中途崩溃损坏 db。
    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).ok();
        }
        let data = serde_json::to_vec(&self).context("序列化同步数据库失败")?;
        // 写临时文件（同目录，确保 rename 是原子操作）
        let tmp_path = path.with_extension("db.tmp");
        {
            let mut f = fs::File::create(&tmp_path).context("创建临时数据库文件失败")?;
            f.write_all(&data).context("写入临时数据库文件失败")?;
            f.sync_all().context("同步临时数据库文件失败")?;
        }
        // 原子 rename（同文件系统内为原子操作）
        fs::rename(&tmp_path, path).context("原子替换数据库文件失败")?;
        Ok(())
    }

    /// 返回 db 文件路径：`<target>/.autosync/sync.db`
    pub fn db_path(target: &Path) -> PathBuf {
        target.join(".autosync").join("sync.db")
    }

    /// 返回 db 所在元数据目录：`<target>/.autosync`（需在 delete_orphans 中保护）
    pub fn meta_dir(target: &Path) -> PathBuf {
        target.join(".autosync")
    }

    /// 插入一条记录，超过 MAX_RECORDS 时丢弃并累加 truncated_records。
    /// 返回是否插入成功。
    pub fn insert_record(&mut self, key: String, record: FileRecord) -> bool {
        if self.records.len() >= MAX_RECORDS && !self.records.contains_key(&key) {
            self.truncated_records += 1;
            return false;
        }
        self.records.insert(key, record);
        true
    }
}
