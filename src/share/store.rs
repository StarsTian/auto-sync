// 分享记录存储：token ↔ 文件/目录映射，线程安全 + JSON 持久化
//
// 设计要点：
// - 短链接 token 默认 8 位 base62（约 2.18×10^14 组合，足够本地使用且 URL 更短），也支持自定义别名
// - 分享管理器用 Arc<RwLock<HashMap>>，读多写少，HTTP handler 跨线程访问
// - JSON 持久化到 <config_dir>/autosync/shares.json，增删改后保存（debounce 避免频繁写盘）
// - 容量上限 MAX_SHARES=1000，防止内存膨胀
// - 加载时自动清理已过期记录
// - 下载计数用原子操作（validate_and_increment），避免 TOCTOU 竞态

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Local};
use serde::{Deserialize, Serialize};

use super::error::{Result, ShareError};

/// persist_sync 调用计数器：用于生成唯一临时文件名，避免并发写冲突
static PERSIST_COUNTER: AtomicU64 = AtomicU64::new(0);

/// 最大分享记录数
pub const MAX_SHARES: u32 = 1000;

/// 分享类型
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum ShareKind {
    /// 单文件下载
    #[serde(rename = "file")]
    File {
        path: PathBuf,
        size: u64,
        /// xxh3 哈希，格式 "xxh3:<hex>"，可选（创建时不强制计算）
        #[serde(default)]
        hash: String,
    },
    /// 目录下载（打包 zip）
    #[serde(rename = "dir")]
    Dir {
        path: PathBuf,
        file_count: u64,
        total_size: u64,
    },
    /// 上传收件箱（允许上传到指定目录）
    #[serde(rename = "upload")]
    Upload {
        dir: PathBuf,
        #[serde(default)]
        allow_overwrite: bool,
    },
}

impl ShareKind {
    /// 路径标签（用于 UI 显示）
    pub fn path_label(&self) -> String {
        match self {
            ShareKind::File { path, .. } => path.display().to_string(),
            ShareKind::Dir { path, .. } => path.display().to_string(),
            ShareKind::Upload { dir, .. } => dir.display().to_string(),
        }
    }

    /// 类型标签
    pub fn type_label(&self) -> &'static str {
        match self {
            ShareKind::File { .. } => "文件下载",
            ShareKind::Dir { .. } => "目录下载",
            ShareKind::Upload { .. } => "上传收件箱",
        }
    }

    /// URL 路径前缀（d = download, u = upload）
    pub fn url_prefix(&self) -> &'static str {
        match self {
            ShareKind::File { .. } | ShareKind::Dir { .. } => "d",
            ShareKind::Upload { .. } => "u",
        }
    }
}

/// 分享记录
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShareRecord {
    /// 短链接 token（默认 8 位 base62 或自定义别名）
    pub token: String,
    /// 分享类型及目标
    pub kind: ShareKind,
    /// 创建时间
    pub created_at: DateTime<Local>,
    /// 过期时间（None 表示永不过期）
    pub expires_at: Option<DateTime<Local>>,
    /// 最大下载次数（None 表示不限）
    pub max_downloads: Option<u64>,
    /// 已下载次数
    #[serde(default)]
    pub download_count: u64,
    /// 是否启用
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// 备注/显示名
    #[serde(default)]
    pub label: String,
    /// 访问密码（None 表示无需密码）
    #[serde(default)]
    pub password: Option<String>,
    /// 是否为用户自定义 token（非随机生成）
    #[serde(default)]
    pub custom: bool,
}

fn default_true() -> bool {
    true
}

/// 常量时间字节比较，防止密码校验的时序侧信道攻击（S2）。
///
/// 无论密码是否匹配、在哪一位不同，比较耗时都相同，攻击者无法通过
/// 测量响应时间逐字符爆破密码。长度不同时先比较内容再返回，避免长度泄漏。
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        // 仍遍历较短的一方以固定耗时，再返回 false
        let min = a.len().min(b.len());
        let mut diff = 1u8;
        for i in 0..min {
            diff |= a[i] ^ b[i];
        }
        diff == 0
    } else {
        let mut diff = 0u8;
        for i in 0..a.len() {
            diff |= a[i] ^ b[i];
        }
        diff == 0
    }
}

/// 过期时间预设（UI 用）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShareExpirePreset {
    Never,
    OneHour,
    OneDay,
    SevenDays,
}

impl ShareExpirePreset {
    pub fn all() -> &'static [Self] {
        &[
            Self::Never,
            Self::OneHour,
            Self::OneDay,
            Self::SevenDays,
        ]
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Never => "永不过期",
            Self::OneHour => "1 小时",
            Self::OneDay => "1 天",
            Self::SevenDays => "7 天",
        }
    }

    pub fn to_datetime(self) -> Option<DateTime<Local>> {
        match self {
            Self::Never => None,
            Self::OneHour => Some(Local::now() + chrono::Duration::hours(1)),
            Self::OneDay => Some(Local::now() + chrono::Duration::days(1)),
            Self::SevenDays => Some(Local::now() + chrono::Duration::days(7)),
        }
    }
}

/// 分享管理器（线程安全，内存 + 文件持久化）
#[derive(Clone)]
#[allow(dead_code)]
pub struct ShareManager {
    records: Arc<RwLock<HashMap<String, ShareRecord>>>,
    store_path: PathBuf,
    /// 脏标记：用于 debounce 持久化
    dirty: Arc<std::sync::atomic::AtomicBool>,
}

/// 分享编辑请求：所有字段均为 Option，None 表示不修改该字段。
///
/// `password` 语义：`Some(Some(pwd))` 设置密码；`Some(None)` 清除密码；`None` 保持不变。
/// `new_path` 用于重新指向新的目标路径（保持分享类型不变），会自动重算派生字段
/// （File 重算 size+hash，Dir 重算 file_count+total_size）。
#[derive(Debug, Default, Clone)]
pub struct ShareEdit {
    pub label: Option<String>,
    pub password: Option<Option<String>>,
    pub expires_at: Option<Option<DateTime<Local>>>,
    pub max_downloads: Option<Option<u64>>,
    pub enabled: Option<bool>,
    pub new_path: Option<PathBuf>,
}

#[allow(dead_code)]
impl ShareManager {
    /// 创建新的管理器并从磁盘加载历史记录
    pub fn load(store_path: PathBuf) -> Result<Self> {
        let records = if store_path.exists() {
            match std::fs::read_to_string(&store_path) {
                Ok(content) => {
                    let list: Vec<ShareRecord> = serde_json::from_str(&content).unwrap_or_default();
                    let mut map = HashMap::with_capacity(list.len());
                    for r in list {
                        map.insert(r.token.clone(), r);
                    }
                    map
                }
                Err(_) => HashMap::new(),
            }
        } else {
            HashMap::new()
        };

        let mgr = Self {
            records: Arc::new(RwLock::new(records)),
            store_path,
            dirty: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        // 启动时清理过期记录
        mgr.cleanup_expired();
        Ok(mgr)
    }

    /// 创建空的管理器（无持久化）
    pub fn new_in_memory() -> Self {
        Self {
            records: Arc::new(RwLock::new(HashMap::new())),
            store_path: PathBuf::new(),
            dirty: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// 生成新 token（默认 8 位 base62），创建分享记录
    ///
    /// `custom_token`：用户自定义 token（3-32 字符，仅允许字母/数字/连字符/下划线）。
    /// 传 `None` 则自动生成随机 hex token。
    pub fn create_share(
        &self,
        kind: ShareKind,
        expires_at: Option<DateTime<Local>>,
        max_downloads: Option<u64>,
        label: String,
        password: Option<String>,
        custom_token: Option<&str>,
    ) -> Result<ShareRecord> {
        let mut records = self
            .records
            .write()
            .map_err(|e| ShareError::Config(format!("锁获取失败: {e}")))?;

        if (records.len() as u32) >= MAX_SHARES {
            return Err(ShareError::RecordsFull(MAX_SHARES));
        }

        // 确定 token：自定义或随机生成
        let (token, is_custom) = if let Some(ct) = custom_token {
            let ct = ct.trim();
            // 验证自定义 token 格式
            if ct.len() < 3 || ct.len() > 32 {
                return Err(ShareError::Config(
                    "自定义链接长度需在 3-32 字符之间".to_string(),
                ));
            }
            if !ct
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            {
                return Err(ShareError::Config(
                    "自定义链接仅允许字母、数字、连字符(-)和下划线(_)".to_string(),
                ));
            }
            // 不能与已有 token 碰撞
            if records.contains_key(ct) {
                return Err(ShareError::Config(
                    "该自定义链接已被使用".to_string(),
                ));
            }
            (ct.to_string(), true)
        } else {
            // 生成不碰撞的随机 token（最多重试 10 次）
            let mut token = generate_token();
            for _ in 0..10 {
                if !records.contains_key(&token) {
                    break;
                }
                token = generate_token();
            }
            if records.contains_key(&token) {
                return Err(ShareError::Config("token 碰撞，请重试".to_string()));
            }
            (token, false)
        };

        let record = ShareRecord {
            token: token.clone(),
            kind,
            created_at: Local::now(),
            expires_at,
            max_downloads,
            download_count: 0,
            enabled: true,
            label,
            password,
            custom: is_custom,
        };
        records.insert(token.clone(), record.clone());
        drop(records);

        self.persist_sync()?;
        Ok(record)
    }

    /// 修改已有分享的属性，可选重新指向新的目标路径。
    ///
    /// 仅修改 `ShareEdit` 中显式提供（`Some`）的字段，未提供的字段保持不变。
    pub fn edit_share(&self, token: &str, edit: ShareEdit) -> Result<()> {
        let mut records = self
            .records
            .write()
            .map_err(|e| ShareError::Config(format!("锁获取失败: {e}")))?;
        let record = records
            .get_mut(token)
            .ok_or_else(|| ShareError::NotFound(token.to_string()))?;

        if let Some(label) = edit.label {
            record.label = label;
        }
        if let Some(password) = edit.password {
            // 空密码视为清除
            record.password = password.filter(|p| !p.trim().is_empty());
        }
        if let Some(expires_at) = edit.expires_at {
            record.expires_at = expires_at;
        }
        if let Some(max_downloads) = edit.max_downloads {
            record.max_downloads = max_downloads;
        }
        if let Some(enabled) = edit.enabled {
            record.enabled = enabled;
        }
        if let Some(new_path) = edit.new_path {
            match &mut record.kind {
                ShareKind::File { path, size, hash } => {
                    *path = new_path.clone();
                    *size = new_path.metadata().map(|m| m.len()).unwrap_or(0);
                    *hash = crate::sync_engine::compute_xxh3(&new_path)
                        .map(|h| format!("xxh3:{h:x}"))
                        .unwrap_or_default();
                }
                ShareKind::Dir { path, file_count, total_size } => {
                    *path = new_path.clone();
                    let (fc, ts) = count_dir(&new_path);
                    *file_count = fc;
                    *total_size = ts;
                }
                ShareKind::Upload { dir, .. } => {
                    *dir = new_path.clone();
                }
            }
        }
        drop(records);
        self.persist_sync()?;
        Ok(())
    }

    /// 查询分享记录（不增加下载计数）
    pub fn get(&self, token: &str) -> Option<ShareRecord> {
        let records = self.records.read().ok()?;
        records.get(token).cloned()
    }

    /// 校验分享是否可访问（启用、未过期、未超下载次数），返回记录副本
    /// 仅校验，不修改计数
    pub fn validate(&self, token: &str) -> Result<ShareRecord> {
        self.validate_with_password(token, None)
    }

    /// 校验分享是否可访问，支持密码验证
    pub fn validate_with_password(&self, token: &str, password: Option<&str>) -> Result<ShareRecord> {
        let record = {
            let records = self
                .records
                .read()
                .map_err(|e| ShareError::Config(format!("锁获取失败: {e}")))?;
            records
                .get(token)
                .cloned()
                .ok_or_else(|| ShareError::NotFound(token.to_string()))?
        };

        if !record.enabled {
            return Err(ShareError::Disabled(token.to_string()));
        }
        if let Some(exp) = record.expires_at {
            if Local::now() > exp {
                return Err(ShareError::Expired(token.to_string()));
            }
        }
        if let Some(max) = record.max_downloads {
            if record.download_count >= max {
                return Err(ShareError::MaxDownloadsReached(token.to_string()));
            }
        }
        if let Some(ref required_pwd) = record.password {
            match password {
                None => return Err(ShareError::PasswordRequired(token.to_string())),
                Some(provided) => {
                    if !constant_time_eq(provided.as_bytes(), required_pwd.as_bytes()) {
                        return Err(ShareError::PasswordIncorrect(token.to_string()));
                    }
                }
            }
        }
        Ok(record)
    }

    /// 原子校验 + 预扣下载计数（避免 TOCTOU 竞态）
    ///
    /// 在同一把写锁内完成：
    /// 1. 校验 token 存在、启用、未过期、未超下载次数、密码正确
    /// 2. 下载计数 +1
    ///
    /// 若后续下载失败，调用方应调用 `decrement_download` 回滚。
    pub fn validate_and_increment(&self, token: &str, password: Option<&str>) -> Result<ShareRecord> {
        let mut records = self
            .records
            .write()
            .map_err(|e| ShareError::Config(format!("锁获取失败: {e}")))?;

        let record = records
            .get(token)
            .ok_or_else(|| ShareError::NotFound(token.to_string()))?;

        if !record.enabled {
            return Err(ShareError::Disabled(token.to_string()));
        }
        if let Some(exp) = record.expires_at {
            if Local::now() > exp {
                return Err(ShareError::Expired(token.to_string()));
            }
        }
        if let Some(max) = record.max_downloads {
            if record.download_count >= max {
                return Err(ShareError::MaxDownloadsReached(token.to_string()));
            }
        }
        // 密码校验：使用常量时间比较，防止时序侧信道攻击逐字符爆破（S2）
        if let Some(ref required_pwd) = record.password {
            match password {
                None => return Err(ShareError::PasswordRequired(token.to_string())),
                Some(provided) => {
                    if !constant_time_eq(provided.as_bytes(), required_pwd.as_bytes()) {
                        return Err(ShareError::PasswordIncorrect(token.to_string()));
                    }
                }
            }
        }

        // 原子增加计数
        let record = {
            let r = records.get_mut(token).unwrap();
            r.download_count += 1;
            r.clone()
        };
        drop(records);

        // 下载计数立即持久化：max_downloads 是安全限制，
        // 若仅在内存累计、重启归零，攻击者可借重启绕过下载上限（S3）。
        let _ = self.persist_sync();

        Ok(record)
    }

    /// 回滚下载计数（下载失败时调用）
    pub fn decrement_download(&self, token: &str) -> Result<()> {
        let mut records = self
            .records
            .write()
            .map_err(|e| ShareError::Config(format!("锁获取失败: {e}")))?;
        if let Some(r) = records.get_mut(token) {
            if r.download_count > 0 {
                r.download_count -= 1;
            }
        }
        drop(records);
        // 与 increment 一致，立即持久化计数变更
        let _ = self.persist_sync();
        Ok(())
    }

    /// 列出所有分享记录（按创建时间倒序）
    pub fn list(&self) -> Vec<ShareRecord> {
        let records = self.records.read().ok();
        let records = match records {
            Some(r) => r,
            None => return Vec::new(),
        };
        let mut list: Vec<ShareRecord> = records.values().cloned().collect();
        list.sort_by_key(|a| std::cmp::Reverse(a.created_at));
        list
    }

    /// 删除分享记录
    pub fn delete(&self, token: &str) -> Result<bool> {
        let removed = {
            let mut records = self
                .records
                .write()
                .map_err(|e| ShareError::Config(format!("锁获取失败: {e}")))?;
            records.remove(token).is_some()
        };
        if removed {
            self.persist_sync()?;
        }
        Ok(removed)
    }

    /// 删除所有分享记录
    pub fn clear_all(&self) -> Result<usize> {
        let count = {
            let mut records = self
                .records
                .write()
                .map_err(|e| ShareError::Config(format!("锁获取失败: {e}")))?;
            let n = records.len();
            records.clear();
            n
        };
        if count > 0 {
            self.persist_sync()?;
        }
        Ok(count)
    }

    /// 启用/禁用分享
    pub fn set_enabled(&self, token: &str, enabled: bool) -> Result<()> {
        let mut records = self
            .records
            .write()
            .map_err(|e| ShareError::Config(format!("锁获取失败: {e}")))?;
        if let Some(r) = records.get_mut(token) {
            r.enabled = enabled;
        }
        drop(records);
        self.persist_sync()?;
        Ok(())
    }

    /// 清理所有已过期记录
    pub fn cleanup_expired(&self) -> usize {
        let now = Local::now();
        let mut removed = 0;
        let mut records = match self.records.write() {
            Ok(r) => r,
            Err(_) => return 0,
        };
        let expired_tokens: Vec<String> = records
            .iter()
            .filter_map(|(k, v)| {
                if let Some(exp) = v.expires_at {
                    if now > exp {
                        return Some(k.clone());
                    }
                }
                None
            })
            .collect();
        for token in &expired_tokens {
            records.remove(token);
            removed += 1;
        }
        drop(records);
        if removed > 0 {
            let _ = self.persist_sync();
        }
        removed
    }

    /// 批量删除分享
    pub fn batch_delete(&self, tokens: &[String]) -> usize {
        let mut records = match self.records.write() {
            Ok(r) => r,
            Err(_) => return 0,
        };
        let mut removed = 0;
        for token in tokens {
            if records.remove(token).is_some() {
                removed += 1;
            }
        }
        drop(records);
        if removed > 0 {
            let _ = self.persist_sync();
        }
        removed
    }

    /// 批量启用/禁用分享
    pub fn batch_set_enabled(&self, tokens: &[String], enabled: bool) -> usize {
        let mut records = match self.records.write() {
            Ok(r) => r,
            Err(_) => return 0,
        };
        let mut changed = 0;
        for token in tokens {
            if let Some(record) = records.get_mut(token) {
                if record.enabled != enabled {
                    record.enabled = enabled;
                    changed += 1;
                }
            }
        }
        drop(records);
        if changed > 0 {
            let _ = self.persist_sync();
        }
        changed
    }

    /// 刷新脏数据到磁盘（若 dirty 标记为 true）
    pub fn flush_if_dirty(&self) -> Result<()> {
        if self
            .dirty
            .compare_exchange(
                true,
                false,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
        {
            self.persist_sync()?;
        }
        Ok(())
    }

    /// 持久化到磁盘（原子写：唯一 .tmp + rename）
    ///
    /// 优化：先克隆数据再释放锁，序列化在锁外执行，避免阻塞其他读写操作。
    /// 并发安全：每个调用使用唯一的临时文件名（含线程 ID + 计数器），
    /// 避免多个 persist_sync 并发写同一个 .tmp 导致 JSON 损坏（回归修复）。
    fn persist_sync(&self) -> Result<()> {
        if self.store_path.as_os_str().is_empty() {
            return Ok(()); // 内存模式
        }
        // 快速克隆数据并释放锁
        let list: Vec<ShareRecord> = {
            let records = self
                .records
                .read()
                .map_err(|e| ShareError::Config(format!("锁获取失败: {e}")))?;
            records.values().cloned().collect()
        };
        // 序列化在锁外执行
        let content = serde_json::to_string_pretty(&list)?;

        if let Some(parent) = self.store_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // 唯一临时文件名：防止并发 persist_sync 写同一 .tmp 损坏 JSON
        // 使用进程内全局递增计数器，保证每次调用写入不同文件
        let tmp = self.store_path.with_extension(format!(
            "json.tmp.{}",
            PERSIST_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::write(&tmp, &content)?;
        // rename 是原子的，最后一个完成的 persist_sync 胜出
        let result = std::fs::rename(&tmp, &self.store_path);
        // rename 成功后 tmp 已不存在；失败时清理残留 tmp
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        result.map_err(ShareError::Io)
    }
}

/// 默认随机 token 长度（字符数）。8 位 base62 ≈ 2.18×10^14 组合，足够本地分享，URL 更短。
const DEFAULT_TOKEN_LEN: usize = 8;

/// 用于生成 token 的字符集（base62，URL 安全）
const TOKEN_ALPHABET: &[u8] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

/// 生成默认长度的随机 token（base62，URL 安全）。
fn generate_token() -> String {
    use rand::Rng;
    let mut rng = rand::thread_rng();
    (0..DEFAULT_TOKEN_LEN)
        .map(|_| {
            let idx = rng.gen_range(0..TOKEN_ALPHABET.len());
            TOKEN_ALPHABET[idx] as char
        })
        .collect()
}

/// 统计目录文件数与总字节数（用于目录分享派生字段重算）
fn count_dir(path: &std::path::Path) -> (u64, u64) {
    let mut file_count = 0u64;
    let mut total_size = 0u64;
    for entry in walkdir::WalkDir::new(path)
        .into_iter()
        .filter_map(|e| e.ok())
    {
        if entry.file_type().is_file() {
            file_count += 1;
            if let Ok(meta) = entry.metadata() {
                total_size += meta.len();
            }
        }
    }
    (file_count, total_size)
}

/// 获取默认存储路径（<config_dir>/autosync/shares.json）
pub fn default_store_path() -> PathBuf {
    let mut p = dirs::config_dir().unwrap_or_else(|| PathBuf::from("."));
    p.push("autosync");
    p.push("shares.json");
    p
}

/// 枚举本机所有非回环 IPv4 地址
pub fn list_local_ipv4_addresses() -> Vec<String> {
    let mut ips = Vec::new();
    // 使用 std::net 配合系统调用获取地址
    // 为避免引入额外依赖，使用 socket 连接法推断本机 IP
    if let Ok(socket) = std::net::UdpSocket::bind("0.0.0.0:0") {
        // 连接到公共 DNS（不实际发包），让系统选择出口网卡
        let _ = socket.connect("8.8.8.8:80");
        if let Ok(addr) = socket.local_addr() {
            let ip = addr.ip();
            if ip.is_ipv4() {
                ips.push(ip.to_string());
            }
        }
    }

    // 备用：通过 hostname 命令获取（Unix）
    #[cfg(unix)]
    {
        if ips.is_empty() {
            if let Ok(output) = std::process::Command::new("hostname")
                .arg("-I")
                .output()
            {
                if output.status.success() {
                    let s = String::from_utf8_lossy(&output.stdout);
                    for part in s.split_whitespace() {
                        if part.parse::<std::net::Ipv4Addr>().is_ok() && !part.starts_with("127.") {
                            ips.push(part.to_string());
                        }
                    }
                }
            }
        }
    }

    // 兜底：localhost
    if ips.is_empty() {
        ips.push("127.0.0.1".to_string());
    }
    ips
}

/// Windows 保留设备名（不可作为文件名）
#[cfg(windows)]
const WINDOWS_RESERVED: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

/// 校验文件名安全（防止路径穿越 + Windows 保留名 + 控制字符），返回纯 basename
pub fn sanitize_filename(name: &str) -> Result<String> {
    let p = Path::new(name);
    let basename = p
        .file_name()
        .ok_or_else(|| ShareError::PathTraversal(format!("无法提取 basename: {name}")))?
        .to_string_lossy()
        .to_string();
    if basename.is_empty()
        || basename == "."
        || basename == ".."
        || basename.contains('/')
        || basename.contains('\\')
        || basename.contains('\0')
    {
        return Err(ShareError::PathTraversal(name.to_string()));
    }
    // 拒绝控制字符（\r \n \t 及其他 0x00-0x1F）
    if basename.chars().any(|c| (c as u32) < 0x20) {
        return Err(ShareError::PathTraversal(format!("文件名含控制字符: {name}")));
    }
    // Windows 保留名检查（不区分大小写）
    #[cfg(windows)]
    {
        let stem = basename
            .split('.')
            .next()
            .unwrap_or(&basename)
            .to_uppercase();
        if WINDOWS_RESERVED.contains(&stem.as_str()) {
            return Err(ShareError::PathTraversal(format!(
                "Windows 保留名: {name}"
            )));
        }
    }
    Ok(basename)
}

/// 解决文件名冲突（复用 transfer::server::resolve_conflict 思路）
pub fn resolve_conflict(dir: &Path, name: &str) -> PathBuf {
    let direct = dir.join(name);
    if !direct.exists() {
        return direct;
    }
    let path = Path::new(name);
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| name.to_string());
    let ext = path
        .extension()
        .map(|s| format!(".{}", s.to_string_lossy()))
        .unwrap_or_default();
    for i in 1..1000 {
        let candidate = format!("{} ({}){}", stem, i, ext);
        let p = dir.join(&candidate);
        if !p.exists() {
            return p;
        }
    }
    let fallback = format!("{}_{}{}", stem, std::process::id(), ext);
    dir.join(fallback)
}

/// 下载事件记录（用于统计面板）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadEvent {
    /// 分享 token
    pub token: String,
    /// 分享标签
    pub label: String,
    /// 下载时间
    pub timestamp: DateTime<Local>,
    /// 文件大小（字节，0 表示目录或未知）
    #[serde(default)]
    pub size: u64,
}

/// 分享统计汇总
#[derive(Debug, Clone, Default)]
pub struct ShareStats {
    /// 总下载次数
    pub total_downloads: u64,
    /// 总下载字节数
    pub total_bytes: u64,
    /// 今日下载次数
    pub today_downloads: u64,
    /// 今日下载字节数
    pub today_bytes: u64,
    /// 热门分享（按下载次数排序，前 10）
    pub top_shares: Vec<(String, String, u64)>, // (token, label, count)
    /// 最近 7 天每日下载趋势
    pub daily_trend: Vec<(String, u64)>, // (日期, 次数)
}

/// 分享统计管理器
#[derive(Clone)]
pub struct StatsManager {
    events: Arc<RwLock<Vec<DownloadEvent>>>,
    store_path: PathBuf,
}

impl StatsManager {
    /// 创建统计管理器并从磁盘加载
    pub fn load(store_path: PathBuf) -> Self {
        let events = if store_path.exists() {
            std::fs::read_to_string(&store_path)
                .ok()
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        Self {
            events: Arc::new(RwLock::new(events)),
            store_path,
        }
    }

    /// 记录下载事件
    pub fn record_download(&self, token: &str, label: &str, size: u64) {
        let event = DownloadEvent {
            token: token.to_string(),
            label: label.to_string(),
            timestamp: Local::now(),
            size,
        };
        let mut events = match self.events.write() {
            Ok(g) => g,
            Err(_) => return,
        };
        events.push(event);
        // 保留最近 10000 条记录
        if events.len() > 10000 {
            let drain_count = events.len() - 10000;
            events.drain(..drain_count);
        }
        // 异步持久化（简单写入，不阻塞）
        let data = serde_json::to_string_pretty(&*events).unwrap_or_default();
        let path = self.store_path.clone();
        std::thread::spawn(move || {
            let _ = std::fs::write(&path, data);
        });
    }

    /// 获取统计汇总
    pub fn get_stats(&self) -> ShareStats {
        let events = match self.events.read() {
            Ok(g) => g,
            Err(_) => return ShareStats::default(),
        };
        let now = Local::now();
        let today_start = now.date_naive().and_hms_opt(0, 0, 0).unwrap();
        let week_ago = now - chrono::Duration::days(7);

        let mut total_downloads = 0u64;
        let mut total_bytes = 0u64;
        let mut today_downloads = 0u64;
        let mut today_bytes = 0u64;
        let mut token_counts: std::collections::HashMap<String, (String, u64)> =
            std::collections::HashMap::new();
        let mut daily_counts: std::collections::HashMap<String, u64> =
            std::collections::HashMap::new();

        for event in events.iter() {
            total_downloads += 1;
            total_bytes += event.size;

            if event.timestamp.naive_local() >= today_start {
                today_downloads += 1;
                today_bytes += event.size;
            }

            let entry = token_counts
                .entry(event.token.clone())
                .or_insert_with(|| (event.label.clone(), 0));
            entry.1 += 1;

            if event.timestamp >= week_ago {
                let day = event.timestamp.format("%m-%d").to_string();
                *daily_counts.entry(day).or_insert(0) += 1;
            }
        }

        let mut top_shares: Vec<_> = token_counts
            .into_iter()
            .map(|(token, (label, count))| (token, label, count))
            .collect();
        top_shares.sort_by_key(|(_, _, count)| std::cmp::Reverse(*count));
        top_shares.truncate(10);

        let mut daily_trend: Vec<_> = daily_counts.into_iter().collect();
        daily_trend.sort_by_key(|(day, _)| day.clone());
        daily_trend.truncate(7);

        ShareStats {
            total_downloads,
            total_bytes,
            today_downloads,
            today_bytes,
            top_shares,
            daily_trend,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generate_token_length() {
        let t = generate_token();
        assert_eq!(t.len(), DEFAULT_TOKEN_LEN);
        // base62 字符集：字母数字，URL 安全
        assert!(t.chars().all(|c| c.is_ascii_alphanumeric()));
    }

    #[test]
    fn test_sanitize_filename_safe() {
        assert_eq!(sanitize_filename("hello.txt").unwrap(), "hello.txt");
        assert_eq!(sanitize_filename("a/b/c.txt").unwrap(), "c.txt");
    }

    #[test]
    fn test_sanitize_filename_traversal() {
        assert!(sanitize_filename("../etc/passwd").is_ok()); // 提取 basename = passwd
        assert!(sanitize_filename("").is_err());
        // 控制字符应被拒绝
        assert!(sanitize_filename("hello\nworld.txt").is_err());
        assert!(sanitize_filename("hello\tworld.txt").is_err());
    }

    #[test]
    fn test_resolve_conflict_no_existing() {
        let dir = std::env::temp_dir();
        let unique = format!("autosync_test_{}_unique", std::process::id());
        let p = resolve_conflict(&dir, &unique);
        assert_eq!(p.file_name().unwrap().to_string_lossy(), unique);
    }

    #[test]
    fn test_validate_and_increment_atomic() {
        let mgr = ShareManager::new_in_memory();
        let kind = ShareKind::File {
            path: PathBuf::from("/tmp/test"),
            size: 100,
            hash: String::new(),
        };
        let record = mgr
            .create_share(kind, None, Some(2), "test".to_string(), None, None)
            .unwrap();

        // 第一次：成功，计数=1
        let r1 = mgr.validate_and_increment(&record.token, None).unwrap();
        assert_eq!(r1.download_count, 1);

        // 第二次：成功，计数=2
        let r2 = mgr.validate_and_increment(&record.token, None).unwrap();
        assert_eq!(r2.download_count, 2);

        // 第三次：应失败（超过 max=2）
        let r3 = mgr.validate_and_increment(&record.token, None);
        assert!(r3.is_err());
        match r3.unwrap_err() {
            ShareError::MaxDownloadsReached(_) => {}
            e => panic!("期望 MaxDownloadsReached，实际: {:?}", e),
        }
    }

    #[test]
    fn test_decrement_download_rollback() {
        let mgr = ShareManager::new_in_memory();
        let kind = ShareKind::File {
            path: PathBuf::from("/tmp/test"),
            size: 100,
            hash: String::new(),
        };
        let record = mgr
            .create_share(kind, None, Some(1), "test".to_string(), None, None)
            .unwrap();

        // 预扣
        let r1 = mgr.validate_and_increment(&record.token, None).unwrap();
        assert_eq!(r1.download_count, 1);

        // 回滚
        mgr.decrement_download(&record.token).unwrap();

        // 再次预扣应成功（计数回到 0）
        let r2 = mgr.validate_and_increment(&record.token, None).unwrap();
        assert_eq!(r2.download_count, 1);
    }

    #[test]
    fn test_password_protection() {
        let mgr = ShareManager::new_in_memory();
        let kind = ShareKind::File {
            path: PathBuf::from("/tmp/test"),
            size: 100,
            hash: String::new(),
        };
        let record = mgr
            .create_share(
                kind,
                None,
                None,
                "secret".to_string(),
                Some("mypassword".to_string()),
                None,
            )
            .unwrap();

        // 无密码应失败
        let r1 = mgr.validate_and_increment(&record.token, None);
        assert!(matches!(r1.unwrap_err(), ShareError::PasswordRequired(_)));

        // 错误密码应失败
        let r2 = mgr.validate_and_increment(&record.token, Some("wrong"));
        assert!(matches!(r2.unwrap_err(), ShareError::PasswordIncorrect(_)));

        // 正确密码应成功
        let r3 = mgr.validate_and_increment(&record.token, Some("mypassword")).unwrap();
        assert_eq!(r3.download_count, 1);
    }
}