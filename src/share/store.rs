// 分享记录存储：token ↔ 文件/目录映射，线程安全 + JSON 持久化
//
// 设计要点：
// - 短链接 token 用 16 字符 hex（64 位随机数），防猜测
// - 分享管理器用 Arc<RwLock<HashMap>>，读多写少，HTTP handler 跨线程访问
// - JSON 持久化到 <config_dir>/autosync/shares.json，增删改后保存（debounce 避免频繁写盘）
// - 容量上限 MAX_SHARES=1000，防止内存膨胀
// - 加载时自动清理已过期记录
// - 下载计数用原子操作（validate_and_increment），避免 TOCTOU 竞态

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Local};
use serde::{Deserialize, Serialize};

use super::error::{Result, ShareError};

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
    /// 短链接 token（16 字符 hex）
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
}

fn default_true() -> bool {
    true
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
pub struct ShareManager {
    records: Arc<RwLock<HashMap<String, ShareRecord>>>,
    store_path: PathBuf,
    /// 脏标记：用于 debounce 持久化
    dirty: Arc<std::sync::atomic::AtomicBool>,
}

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

    /// 生成新 token（16 字符 hex），创建分享记录
    pub fn create_share(
        &self,
        kind: ShareKind,
        expires_at: Option<DateTime<Local>>,
        max_downloads: Option<u64>,
        label: String,
        password: Option<String>,
    ) -> Result<ShareRecord> {
        let mut records = self
            .records
            .write()
            .map_err(|e| ShareError::Config(format!("锁获取失败: {e}")))?;

        if (records.len() as u32) >= MAX_SHARES {
            return Err(ShareError::RecordsFull(MAX_SHARES));
        }

        // 生成不碰撞的 token（最多重试 10 次）
        let mut token = generate_token();
        for _ in 0..10 {
            if !records.contains_key(&token) {
                break;
            }
            token = generate_token();
        }
        // 若 10 次后仍碰撞（极小概率），返回错误而非覆盖
        if records.contains_key(&token) {
            return Err(ShareError::Config("token 碰撞，请重试".to_string()));
        }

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
        };
        records.insert(token.clone(), record.clone());
        drop(records);

        self.persist_sync()?;
        Ok(record)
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
                Some(provided) if provided != required_pwd => {
                    return Err(ShareError::PasswordIncorrect(token.to_string()));
                }
                _ => {}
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
        // 密码校验
        if let Some(ref required_pwd) = record.password {
            match password {
                None => return Err(ShareError::PasswordRequired(token.to_string())),
                Some(provided) if provided != required_pwd => {
                    return Err(ShareError::PasswordIncorrect(token.to_string()));
                }
                _ => {}
            }
        }

        // 原子增加计数
        let record = {
            let r = records.get_mut(token).unwrap();
            r.download_count += 1;
            r.clone()
        };
        drop(records);

        // 下载计数变更不立即持久化（避免高频下载 I/O 瓶颈）
        // 标记脏数据，由定期任务或下次增删改时持久化
        self.dirty
            .store(true, std::sync::atomic::Ordering::Relaxed);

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
        self.dirty
            .store(true, std::sync::atomic::Ordering::Relaxed);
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
        list.sort_by(|a, b| b.created_at.cmp(&a.created_at));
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

    /// 持久化到磁盘（原子写：.tmp + rename）
    ///
    /// 优化：先克隆数据再释放锁，序列化在锁外执行，避免阻塞其他读写操作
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
        let tmp = self.store_path.with_extension("json.tmp");
        std::fs::write(&tmp, content)?;
        std::fs::rename(&tmp, &self.store_path)?;
        Ok(())
    }
}

/// 生成 16 字符 hex token（64 位随机数）
fn generate_token() -> String {
    let n: u64 = rand::random();
    format!("{:016x}", n)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generate_token_length() {
        let t = generate_token();
        assert_eq!(t.len(), 16);
        assert!(t.chars().all(|c| c.is_ascii_hexdigit()));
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
            .create_share(kind, None, Some(2), "test".to_string(), None)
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
            .create_share(kind, None, Some(1), "test".to_string(), None)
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