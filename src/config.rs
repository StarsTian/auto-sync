// 配置管理：加载、保存、目标解析、排除规则匹配

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use thiserror::Error;
/// 配置相关错误
#[derive(Debug, Error)]
pub enum ConfigError {
    /// 配置文件不存在
    #[error("配置文件不存在，请先运行 `autosync init`")]
    NotFound,
}

/// `sync_variant` 字段的默认值
fn default_sync_variant() -> String {
    "update".to_string()
}

/// 应用配置，对应 config.toml 文件结构
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// 源目录路径
    pub source: String,
    /// 同步目标列表（卷名或绝对路径）
    pub targets: Vec<String>,
    /// 同步模式："manual" 或 "auto"
    pub mode: String,
    /// 按名称排除的文件夹/文件列表（精确匹配任一路径段，例如 `node_modules`、`target`）。
    /// 优先级高于 glob 规则。空列表表示不启用。
    #[serde(default)]
    pub exclude_names: Vec<String>,
    /// glob 排除模式列表，保留高级用法。
    #[serde(default)]
    pub exclude: Vec<String>,
    /// 是否删除目标中源已不存在的孤立文件
    pub delete_orphans: bool,
    /// 同步变体："update"（默认，仅复制）/ "mirror"（镜像，删除目标孤立文件）/ "twoway"（双向，占位）
    #[serde(default = "default_sync_variant")]
    pub sync_variant: String,
    /// 是否启用文件版本化：覆盖目标前将旧版本移动到 versioning_dir 保留
    #[serde(default)]
    pub versioning: bool,
    /// 版本存放目录（None 则默认 target/.autosync-versions）
    #[serde(default)]
    pub versioning_dir: Option<String>,
    /// 每个文件保留的旧版本数（超出则删除最旧的）
    #[serde(default = "default_versioning_keep")]
    pub versioning_keep: u32,
    /// 并行复制工作线程数（0 或 1 = 串行，>1 = 并行；默认 1，保守稳定）
    #[serde(default)]
    pub parallel_workers: u32,
    /// 是否启用复制后哈希校验（xxh3），不匹配则删除目标并记失败
    #[serde(default)]
    pub verify_hash: bool,
    /// 是否启用同步数据库检测重命名（减少重传），默认关闭
    #[serde(default)]
    pub detect_renames: bool,
    /// 预编译的 glob 排除规则，避免每次检查时重复编译。
    #[serde(skip)]
    pub compiled_exclude: Vec<glob::Pattern>,
    /// 预编译的按名称排除集合（Hash 索引），避免每个路径段都做线性扫描。
    #[serde(skip)]
    pub compiled_exclude_names: HashSet<String>,
    // ===== 链接分享模块配置 =====
    /// 是否在启动时自动开启分享服务
    #[serde(default)]
    pub share_server_enabled: bool,
    /// 分享服务监听端口（0 = 随机）
    #[serde(default)]
    pub share_server_port: u16,
    /// 上传收件箱默认保存目录
    #[serde(default = "default_share_dir")]
    pub share_save_dir: String,
    /// 单文件上传大小上限（字节），默认 10GB
    #[serde(default = "default_max_upload_size")]
    pub share_max_upload_size: u64,
    /// 是否启用定时同步
    #[serde(default)]
    pub scheduled_sync_enabled: bool,
    /// 定时同步间隔（分钟），默认 60 分钟
    #[serde(default = "default_scheduled_sync_interval")]
    pub scheduled_sync_interval_min: u64,
}

/// `share_save_dir` 字段默认值
fn default_share_dir() -> String {
    dirs::download_dir()
        .or_else(dirs::home_dir)
        .map(|d| d.join("AutoSync_Share").display().to_string())
        .unwrap_or_default()
}

/// `share_max_upload_size` 字段默认值：10 GB
fn default_max_upload_size() -> u64 {
    10 * 1024 * 1024 * 1024
}

/// `versioning_keep` 字段的默认值
fn default_versioning_keep() -> u32 {
    5
}

/// `scheduled_sync_interval_min` 字段的默认值
fn default_scheduled_sync_interval() -> u64 {
    60
}

/// 常用排除预设，用户在 GUI 中一键添加。
pub const PRESET_EXCLUDES: &[(&str, &str)] = &[
    ("Node 项目依赖", "node_modules"),
    ("Git 版本控制", ".git"),
    ("Rust 构建产物", "target"),
    ("JavaScript 构建产物", "dist"),
    ("JavaScript 构建产物", "build"),
    ("Python 编译缓存", "__pycache__"),
    ("Python 虚拟环境", "venv"),
    ("Python 虚拟环境", ".venv"),
    ("Java 构建产物", "out"),
    ("IDE 配置", ".idea"),
    ("IDE 配置", ".vscode"),
    ("macOS 索引元数据", ".DS_Store"),
    ("macOS 废纸篓", ".Trash"),
    ("Windows 缩略图缓存", "Thumbs.db"),
    ("临时文件", "tmp"),
    ("临时文件", "temp"),
    ("日志文件", "logs"),
    ("Node 锁文件目录", ".pnpm-store"),
];

impl Default for Config {
    fn default() -> Self {
        // 默认源目录为用户主目录下的 Documents
        let source = dirs::home_dir()
            .map(|h| h.join("Documents"))
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_else(|| "~/Documents".to_string());
        Self {
            source,
            targets: vec![],
            mode: "manual".to_string(),
            // 默认按名称排除一些常见无用目录
            exclude_names: vec![
                "node_modules".to_string(),
                ".git".to_string(),
                "target".to_string(),
                "dist".to_string(),
                "build".to_string(),
                "__pycache__".to_string(),
                ".venv".to_string(),
                "venv".to_string(),
                ".idea".to_string(),
                ".vscode".to_string(),
                ".DS_Store".to_string(),
                "Thumbs.db".to_string(),
            ],
            // 保留 glob 高级规则
            exclude: vec![
                "**/.DS_Store".to_string(),
                "**/.Trash/**".to_string(),
            ],
            delete_orphans: false,
            sync_variant: default_sync_variant(),
            versioning: false,
            versioning_dir: None,
            versioning_keep: default_versioning_keep(),
            parallel_workers: 1,
            verify_hash: false,
            detect_renames: false,
            compiled_exclude: Vec::new(),
            compiled_exclude_names: HashSet::new(),
            share_server_enabled: false,
            share_server_port: 0,
            share_save_dir: default_share_dir(),
            share_max_upload_size: default_max_upload_size(),
            scheduled_sync_enabled: false,
            scheduled_sync_interval_min: default_scheduled_sync_interval(),
        }
    }
}

impl Config {
    /// 返回配置文件路径，优先 `config_dir/autosync/config.toml`
    pub fn config_path() -> PathBuf {
        dirs::config_dir()
            .map(|d| d.join("autosync").join("config.toml"))
            .unwrap_or_else(|| PathBuf::from("config.toml"))
    }

    /// 从磁盘加载配置；文件不存在则返回错误提示先运行 init
    pub fn load() -> Result<Config> {
        let path = Self::config_path();
        if !path.exists() {
            return Err(ConfigError::NotFound.into());
        }
        let content = std::fs::read_to_string(&path)
            .with_context(|| format!("读取配置文件失败: {}", path.display()))?;
        let mut config: Config = toml::from_str(&content)
            .with_context(|| format!("解析配置文件失败: {}", path.display()))?;
        // 编译 glob 排除模式，避免每次 is_excluded 调用都重新编译（M2）
        config.compile_excludes();
        Ok(config)
    }

    /// 预编译 `exclude` glob 模式与 `exclude_names` 名称集合，加速 `is_excluded` 检查。
    /// 对已编译的内容无影响（幂等）。无效模式会被跳过并记录到日志。
    pub fn compile_excludes(&mut self) {
        if self.compiled_exclude.is_empty() && !self.exclude.is_empty() {
            let mut compiled = Vec::with_capacity(self.exclude.len());
            for pattern in &self.exclude {
                if let Ok(p) = glob::Pattern::new(pattern) {
                    compiled.push(p);
                } else {
                    crate::logger::push_log(
                        "WARN",
                        &format!("无效的 glob 排除模式，已跳过: {pattern}"),
                    );
                }
            }
            self.compiled_exclude = compiled;
        }
        // 名称集合：去重后建 Hash，便于每个路径段 O(1) 命中判定
        if self.compiled_exclude_names.is_empty() && !self.exclude_names.is_empty() {
            self.compiled_exclude_names =
                self.exclude_names.iter().cloned().collect::<HashSet<_>>();
        }
    }

    /// 将配置序列化为 TOML 并写入磁盘，确保父目录存在。
    ///
    /// 采用临时文件 + 原子 rename 策略，防止写入过程中崩溃损坏配置（M3）。
    pub fn save(&self) -> Result<()> {
        let path = Self::config_path();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("创建配置目录失败: {}", parent.display()))?;
        }
        let toml = toml::to_string_pretty(self).context("序列化配置失败")?;
        // 写入同目录临时文件后原子 rename，避免崩溃导致半截文件
        let tmp_path = path.with_extension("toml.tmp");
        std::fs::write(&tmp_path, &toml)
            .with_context(|| format!("写入临时配置文件失败: {}", tmp_path.display()))?;
        std::fs::rename(&tmp_path, &path)
            .with_context(|| format!("原子替换配置文件失败: {}", path.display()))?;
        Ok(())
    }

    /// 生成默认配置并保存，返回配置文件路径
    pub fn save_default() -> Result<PathBuf> {
        let config = Config::default();
        config.save()?;
        Ok(Self::config_path())
    }

    /// 解析目标路径：绝对路径直接使用，否则按平台拼接卷路径
    ///
    /// macOS 拼接 `/Volumes/<target>`，Linux 拼接 `/media/<target>`，
    /// Windows 拼接 `<target>:\`，其他平台直接返回 target。
    pub fn resolve_target(&self, target: &str) -> PathBuf {
        let p = Path::new(target);
        if p.is_absolute() {
            return p.to_path_buf();
        }
        #[cfg(target_os = "macos")]
        {
            PathBuf::from("/Volumes").join(target)
        }
        #[cfg(target_os = "linux")]
        {
            return PathBuf::from("/media").join(target);
        }
        #[cfg(windows)]
        {
            return PathBuf::from(format!("{}:\\", target));
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
        {
            return PathBuf::from(target);
        }
    }

    /// 判断相对路径是否应被排除。
    ///
    /// 规则（按顺序）：
    /// 1. **按名称排除**：路径中任何一段（文件夹名或文件名）精确匹配 `exclude_names` 中的条目
    ///    → 排除。例如 `exclude_names = ["node_modules"]` 会排除
    ///    `node_modules/foo.js`、`src/node_modules/index.js` 等所有路径。
    /// 2. **glob 模式**：`exclude` 中的 glob 模式匹配路径 → 排除（高级用法）。
    /// 3. 兼容旧版本 `**/` 前缀的 glob 模式。
    pub fn is_excluded(&self, rel_path: &str) -> bool {
        // 1) 按名称排除：检查路径中每个段是否命中名称集合。
        //    compile_excludes 已将 exclude_names 预编译为 HashSet（O(1) 命中）；
        //    若尚未预编译（懒加载路径），退回线性扫描。
        let use_compiled = !self.compiled_exclude_names.is_empty();
        if use_compiled || !self.exclude_names.is_empty() {
            for segment in Path::new(rel_path).components() {
                if let std::path::Component::Normal(os) = segment {
                    let s = os.to_string_lossy();
                    let hit = if use_compiled {
                        self.compiled_exclude_names.contains(s.as_ref())
                    } else {
                        self.exclude_names.iter().any(|n| n == &s)
                    };
                    if hit {
                        return true;
                    }
                }
            }
        }
        // 2) glob 模式（使用预编译的规则）
        if !self.compiled_exclude.is_empty() {
            if self
                .compiled_exclude
                .iter()
                .any(|p| p.matches(rel_path))
            {
                return true;
            }
        } else if !self.exclude.is_empty() {
            // 3) 懒加载回退（仅在 load 未触发预编译时使用）
            for pattern in &self.exclude {
                if let Ok(p) = glob::Pattern::new(pattern) {
                    if p.matches(rel_path) {
                        return true;
                    }
                }
                if let Some(stripped) = pattern.strip_prefix("**/") {
                    if let Ok(p) = glob::Pattern::new(stripped) {
                        if p.matches(rel_path) {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }
}