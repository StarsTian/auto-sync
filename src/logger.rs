// 日志系统：tracing 输出到文件与 stderr，并提供内存通道供 GUI 订阅

use std::path::PathBuf;

use anyhow::{Context, Result};
use chrono::Local;
use once_cell::sync::Lazy;
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

/// 日志条目，供 GUI 订阅消费
#[derive(Debug, Clone)]
pub struct LogEntry {
    /// 时间戳字符串
    pub timestamp: String,
    /// 日志级别
    pub level: String,
    /// 日志消息
    pub message: String,
}

/// 全局日志通道（GUI 订阅用），使用有界通道(256)避免内存堆积
/// 通道满时丢弃日志条目，优先保证业务线程不被阻塞
static LOG_CHANNEL: Lazy<(
    crossbeam_channel::Sender<LogEntry>,
    crossbeam_channel::Receiver<LogEntry>,
)> = Lazy::new(|| crossbeam_channel::bounded(256));

/// 返回日志发送端引用
pub fn log_sender() -> &'static crossbeam_channel::Sender<LogEntry> {
    &LOG_CHANNEL.0
}

/// 返回日志接收端引用，供 GUI 拉取日志
pub fn log_receiver() -> &'static crossbeam_channel::Receiver<LogEntry> {
    &LOG_CHANNEL.1
}

/// 推送一条日志：同时发送到 GUI 通道并写入 tracing（文件 + stderr）
pub fn push_log(level: &str, msg: &str) {
    let entry = LogEntry {
        timestamp: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
        level: level.to_string(),
        message: msg.to_string(),
    };
    // 发送到通道，通道满时丢弃（使用 try_send），避免阻塞业务线程
    let _ = log_sender().try_send(entry);
    // 同时通过 tracing 输出
    match level.to_uppercase().as_str() {
        "ERROR" => tracing::error!("{}", msg),
        "WARN" => tracing::warn!("{}", msg),
        "INFO" => tracing::info!("{}", msg),
        "DEBUG" => tracing::debug!("{}", msg),
        _ => tracing::trace!("{}", msg),
    }
}

/// 返回日志目录路径
fn log_dir() -> PathBuf {
    #[cfg(target_os = "macos")]
    {
        if let Some(home) = dirs::home_dir() {
            return home.join("Library/Logs/autosync");
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        if let Some(d) = dirs::data_dir() {
            return d.join("autosync").join("logs");
        }
    }
    PathBuf::from("logs")
}

/// 初始化日志系统，返回 WorkerGuard（调用方需持有，drop 时刷新缓冲）
///
/// 日志同时输出到每日滚动的文件和 stderr，级别由 `RUST_LOG` 环境变量控制，默认 info。
pub fn init() -> Result<WorkerGuard> {
    let dir = log_dir();
    std::fs::create_dir_all(&dir)
        .with_context(|| format!("创建日志目录失败: {}", dir.display()))?;

    // 每日滚动文件 appender，用 non_blocking 包装以避免阻塞
    let file_appender = tracing_appender::rolling::daily(&dir, "autosync.log");
    let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);

    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info"));

    // 双层输出：stderr + 文件
    let stderr_layer = fmt::layer().with_writer(std::io::stderr);
    let file_layer = fmt::layer().with_writer(non_blocking);

    tracing_subscriber::registry()
        .with(env_filter)
        .with(stderr_layer)
        .with(file_layer)
        .try_init()
        .ok();

    Ok(guard)
}
