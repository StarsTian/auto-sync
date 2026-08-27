// 分享模块错误类型

use thiserror::Error;

pub type Result<T> = std::result::Result<T, ShareError>;

#[derive(Debug, Error)]
#[allow(dead_code)]
pub enum ShareError {
    #[error("分享不存在: {0}")]
    NotFound(String),
    #[error("分享已过期: {0}")]
    Expired(String),
    #[error("分享已禁用: {0}")]
    Disabled(String),
    #[error("超过最大下载次数: {0}")]
    MaxDownloadsReached(String),
    #[error("需要访问密码: {0}")]
    PasswordRequired(String),
    #[error("密码错误: {0}")]
    PasswordIncorrect(String),
    #[error("文件不可读: {0}")]
    FileUnreadable(String),
    #[error("磁盘空间不足")]
    InsufficientSpace,
    #[error("文件过大: {size} > {limit}")]
    FileTooLarge { size: u64, limit: u64 },
    #[error("路径穿越攻击拒绝: {0}")]
    PathTraversal(String),
    #[error("IO 错误: {0}")]
    Io(#[from] std::io::Error),
    #[error("序列化错误: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("HTTP 服务器错误: {0}")]
    Http(String),
    #[error("启动服务超时")]
    StartTimeout,
    #[error("分享记录已满（最多 {0} 条）")]
    RecordsFull(u32),
    #[error("配置错误: {0}")]
    Config(String),
}

impl From<axum::Error> for ShareError {
    fn from(e: axum::Error) -> Self {
        ShareError::Http(e.to_string())
    }
}