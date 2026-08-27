// 传输模块错误类型
//
// 覆盖 IO / 协议 / 哈希 / 磁盘空间 / 连接 / 拒绝 / 序列化 七类错误，
// 用 thiserror 派生，统一 `Result<T> = std::result::Result<T, TransferError>`。

use thiserror::Error;

#[derive(Debug, Error)]
#[allow(dead_code)]
pub enum TransferError {
    #[error("IO 错误: {0}")]
    Io(#[from] std::io::Error),
    #[error("协议错误: {0}")]
    Protocol(String),
    #[error("操作超时")]
    Timeout,
    #[error("哈希校验失败: 期望 {expected}, 实际 {actual}")]
    HashMismatch { expected: String, actual: String },
    #[error("磁盘空间不足: 需要 {required}, 可用 {available}")]
    InsufficientSpace { required: u64, available: u64 },
    #[error("对方拒绝接收: {0}")]
    Rejected(String),
    #[error("序列化错误: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("mDNS 错误: {0}")]
    Mdns(String),
}

pub type Result<T> = std::result::Result<T, TransferError>;
