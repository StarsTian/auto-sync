// 局域网文件传输模块
//
// 基于 TCP + mDNS 实现同网段设备间双向文件收发。
// - discovery: mDNS 设备发现（注册本机服务 + 浏览其他设备）
// - server: 接收方常驻 TCP 服务
// - sender: 发送方逻辑（连接目标设备推送文件）
// - protocol: 信令协议与帧编解码
//
// 后台任务模式与项目其他模块一致：
//   std::thread + 独立 tokio runtime + crossbeam channel + SyncCancel

pub mod discovery;
pub mod error;
pub mod protocol;
pub mod sender;
pub mod server;

pub use discovery::{DiscoveredDevice, DiscoveryHandle, PROTOCOL_VERSION, SERVICE_TYPE};
pub use error::{Result, TransferError};
pub use protocol::{FileMeta, TransferDirection, TransferMessage, TransferStats};
pub use sender::start_send;
pub use server::{start_server, ServerHandle};

/// 传输进度（发送方/接收方共用，通过 channel 回传主线程）
#[derive(Debug, Clone)]
pub struct TransferProgress {
    /// 当前文件名
    pub current_file: String,
    /// 当前文件已处理字节
    pub processed_bytes: u64,
    /// 当前文件总字节
    pub total_bytes: u64,
    /// 已完成文件数（批次内）
    pub files_done: u64,
    /// 批次总文件数
    pub files_total: u64,
    /// 传输方向
    pub direction: TransferDirection,
}
