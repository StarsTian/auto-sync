// 文件传输模块
//
// 支持三种连接模式：
// - Local: 局域网 mDNS 发现 + TCP 直连（同网段）
// - iroh: 跨外网 P2P 连接（公钥寻址 + QUIC + 自动 NAT 穿透）
// - NetBird: 通过 NetBird overlay IP 连接（需用户自行安装 NetBird 客户端）
//
// 模块组织：
// - discovery: 局域网 mDNS 设备发现
// - p2p_iroh: iroh P2P 连接层（跨外网）
// - netbird: NetBird overlay IP 连接模式（跨外网）
// - server: 局域网 TCP 接收服务
// - sender: 局域网 TCP 发送方
// - protocol: 信令协议与帧编解码（三种模式共用）
//
// v2 协议支持分块传输与断点续传：
//   - 大文件（≥16MB）自动启用 4MB 分块模式，逐块校验确认
//   - 传输中断后重连可从断点续传，无需重传已完成部分
//   - 小文件（<16MB）仍使用整文件流式传输
//
// 后台任务模式与项目其他模块一致：
//   std::thread + 独立 tokio runtime + crossbeam channel + SyncCancel

pub mod discovery;
pub mod error;
pub mod netbird;
pub mod p2p_iroh;
pub mod protocol;
pub mod sender;
pub mod server;

pub use discovery::{DiscoveredDevice, DiscoveryHandle};
pub use netbird::{start_netbird_send, NetbirdDevice};
pub use p2p_iroh::{start_iroh_send, start_iroh_server, IrohTransferHandle};
pub use protocol::{TransferDirection, TransferStats};
pub use sender::start_send;
pub use server::{start_server, ServerHandle};

/// 生成一次性握手令牌，用于限制未获授权的接收连接。
pub fn generate_access_token() -> String {
    format!("{:016x}", rand::random::<u64>())
}

/// 连接模式
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConnectionMode {
    /// 局域网 mDNS + TCP 直连
    #[default]
    Local,
    /// iroh P2P 连接（跨外网，公钥寻址 + QUIC）
    Iroh,
    /// NetBird overlay IP 连接（跨外网，需用户安装 NetBird 客户端）
    NetBird,
}

impl ConnectionMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::Local => "局域网",
            Self::Iroh => "iroh P2P",
            Self::NetBird => "NetBird",
        }
    }

    pub fn description(self) -> &'static str {
        match self {
            Self::Local => "同网段设备间传输（mDNS + TCP）",
            Self::Iroh => "跨外网 P2P 传输（公钥寻址 + QUIC + 自动 NAT 穿透）",
            Self::NetBird => "通过 NetBird 虚拟网络传输（需安装 NetBird 客户端）",
        }
    }
}

/// 传输进度（发送方/接收方共用，通过 channel 回传主线程）
#[derive(Debug, Clone)]
#[allow(dead_code)]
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
