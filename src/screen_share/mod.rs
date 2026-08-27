// 屏幕投屏共享模块
//
// 基于 WebRTC (webrtc-rs) 实现局域网内屏幕投屏，支持：
// - 一对多广播：一个发送方同时投屏给多个接收方
// - 音视频同步：屏幕画面 (VP8) + 系统音频 (Opus)
// - 文字聊天：通过 WebRTC DataChannel 实时传输
//
// 架构：
// - discovery: mDNS 发现投屏发送方 (_autosync-screen._tcp.local.)
// - signaling: TCP 信令服务器/客户端 (复用长度前缀 JSON 帧)
// - capture: scrap 屏幕捕获 → BGRA 帧
// - audio_capture: cpal 音频捕获 → PCM 采样
// - video_encoder: VP8 编码 (vpx/libvpx)
// - audio_encoder: Opus 编码 (opus/libopus)
// - sender: WebRTC 发送方 (多 PeerConnection + 共享 TrackLocal)
// - receiver: WebRTC 接收方 (解码 + egui 纹理渲染 + cpal 播放)
// - chat: DataChannel 文字聊天
//
// 后台任务模式与项目其他模块一致：
//   std::thread + 独立 tokio runtime + crossbeam channel + SyncCancel

pub mod audio_capture;
pub mod audio_decoder;
pub mod audio_encoder;
pub mod capture;
pub mod chat;
pub mod discovery;
pub mod error;
pub mod receiver;
pub mod sender;
pub mod signaling;
pub mod video_decoder;
pub mod video_encoder;

pub use chat::ChatMessage;
pub use discovery::{ScreenDiscoveryHandle, ScreenSenderDevice};
use crate::sync_engine::SyncCancel;

use std::sync::Arc;
use std::thread::JoinHandle;

use tokio::sync::oneshot;

/// 投屏模式
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScreenShareMode {
    #[default]
    Idle,
    /// 投屏发送方
    Sender,
    /// 投屏接收方
    Receiver,
}

/// 权限缺失类型（用于 UI 显示针对性提示）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionKind {
    /// macOS 屏幕录制权限
    ScreenRecording,
    /// macOS 麦克风权限
    Microphone,
}

/// 投屏事件（后台线程 → 主线程，通过 crossbeam channel）
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum ScreenShareEvent {
    /// 发现的发送方列表更新（接收方模式）
    SendersUpdated(Vec<ScreenSenderDevice>),
    /// 观众连接（发送方模式）
    ViewerConnected { peer_id: String, device_name: String },
    /// 观众断开（发送方模式）
    ViewerDisconnected { peer_id: String },
    /// 已连接到发送方（接收方模式）
    ConnectedToSender { device_name: String },
    /// 连接断开
    Disconnected,
    /// 视频帧就绪（通知 UI 拉取最新帧）
    FrameReady { width: u32, height: u32 },
    /// 收到聊天消息
    ChatReceived(ChatMessage),
    /// 统计信息更新
    Stats {
        fps: u32,
        bitrate_kbps: u32,
        viewers: u32,
    },
    /// 错误
    Error(String),
    /// macOS 权限缺失（屏幕录制或麦克风）
    PermissionDenied(PermissionKind),
}

/// 投屏统计
#[derive(Debug, Clone, Default)]
pub struct ScreenStats {
    pub fps: u32,
    pub bitrate_kbps: u32,
    pub viewers: u32,
}

/// 已连接观众信息
#[derive(Debug, Clone)]
pub struct ViewerInfo {
    pub peer_id: String,
    pub device_name: String,
}

/// 投屏句柄：主线程持有，drop 时停止投屏
pub struct ScreenShareHandle {
    stop_tx: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
    /// 取消标志：停止捕获线程和音频捕获线程
    cancel: Option<SyncCancel>,
}

impl ScreenShareHandle {
    /// 停止投屏并等待线程退出
    pub fn stop(&mut self) {
        // 1. 先触发 cancel：让捕获线程和音频捕获线程退出循环
        if let Some(c) = self.cancel.take() {
            c.cancel();
        }
        // 2. 发送 oneshot 信号：让 run_sender 主循环退出
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        // 3. join 等待发送方线程退出
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for ScreenShareHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// 创建投屏句柄
pub fn make_handle(
    stop_tx: oneshot::Sender<()>,
    handle: JoinHandle<()>,
    cancel: SyncCancel,
) -> ScreenShareHandle {
    ScreenShareHandle {
        stop_tx: Some(stop_tx),
        handle: Some(handle),
        cancel: Some(cancel),
    }
}

/// 最大观众数（局域网带宽和编码性能限制）
pub const MAX_VIEWERS: usize = 10;

/// 聊天历史保留条数
pub const MAX_CHAT_MESSAGES: usize = 500;

/// 共享的取消标志类型别名
#[allow(dead_code)]
pub type CancelFlag = Arc<std::sync::atomic::AtomicBool>;
