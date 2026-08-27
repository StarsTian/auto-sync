// 屏幕投屏模块错误类型
//
// 覆盖 IO / 信令 / WebRTC / 捕获 / 编码 / 权限 六类错误，
// 用 thiserror 派生，统一 Result<T> = std::result::Result<T, ScreenShareError>。

use thiserror::Error;

#[derive(Debug, Error)]
#[allow(dead_code)]
pub enum ScreenShareError {
    #[error("IO 错误: {0}")]
    Io(#[from] std::io::Error),
    #[error("信令错误: {0}")]
    Signaling(String),
    #[error("WebRTC 错误: {0}")]
    WebRTC(String),
    #[error("屏幕捕获错误: {0}")]
    Capture(String),
    #[error("音频捕获错误: {0}")]
    AudioCapture(String),
    #[error("视频编码错误: {0}")]
    VideoEncode(String),
    #[error("音频编码错误: {0}")]
    AudioEncode(String),
    #[error("视频解码错误: {0}")]
    VideoDecode(String),
    #[error("音频解码错误: {0}")]
    AudioDecode(String),
    #[error("序列化错误: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("mDNS 错误: {0}")]
    Mdns(String),
    #[error("屏幕录制权限被拒绝，请在系统设置中授权")]
    PermissionDenied,
    #[error("观众数已达上限 ({0})")]
    ViewersLimitReached(usize),
    #[error("投屏已取消")]
    Cancelled,
    #[error("连接已断开")]
    Disconnected,
}

pub type Result<T> = std::result::Result<T, ScreenShareError>;
