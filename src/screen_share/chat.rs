// 文字聊天：通过 WebRTC DataChannel 实时传输
//
// 聊天消息类型 + 序列化。
// 发送方：通过每个 PeerConnection 的 DataChannel.send_text() 广播
// 接收方：通过 DataChannel.on_message 回调接收
// 信令通道兜底：DataChannel 未建立前通过信令 TCP 传递

use serde::{Deserialize, Serialize};

/// 聊天消息
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    /// 消息文本
    pub text: String,
    /// 发送者设备名
    pub from: String,
    /// 时间戳（毫秒）
    pub timestamp: u64,
}

impl ChatMessage {
    pub fn new(text: String, from: String) -> Self {
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Self {
            text,
            from,
            timestamp,
        }
    }

    /// 使用指定时间戳构造消息
    ///
    /// 信令兜底路径使用此方法：当聊天消息通过信令 TCP 传递时，
    /// 传入发送方的时间戳，保证收发双方显示一致。
    #[allow(dead_code)]
    pub fn new_with_timestamp(text: String, from: String, timestamp: u64) -> Self {
        Self {
            text,
            from,
            timestamp,
        }
    }

    /// 格式化时间戳为 HH:MM 字符串
    pub fn formatted_time(&self) -> String {
        let secs = self.timestamp / 1000;
        let h = (secs / 3600) % 24;
        let m = (secs / 60) % 60;
        format!("{:02}:{:02}", h, m)
    }
}

/// DataChannel 标签
pub const CHAT_CHANNEL_LABEL: &str = "chat";
