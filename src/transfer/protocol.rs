// 传输协议：信令枚举 + 帧编解码 + 文件哈希
//
// 协议设计：
// - 所有信令为 JSON，前加 4 字节大端长度前缀（length-prefixed framing）
// - 文件字节流紧跟在 Accept 信令之后，不带帧头，长度由 FileMeta.size 决定
// - 信令用 `#[serde(tag = "type")]` 内部标签，便于扩展
//
// 信令流：
//   发送方 → 接收方: Hello, FileMeta, Bye
//   接收方 → 发送方: Ready, Accept, Done

use std::path::Path;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::error::{Result, TransferError};

/// 传输方向：发送 / 接收
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum TransferDirection {
    #[default]
    Send,
    Receive,
}

/// 所有信令的统一枚举。`type` 字段做内部标签，序列化后形如 `{"type":"hello",...}`。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum TransferMessage {
    /// 发送方 → 接收方：握手，声明本机身份与协议版本
    #[serde(rename = "hello")]
    Hello {
        device_name: String,
        protocol_version: u16,
    },
    /// 接收方 → 发送方：握手应答，告知是否接受与保存目录
    #[serde(rename = "ready")]
    Ready {
        accept: bool,
        save_dir: String,
        device_name: String,
    },
    /// 发送方 → 接收方：文件元数据（含 xxh3 哈希用于校验）
    #[serde(rename = "file_meta")]
    FileMeta(FileMeta),
    /// 接收方 → 发送方：确认接收，offset 为续传偏移（v1 恒为 0）
    #[serde(rename = "accept")]
    Accept { offset: u64 },
    /// 接收方 → 发送方：单文件传输完成应答
    #[serde(rename = "done")]
    Done {
        success: bool,
        hash_ok: bool,
        msg: String,
    },
    /// 发送方 → 接收方：所有文件传完，关闭连接
    #[serde(rename = "bye")]
    Bye,
}

/// 文件元数据
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileMeta {
    pub name: String,
    pub size: u64,
    /// xxh3 哈希，格式 "xxh3:<hex>"，空文件为 "xxh3:0"
    pub hash: String,
}

/// 传输统计：发送/接收任务结束后通过 channel 回传主线程
#[derive(Debug, Clone, Default)]
pub struct TransferStats {
    pub direction: TransferDirection,
    pub files_sent: u64,
    pub files_received: u64,
    pub files_failed: u64,
    pub bytes_transferred: u64,
    pub cancelled: bool,
    /// 失败列表 (路径, 原因)，截断到 MAX_FAILURES=1000
    pub failures: Vec<(std::path::PathBuf, String)>,
    pub truncated_failures: u64,
    /// 对端设备名
    pub peer_device: String,
}

/// 帧最大长度（10 MiB），防止恶意超大帧导致 OOM
const MAX_FRAME_LEN: u32 = 10 * 1024 * 1024;

/// 写一帧：4 字节大端长度 + JSON
pub async fn write_frame<W>(w: &mut W, msg: &TransferMessage) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    let json = serde_json::to_vec(msg)?;
    let len = json.len() as u32;
    if len > MAX_FRAME_LEN {
        return Err(TransferError::Protocol(format!(
            "帧长度 {} 超过上限 {}",
            len, MAX_FRAME_LEN
        )));
    }
    w.write_all(&len.to_be_bytes()).await?;
    w.write_all(&json).await?;
    w.flush().await?;
    Ok(())
}

/// 读一帧：先读 4 字节长度，再读对应字节并反序列化
pub async fn read_frame<R>(r: &mut R) -> Result<TransferMessage>
where
    R: AsyncRead + Unpin,
{
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf);
    if len == 0 {
        return Err(TransferError::Protocol("帧长度为 0".to_string()));
    }
    if len > MAX_FRAME_LEN {
        return Err(TransferError::Protocol(format!(
            "帧长度 {} 超过上限 {}",
            len, MAX_FRAME_LEN
        )));
    }
    let mut buf = vec![0u8; len as usize];
    r.read_exact(&mut buf).await?;
    let msg: TransferMessage = serde_json::from_slice(&buf)?;
    Ok(msg)
}

/// 计算文件 xxh3 哈希，返回 "xxh3:<hex>" 格式字符串。
/// 流式 8KB 缓冲，避免大文件 OOM。
pub fn compute_file_hash(path: &Path) -> Result<String> {
    use std::io::Read;
    let f = std::fs::File::open(path)?;
    let mut reader = std::io::BufReader::with_capacity(8192, f);
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("xxh3:{:x}", hasher.digest()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_serde_roundtrip() {
        let cases = vec![
            TransferMessage::Hello {
                device_name: "A".into(),
                protocol_version: 1,
            },
            TransferMessage::Ready {
                accept: true,
                save_dir: "/tmp".into(),
                device_name: "B".into(),
            },
            TransferMessage::FileMeta(FileMeta {
                name: "x.txt".into(),
                size: 10,
                hash: "xxh3:abc".into(),
            }),
            TransferMessage::Accept { offset: 0 },
            TransferMessage::Done {
                success: true,
                hash_ok: true,
                msg: "".into(),
            },
            TransferMessage::Bye,
        ];
        for m in cases {
            let json = serde_json::to_string(&m).unwrap();
            let back: TransferMessage = serde_json::from_str(&json).unwrap();
            // 比较序列化结果（枚举不含 PartialEq derive，用 JSON 字符串对比）
            let back_json = serde_json::to_string(&back).unwrap();
            assert_eq!(json, back_json);
        }
    }

    #[tokio::test]
    async fn frame_roundtrip() {
        let msg = TransferMessage::Hello {
            device_name: "tester".into(),
            protocol_version: 1,
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &msg).await.unwrap();
        let mut cursor = std::io::Cursor::new(buf);
        let back = read_frame(&mut cursor).await.unwrap();
        let a = serde_json::to_string(&msg).unwrap();
        let b = serde_json::to_string(&back).unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn hash_consistency() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_hash_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&tmp, b"hello world").unwrap();
        let h1 = compute_file_hash(&tmp).unwrap();
        let h2 = compute_file_hash(&tmp).unwrap();
        assert_eq!(h1, h2);
        assert!(h1.starts_with("xxh3:"));
        let _ = std::fs::remove_file(&tmp);
    }
}
