// 传输协议：信令枚举 + 帧编解码 + 文件哈希
//
// 协议设计（v2）：
// - 所有信令为 JSON，前加 4 字节大端长度前缀（length-prefixed framing）
// - 文件字节流紧跟在 Accept 信令之后，不带帧头，长度由 FileMeta.size 决定
// - 信令用 `#[serde(tag = "type")]` 内部标签，便于扩展
// - v2 支持分块传输与断点续传
//
// 信令流（v2 分块模式）：
//   发送方 → 接收方: Hello, FileMeta, Chunk, Chunk, ..., Bye
//   接收方 → 发送方: Ready, Accept(offset), ChunkAck, ..., Done
//
// 信令流（v1 兼容 / 小文件回退）：
//   发送方 → 接收方: Hello, FileMeta, Bye
//   接收方 → 发送方: Ready, Accept(offset=0), Done

use std::path::Path;
use std::time::Duration;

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

/// 分块大小：4 MiB，平衡网络效率与重传开销
pub const CHUNK_SIZE: u64 = 4 * 1024 * 1024;

/// 启用分块传输的文件大小阈值：低于此值直接整文件传输，无需分块开销
pub const CHUNK_THRESHOLD: u64 = 16 * 1024 * 1024;

/// 所有信令的统一枚举。`type` 字段做内部标签，序列化后形如 `{"type":"hello",...}`。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum TransferMessage {
    /// 发送方 → 接收方：握手，声明本机身份与协议版本
    #[serde(rename = "hello")]
    Hello {
        device_name: String,
        protocol_version: u16,
        #[serde(default)]
        auth_token: Option<String>,
    },
    /// 接收方 → 发送方：握手应答，告知是否接受与保存目录
    /// protocol_version 用于发送方判断对端支持的协议特性（如分块模式）
    #[serde(rename = "ready")]
    Ready {
        accept: bool,
        save_dir: String,
        device_name: String,
        #[serde(default)]
        protocol_version: u16,
    },
    /// 发送方 → 接收方：文件元数据（含 xxh3 哈希用于校验）
    #[serde(rename = "file_meta")]
    FileMeta(FileMeta),
    /// 接收方 → 发送方：确认接收，offset 为续传偏移
    /// v1 恒为 0；v2 分块模式下为已接收的字节偏移量
    #[serde(rename = "accept")]
    Accept { offset: u64 },
    /// 发送方 → 接收方：分块数据（仅 v2 分块模式使用）
    /// chunk_index 从 0 开始，data 为 base64 编码的块数据
    #[serde(rename = "chunk")]
    Chunk {
        index: u64,
        offset: u64,
        size: u32,
        hash: String,
    },
    /// 接收方 → 发送方：分块确认（仅 v2 分块模式使用）
    #[serde(rename = "chunk_ack")]
    ChunkAck {
        index: u64,
        ok: bool,
        hash_ok: bool,
    },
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
    /// 分块数量（v2 分块模式；v1 或小文件为 0 表示不分块）
    #[serde(default)]
    pub chunk_count: u64,
}

impl FileMeta {
    /// 根据文件大小和协议版本计算分块数
    /// 返回 0 表示不分块（小文件或 v1 协议）
    pub fn calc_chunk_count(file_size: u64, use_chunks: bool) -> u64 {
        if !use_chunks || file_size < CHUNK_THRESHOLD {
            return 0;
        }
        // G15: 使用 checked_add 防止 file_size 接近 u64::MAX 时溢出
        file_size
            .checked_add(CHUNK_SIZE - 1)
            .map(|s| s / CHUNK_SIZE)
            .unwrap_or(u64::MAX)
    }
}

/// 传输统计：发送/接收任务结束后通过 channel 回传主线程
#[derive(Debug, Clone, Default)]
#[allow(dead_code)]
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

/// 带超时的帧读取：防止恶意对端建立连接后不发数据导致永久阻塞
pub async fn read_frame_timeout<R>(r: &mut R, timeout: Duration) -> Result<TransferMessage>
where
    R: AsyncRead + Unpin,
{
    tokio::time::timeout(timeout, read_frame(r))
        .await
        .map_err(|_| TransferError::Timeout)?
}

/// 计算文件 xxh3 哈希，返回 "xxh3:<hex>" 格式字符串。
/// 流式 8KB 缓冲，避免大文件 OOM。
///
/// 注：传输层已改为逐分块哈希校验，发送/接收端不再预读整文件哈希，
/// 此函数目前仅用于单元测试，保留作通用工具。
#[allow(dead_code)]

/// 安全提示：xxh3 是非加密哈希，仅用于意外损坏检测，不防恶意篡改。
/// 在无认证的场景下，攻击者可构造相同哈希的不同数据。
pub fn compute_file_hash(path: &Path) -> Result<String> {
    use std::io::Read;
    let f = std::fs::File::open(path)?;
    let mut reader = std::io::BufReader::with_capacity(256 * 1024, f);
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    let mut buf = [0u8; 256 * 1024];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("xxh3:{:x}", hasher.digest()))
}

/// 计算字节切片的 xxh3 哈希，返回 "xxh3:<hex>" 格式字符串
pub fn compute_chunk_hash(data: &[u8]) -> String {
    let hash = xxhash_rust::xxh3::xxh3_64(data);
    format!("xxh3:{:x}", hash)
}

/// 计算文件指定范围 [offset, offset+len) 的 xxh3 哈希
#[allow(dead_code)]
pub fn compute_range_hash(path: &Path, offset: u64, len: u64) -> Result<String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = std::fs::File::open(path)?;
    f.seek(SeekFrom::Start(offset))?;
    let mut reader = std::io::BufReader::with_capacity(CHUNK_SIZE as usize, f);
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    let mut remaining = len;
    let mut buf = vec![0u8; (CHUNK_SIZE as usize).min(1024 * 1024)];
    while remaining > 0 {
        let to_read = remaining.min(buf.len() as u64) as usize;
        let n = reader.read(&mut buf[..to_read])?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        remaining -= n as u64;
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
                auth_token: Some("secret".into()),
            },
            TransferMessage::Ready {
                accept: true,
                save_dir: "/tmp".into(),
                device_name: "B".into(),
                protocol_version: 2,
            },
            TransferMessage::FileMeta(FileMeta {
                name: "x.txt".into(),
                size: 10,
                hash: "xxh3:abc".into(),
                chunk_count: 0,
            }),
            TransferMessage::Accept { offset: 0 },
            TransferMessage::Accept { offset: 4194304 },
            TransferMessage::Chunk {
                index: 0,
                offset: 0,
                size: 1024,
                hash: "xxh3:deadbeef".into(),
            },
            TransferMessage::ChunkAck {
                index: 0,
                ok: true,
                hash_ok: true,
            },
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
            let back_json = serde_json::to_string(&back).unwrap();
            assert_eq!(json, back_json);
        }
    }

    #[tokio::test]
    async fn frame_roundtrip() {
        let msg = TransferMessage::Hello {
            device_name: "tester".into(),
            protocol_version: 2,
            auth_token: Some("secret".into()),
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

    #[test]
    fn chunk_count_calc() {
        assert_eq!(FileMeta::calc_chunk_count(1024, true), 0);
        assert_eq!(FileMeta::calc_chunk_count(15 * 1024 * 1024, true), 0);
        assert_eq!(FileMeta::calc_chunk_count(16 * 1024 * 1024, true), 4);
        assert_eq!(FileMeta::calc_chunk_count(17 * 1024 * 1024, true), 5);
        assert_eq!(FileMeta::calc_chunk_count(100 * 1024 * 1024 * 1024, true), 25600);
        assert_eq!(FileMeta::calc_chunk_count(100 * 1024 * 1024 * 1024, false), 0);
    }
}
