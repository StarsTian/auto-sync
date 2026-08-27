// 发送方逻辑：连接目标设备，逐个发送文件
//
// 在独立线程中运行 tokio runtime，执行：
//   TCP connect → Hello/Ready 握手 → 对每个文件 FileMeta/Accept/字节流或分块/Done → Bye
// v2 协议支持分块传输与断点续传：
//   - 大文件（≥16MB）自动启用分块模式，每块 4MB，逐块确认
//   - 接收方在 Accept 中返回已接收偏移，发送方跳过已传部分（断点续传）
//   - 小文件或 v1 对端回退到整文件流式传输

use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::discovery::DiscoveredDevice;
use super::error::{Result, TransferError};
use super::protocol::{
    compute_chunk_hash, read_frame_timeout, write_frame, FileMeta,
    TransferDirection, TransferMessage, TransferStats, CHUNK_SIZE,
};
use super::TransferProgress;
use crate::sync_engine::SyncCancel;

const SEND_BUF_SIZE: usize = 1024 * 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(200);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CHUNK_RETRIES: u32 = 3;
/// 分块流水线窗口：一次性发送该数量的分块再统一读取 ACK，
/// 用"在途未确认"窗口掩盖网络 RTT，将吞吐从 chunk_size/RTT 提升到 window*chunk_size/RTT。
const PIPELINE_WINDOW: usize = 4;
/// 握手阶段读超时（秒）
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
/// 传输阶段读超时（秒）：等待 Accept/ChunkAck/Done
// M11：从 120s 降至 15s，配合循环边界 cancel 检查，取消延迟从 2 分钟降到 15 秒
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(15);

/// 设置 TCP keepalive（公开接口，供 netbird 模块复用）
/// 仅 unix 平台生效，Windows 为空操作
#[cfg(unix)]
pub fn set_tcp_keepalive(stream: &TcpStream) {
    use std::os::unix::io::AsRawFd;
    use libc::{setsockopt, IPPROTO_TCP, SOL_SOCKET, SO_KEEPALIVE};
    // macOS 使用 TCP_KEEPALIVE，Linux/其他 unix 使用 TCP_KEEPIDLE（语义相同）
    #[cfg(target_os = "macos")]
    use libc::TCP_KEEPALIVE;
    #[cfg(not(target_os = "macos"))]
    use libc::TCP_KEEPIDLE as TCP_KEEPALIVE;
    let fd = stream.as_raw_fd();
    let on: libc::c_int = 1;
    unsafe {
        setsockopt(
            fd,
            SOL_SOCKET,
            SO_KEEPALIVE,
            &on as *const _ as *const _,
            std::mem::size_of::<libc::c_int>() as _,
        );
        let idle: libc::c_int = 30;
        setsockopt(
            fd,
            IPPROTO_TCP,
            TCP_KEEPALIVE,
            &idle as *const _ as *const _,
            std::mem::size_of::<libc::c_int>() as _,
        );
    }
}

#[cfg(not(unix))]
pub fn set_tcp_keepalive(_stream: &TcpStream) {}

pub fn start_send(
    target: DiscoveredDevice,
    files: Vec<PathBuf>,
    progress_tx: crossbeam_channel::Sender<TransferProgress>,
    result_tx: crossbeam_channel::Sender<TransferStats>,
    cancel: SyncCancel,
    local_device_name: String,
) {
    // 预留副本，用于线程 spawn 失败时上报错误
    let err_target_name = target.name.clone();
    let err_files = files.clone();
    let err_result_tx = result_tx.clone();
    thread::Builder::new()
        .name("transfer-sender".to_string())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    crate::logger::push_log("ERROR", &format!("创建发送 runtime 失败: {e}"));
                    let _ = result_tx.send(TransferStats {
                        direction: TransferDirection::Send,
                        peer_device: target.name.clone(),
                        files_failed: files.len() as u64,
                        failures: files
                            .iter()
                            .map(|p| (p.clone(), format!("runtime 失败: {e}")))
                            .collect(),
                        ..Default::default()
                    });
                    return;
                }
            };
            rt.block_on(async move {
                let stats = run_send(target, files, &progress_tx, &cancel, local_device_name).await;
                let _ = result_tx.send(stats);
            });
        })
        .map_err(|e| {
            crate::logger::push_log("ERROR", &format!("启动发送线程失败: {e}"));
            let _ = err_result_tx.send(TransferStats {
                direction: TransferDirection::Send,
                peer_device: err_target_name,
                files_failed: err_files.len() as u64,
                failures: err_files
                    .iter()
                    .map(|p| (p.clone(), format!("启动发送线程失败: {e}")))
                    .collect(),
                ..Default::default()
            });
        })
        .ok();
}

async fn run_send(
    target: DiscoveredDevice,
    files: Vec<PathBuf>,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
    local_device_name: String,
) -> TransferStats {
    let mut stats = TransferStats {
        direction: TransferDirection::Send,
        peer_device: target.name.clone(),
        ..Default::default()
    };

    let addr = format!("{}:{}", target.address, target.port);
    let stream = match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            crate::logger::push_log("ERROR", &format!("连接 {} 失败: {e}", addr));
            stats.files_failed = files.len() as u64;
            stats.failures = files
                .iter()
                .map(|p| (p.clone(), format!("连接失败: {e}")))
                .collect();
            stats.truncated_failures = stats.failures.len().saturating_sub(1000) as u64;
            stats.failures.truncate(1000);
            return stats;
        }
        Err(_) => {
            crate::logger::push_log(
                "ERROR",
                &format!("连接 {} 超时（{}秒）", addr, CONNECT_TIMEOUT.as_secs()),
            );
            stats.files_failed = files.len() as u64;
            stats.failures = files
                .iter()
                .map(|p| {
                    (
                        p.clone(),
                        format!("连接超时（{}秒）", CONNECT_TIMEOUT.as_secs()),
                    )
                })
                .collect();
            stats.truncated_failures = stats.failures.len().saturating_sub(1000) as u64;
            stats.failures.truncate(1000);
            return stats;
        }
    };
    let _ = stream.set_nodelay(true);
    set_tcp_keepalive(&stream);
    crate::logger::push_log("INFO", &format!("已连接到 {}", target.name));
    let (mut reader, mut writer) = stream.into_split();

    let protocol_version = super::discovery::PROTOCOL_VERSION;
    if let Err(e) = write_frame(
        &mut writer,
        &TransferMessage::Hello {
            device_name: local_device_name,
            protocol_version,
            auth_token: Some(target.auth_token.clone()),
        },
    )
    .await
    {
        crate::logger::push_log("ERROR", &format!("发送 Hello 失败: {e}"));
        stats.files_failed = files.len() as u64;
        return stats;
    }
    let (peer_accept, peer_version) = match read_frame_timeout(&mut reader, HANDSHAKE_TIMEOUT).await {
        Ok(TransferMessage::Ready {
            accept,
            protocol_version: peer_ver,
            ..
        }) => (accept, peer_ver),
        Ok(_) => {
            crate::logger::push_log("ERROR", "期望 Ready 信令");
            stats.files_failed = files.len() as u64;
            return stats;
        }
        Err(e) => {
            crate::logger::push_log("ERROR", &format!("读取 Ready 失败: {e}"));
            stats.files_failed = files.len() as u64;
            return stats;
        }
    };
    if !peer_accept {
        crate::logger::push_log("WARN", "对端拒绝接收");
        stats.files_failed = files.len() as u64;
        stats.failures = files
            .iter()
            .map(|p| (p.clone(), "对端拒绝".to_string()))
            .collect();
        stats.truncated_failures = stats.failures.len().saturating_sub(1000) as u64;
        stats.failures.truncate(1000);
        return stats;
    }

    let use_chunks = peer_version >= 2;

    let total = files.len() as u64;
    for (idx, path) in files.iter().enumerate() {
        if cancel.is_cancelled() {
            stats.cancelled = true;
            break;
        }
        match send_one_file(
            &mut reader,
            &mut writer,
            path,
            idx as u64,
            total,
            progress_tx,
            cancel,
            use_chunks,
        )
        .await
        {
            Ok(bytes_sent) => {
                stats.files_sent += 1;
                stats.bytes_transferred += bytes_sent;
                crate::logger::push_log("INFO", &format!("已发送: {}", path.display()));
            }
            Err(e) => {
                stats.files_failed += 1;
                crate::sync_engine::push_failure_bounded(
                    &mut stats.failures,
                    &mut stats.truncated_failures,
                    path.clone(),
                    e.to_string(),
                );
                crate::logger::push_log("WARN", &format!("发送失败 {}: {e}", path.display()));
            }
        }
    }

    let _ = write_frame(&mut writer, &TransferMessage::Bye).await;
    let _ = writer.shutdown().await;

    stats
}

/// 发送单个文件，返回实际发送的字节数
#[allow(clippy::too_many_arguments)]
async fn send_one_file(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    path: &PathBuf,
    idx: u64,
    total: u64,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
    use_chunks: bool,
) -> Result<u64> {
    // P2: 去掉发送端的"整文件哈希预读"。原先此处先对整个文件做一次 compute_file_hash 用于
    // FileMeta.hash，随后分块发送时又完整读一遍文件，导致本地磁盘被读两遍（大文件尤为明显）。
    // 分块传输中每个分块都带独立哈希并由接收端逐块校验，整体文件哈希校验是冗余的，
    // 因此不再预读整文件哈希：FileMeta.hash 置空，完整性由接收端的分块哈希保证。
    let meta = {
        let path_clone = path.clone();
        tokio::task::spawn_blocking(move || -> Result<FileMeta> {
            let size = std::fs::metadata(&path_clone)?.len();
            let name = path_clone
                .file_name()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_else(|| "file".to_string());
            let chunk_count = FileMeta::calc_chunk_count(size, use_chunks);
            Ok(FileMeta {
                name,
                size,
                hash: String::new(),
                chunk_count,
            })
        })
        .await
        .map_err(|e| TransferError::Protocol(format!("元数据任务失败: {e}")))?
        .map_err(|e| TransferError::Protocol(format!("读取文件元数据失败: {e}")))?
    };

    write_frame(writer, &TransferMessage::FileMeta(meta.clone())).await?;

    let accept = read_frame_timeout(reader, TRANSFER_TIMEOUT).await?;
    let resume_offset = match accept {
        TransferMessage::Accept { offset } => offset,
        // M8：接收方可能在空间不足/校验失败时直接返回 Done 而非 Accept，
        // 此时应提取 Done 中的错误信息，而非报误导性的"期望 Accept 信令"
        TransferMessage::Done { success: false, msg, .. } => {
            return Err(TransferError::Protocol(if msg.is_empty() {
                "接收方拒绝传输（未发送 Accept）".to_string()
            } else {
                msg
            }));
        }
        _ => return Err(TransferError::Protocol("期望 Accept 信令".to_string())),
    };

    // 校验续传偏移不超过文件大小，防止恶意/异常对端返回超大 offset 导致 seek 越界
    if resume_offset > meta.size {
        return Err(TransferError::Protocol(format!(
            "续传偏移 {} 超过文件大小 {}",
            resume_offset, meta.size
        )));
    }

    if resume_offset > 0 {
        crate::logger::push_log(
            "INFO",
            &format!(
                "断点续传: {} 从 {} 跳过已传 {}",
                meta.name,
                resume_offset,
                resume_offset
            ),
        );
    }

    if meta.chunk_count > 0 {
        send_file_chunked(
            reader,
            writer,
            path,
            &meta,
            idx,
            total,
            progress_tx,
            cancel,
            resume_offset,
        )
        .await
    } else {
        send_file_stream(
            reader,
            writer,
            path,
            &meta,
            idx,
            total,
            progress_tx,
            cancel,
            resume_offset,
        )
        .await
    }
}

/// 分块模式发送文件：逐块读取 → 发送 Chunk 信令 + 原始字节 → 等待 ChunkAck
#[allow(clippy::too_many_arguments)]
async fn send_file_chunked(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    path: &PathBuf,
    meta: &FileMeta,
    idx: u64,
    total: u64,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
    resume_offset: u64,
) -> Result<u64> {
    let start_chunk = (resume_offset / CHUNK_SIZE) as usize;
    // H4: seek 到块对齐位置 start_chunk * CHUNK_SIZE，而非 resume_offset
    // resume_offset 可能非块对齐，若直接 seek 会导致发送的数据与接收方期望的分块哈希不匹配
    // M8: 溢出时返回错误而非静默 seek 到 EOF（会导致空传输被误报成功）
    let seek_pos = (start_chunk as u64)
        .checked_mul(CHUNK_SIZE)
        .ok_or_else(|| TransferError::Protocol(format!("seek 位置计算溢出: {} * {}", start_chunk, CHUNK_SIZE)))?;
    let mut file = tokio::fs::File::open(path).await?;
    file.seek(std::io::SeekFrom::Start(seek_pos)).await?;

    let mut buf = vec![0u8; CHUNK_SIZE as usize];
    let mut processed: u64 = seek_pos;
    let mut bytes_sent: u64 = 0;
    let mut last_progress = Instant::now();

    // P1: 分块流水线 —— 一次性发送一个小窗口（PIPELINE_WINDOW 个）分块，再统一读取本轮窗口的
    // 全部 ACK，用"在途未确认"窗口掩盖网络 RTT。相比原先停等式（发 1 块等 1 个 ACK），
    // 吞吐从 chunk_size/RTT 提升到 window*chunk_size/RTT，是跨网络传输的主要优化点。
    // 接收端按到达顺序逐块写入并各自回 ACK（completed_chunks 集合天然支持乱序），因此本端
    // 无需等待单个 ACK 即可继续发送后续分块。
    struct InFlight {
        index: usize,
        offset: u64,
        len: usize,
        hash: String,
    }
    let mut next_idx = start_chunk;
    let total_chunks = meta.chunk_count as usize;
    let mut inflight: Vec<InFlight> = Vec::with_capacity(PIPELINE_WINDOW);

    while next_idx < total_chunks || !inflight.is_empty() {
        if cancel.is_cancelled() {
            return Err(TransferError::Protocol("发送已取消".to_string()));
        }

        // 1) 填满窗口：连续发送多个分块（frame + data），窗口末尾才 flush 一次
        while inflight.len() < PIPELINE_WINDOW && next_idx < total_chunks {
            let chunk_idx = next_idx;
            let chunk_offset = chunk_idx as u64 * CHUNK_SIZE;
            let chunk_len = ((meta.size - chunk_offset).min(CHUNK_SIZE)) as usize;

            // G18: 循环读取填满分块缓冲区，防止 read 返回不完整数据导致空洞
            let mut total_read = 0usize;
            while total_read < chunk_len {
                let n = file.read(&mut buf[total_read..chunk_len]).await?;
                if n == 0 {
                    break;
                }
                total_read += n;
            }
            if total_read == 0 {
                // 源文件在传输中被截断：停止发送剩余分块，由对端整体哈希校验失败报错
                break;
            }
            let chunk_data = &buf[..total_read];
            let chunk_hash = compute_chunk_hash(chunk_data);

            write_frame(
                writer,
                &TransferMessage::Chunk {
                    index: chunk_idx as u64,
                    offset: chunk_offset,
                    size: total_read as u32,
                    hash: chunk_hash.clone(),
                },
            )
            .await?;
            writer.write_all(chunk_data).await?;
            inflight.push(InFlight {
                index: chunk_idx,
                offset: chunk_offset,
                len: total_read,
                hash: chunk_hash,
            });
            bytes_sent += total_read as u64;
            next_idx += 1;
        }
        if inflight.is_empty() {
            break;
        }
        writer.flush().await?;

        // 2) 读取本轮窗口的全部 ACK（按发送顺序，依次对应 inflight[0..]）
        let mut need_resend: Vec<usize> = Vec::new();
        for (slot, ci) in inflight.iter().enumerate() {
            let ack = read_frame_timeout(reader, TRANSFER_TIMEOUT).await?;
            match ack {
                TransferMessage::ChunkAck { index, ok, hash_ok } => {
                    let expected = ci.index as u64;
                    if index != expected {
                        return Err(TransferError::Protocol(format!(
                            "分块 ACK 序号不匹配: 期望 {} 收到 {}",
                            expected, index
                        )));
                    }
                    if ok && hash_ok {
                        // 成功，稍后统一计入 processed
                    } else if !hash_ok {
                        need_resend.push(slot);
                    } else {
                        return Err(TransferError::Protocol(format!(
                            "分块 {} 被对端拒绝",
                            index
                        )));
                    }
                }
                _ => {
                    return Err(TransferError::Protocol(
                        "期望 ChunkAck 信令".to_string(),
                    ));
                }
            }
        }

        // 3) 处理哈希校验失败的分块：此时对端已发完本轮所有 ACK，逐块重发并读取其单独的 ACK
        for &slot in &need_resend {
            let ci = &inflight[slot];
            let mut retries = 0u32;
            loop {
                if cancel.is_cancelled() {
                    return Err(TransferError::Protocol("发送已取消".to_string()));
                }
                // 从源文件重新读取该分块数据
                file.seek(std::io::SeekFrom::Start(ci.offset)).await?;
                let mut got = 0usize;
                while got < ci.len {
                    let n = file.read(&mut buf[got..ci.len]).await?;
                    if n == 0 {
                        break;
                    }
                    got += n;
                }
                let chunk_data = &buf[..ci.len];
                write_frame(
                    writer,
                    &TransferMessage::Chunk {
                        index: ci.index as u64,
                        offset: ci.offset,
                        size: ci.len as u32,
                        hash: ci.hash.clone(),
                    },
                )
                .await?;
                writer.write_all(chunk_data).await?;
                writer.flush().await?;

                let ack = read_frame_timeout(reader, TRANSFER_TIMEOUT).await?;
                match ack {
                    TransferMessage::ChunkAck { index, ok, hash_ok } => {
                        if index != ci.index as u64 {
                            return Err(TransferError::Protocol(format!(
                                "重传分块 ACK 序号不匹配: 期望 {} 收到 {}",
                                ci.index, index
                            )));
                        }
                        if ok && hash_ok {
                            break;
                        }
                        if !hash_ok {
                            retries += 1;
                            if retries >= MAX_CHUNK_RETRIES {
                                return Err(TransferError::Protocol(format!(
                                    "分块 {} 哈希校验失败，重试 {} 次后放弃",
                                    ci.index, MAX_CHUNK_RETRIES
                                )));
                            }
                            crate::logger::push_log(
                                "WARN",
                                &format!(
                                    "分块 {} 哈希校验失败，重试 {}/{}",
                                    ci.index, retries, MAX_CHUNK_RETRIES
                                ),
                            );
                            continue;
                        }
                        return Err(TransferError::Protocol(format!(
                            "分块 {} 被对端拒绝",
                            ci.index
                        )));
                    }
                    _ => {
                        return Err(TransferError::Protocol(
                            "期望 ChunkAck 信令".to_string(),
                        ));
                    }
                }
            }
        }

        // 4) 本轮窗口全部确认完成，计入 processed 并清空在途队列
        for ci in inflight.drain(..) {
            processed += ci.len as u64;
        }

        if last_progress.elapsed() >= PROGRESS_INTERVAL || processed >= meta.size {
            last_progress = Instant::now();
            let _ = progress_tx.try_send(TransferProgress {
                current_file: meta.name.clone(),
                processed_bytes: processed,
                total_bytes: meta.size,
                files_done: idx,
                files_total: total,
                direction: TransferDirection::Send,
            });
        }
    }

    let done = read_frame_timeout(reader, TRANSFER_TIMEOUT).await?;
    match done {
        TransferMessage::Done {
            success,
            hash_ok,
            msg,
        } => {
            if success && hash_ok {
                Ok(bytes_sent)
            } else {
                Err(TransferError::Protocol(format!("对端校验失败: {msg}")))
            }
        }
        _ => Err(TransferError::Protocol("期望 Done 信令".to_string())),
    }
}

/// 整文件流式发送（小文件或 v1 对端回退模式）
#[allow(clippy::too_many_arguments)]
async fn send_file_stream(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    path: &PathBuf,
    meta: &FileMeta,
    idx: u64,
    total: u64,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
    resume_offset: u64,
) -> Result<u64> {
    let mut file = tokio::fs::File::open(path).await?;
    if resume_offset > 0 {
        file.seek(std::io::SeekFrom::Start(resume_offset)).await?;
    }

    let mut buf = vec![0u8; SEND_BUF_SIZE];
    let mut processed: u64 = resume_offset;
    let mut last_progress = Instant::now();
    loop {
        if cancel.is_cancelled() {
            return Err(TransferError::Protocol("发送已取消".to_string()));
        }
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        writer.write_all(&buf[..n]).await?;
        processed += n as u64;
        if last_progress.elapsed() >= PROGRESS_INTERVAL || processed >= meta.size {
            last_progress = Instant::now();
            let _ = progress_tx.try_send(TransferProgress {
                current_file: meta.name.clone(),
                processed_bytes: processed,
                total_bytes: meta.size,
                files_done: idx,
                files_total: total,
                direction: TransferDirection::Send,
            });
        }
    }
    writer.flush().await?;

    let bytes_sent = processed - resume_offset;

    let done = read_frame_timeout(reader, TRANSFER_TIMEOUT).await?;
    match done {
        TransferMessage::Done {
            success,
            hash_ok,
            msg,
        } => {
            if success && hash_ok {
                Ok(bytes_sent)
            } else {
                Err(TransferError::Protocol(format!("对端校验失败: {msg}")))
            }
        }
        _ => Err(TransferError::Protocol("期望 Done 信令".to_string())),
    }
}
