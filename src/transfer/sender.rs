// 发送方逻辑：连接目标设备，逐个发送文件
//
// 在独立线程中运行 tokio runtime，执行：
//   TCP connect → Hello/Ready 握手 → 对每个文件 FileMeta/Accept/字节流/Done → Bye
// 进度通过 progress_tx 推送，最终统计通过 result_tx 回传。

use std::path::PathBuf;
use std::thread;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::discovery::DiscoveredDevice;
use super::error::{Result, TransferError};
use super::protocol::{compute_file_hash, read_frame, write_frame, FileMeta, TransferDirection, TransferMessage, TransferStats};
use super::TransferProgress;
use crate::sync_engine::SyncCancel;

/// 启动发送任务：在独立线程中运行，立即返回。
/// `files` 为待发送文件路径列表。进度通过 progress_tx 推送，统计通过 result_tx 回传。
pub fn start_send(
    target: DiscoveredDevice,
    files: Vec<PathBuf>,
    progress_tx: crossbeam_channel::Sender<TransferProgress>,
    result_tx: crossbeam_channel::Sender<TransferStats>,
    cancel: SyncCancel,
) {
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
                let stats = run_send(target, files, &progress_tx, &cancel).await;
                let _ = result_tx.send(stats);
            });
        })
        .ok();
}

async fn run_send(
    target: DiscoveredDevice,
    files: Vec<PathBuf>,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
) -> TransferStats {
    let mut stats = TransferStats {
        direction: TransferDirection::Send,
        peer_device: target.name.clone(),
        ..Default::default()
    };

    // 1. 连接
    let addr = format!("{}:{}", target.address, target.port);
    let stream = match TcpStream::connect(&addr).await {
        Ok(s) => s,
        Err(e) => {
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
    };
    crate::logger::push_log("INFO", &format!("已连接到 {}", target.name));
    let (mut reader, mut writer) = stream.into_split();

    // 2. 握手
    if let Err(e) = write_frame(&mut writer, &TransferMessage::Hello {
        device_name: "self".to_string(),
        protocol_version: super::discovery::PROTOCOL_VERSION,
    }).await {
        crate::logger::push_log("ERROR", &format!("发送 Hello 失败: {e}"));
        stats.files_failed = files.len() as u64;
        return stats;
    }
    let ready = match read_frame(&mut reader).await {
        Ok(m) => m,
        Err(e) => {
            crate::logger::push_log("ERROR", &format!("读取 Ready 失败: {e}"));
            stats.files_failed = files.len() as u64;
            return stats;
        }
    };
    match ready {
        TransferMessage::Ready { accept, device_name, .. } => {
            if !accept {
                crate::logger::push_log("WARN", &format!("对端 {} 拒绝接收", device_name));
                stats.files_failed = files.len() as u64;
                stats.failures = files
                    .iter()
                    .map(|p| (p.clone(), "对端拒绝".to_string()))
                    .collect();
                stats.truncated_failures = stats.failures.len().saturating_sub(1000) as u64;
                stats.failures.truncate(1000);
                return stats;
            }
        }
        _ => {
            crate::logger::push_log("ERROR", "期望 Ready 信令");
            stats.files_failed = files.len() as u64;
            return stats;
        }
    }

    // 3. 逐个文件发送
    let total = files.len() as u64;
    for (idx, path) in files.iter().enumerate() {
        if cancel.is_cancelled() {
            stats.cancelled = true;
            break;
        }
        match send_one_file(&mut reader, &mut writer, path, idx as u64, total, progress_tx, cancel).await {
            Ok(()) => {
                stats.files_sent += 1;
                // 累加已发送字节（用文件实际大小，元数据已由 send_one_file 内部读取）
                if let Ok(m) = std::fs::metadata(path) {
                    stats.bytes_transferred += m.len();
                }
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

    // 4. 发 Bye
    let _ = write_frame(&mut writer, &TransferMessage::Bye).await;
    let _ = writer.shutdown().await;

    stats
}

/// 发送单个文件：计算哈希 → FileMeta → 读 Accept → 流式发送字节 → 读 Done
async fn send_one_file(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    path: &PathBuf,
    idx: u64,
    total: u64,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
) -> Result<()> {
    let meta = {
        let path_clone = path.clone();
        tokio::task::spawn_blocking(move || -> Result<FileMeta> {
            let size = std::fs::metadata(&path_clone)?.len();
            let hash = compute_file_hash(&path_clone)?;
            let name = path_clone
                .file_name()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_else(|| "file".to_string());
            Ok(FileMeta { name, size, hash })
        })
        .await
        .map_err(|e| TransferError::Protocol(format!("元数据任务失败: {e}")))?
        .map_err(|e| TransferError::Protocol(format!("读取文件元数据失败: {e}")))?
    };

    // 发 FileMeta
    write_frame(writer, &TransferMessage::FileMeta(meta.clone())).await?;

    // 读 Accept
    let accept = read_frame(reader).await?;
    match accept {
        TransferMessage::Accept { offset: _ } => {}
        _ => return Err(TransferError::Protocol("期望 Accept 信令".to_string())),
    }

    // 流式发送文件字节
    let mut file = tokio::fs::File::open(path).await?;
    let mut buf = [0u8; 8192];
    let mut processed: u64 = 0;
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
        let _ = progress_tx.try_send(TransferProgress {
            current_file: meta.name.clone(),
            processed_bytes: processed,
            total_bytes: meta.size,
            files_done: idx,
            files_total: total,
            direction: TransferDirection::Send,
        });
    }
    writer.flush().await?;

    // 读 Done
    let done = read_frame(reader).await?;
    match done {
        TransferMessage::Done { success, hash_ok, msg } => {
            if success && hash_ok {
                Ok(())
            } else {
                Err(TransferError::Protocol(format!("对端校验失败: {msg}")))
            }
        }
        _ => Err(TransferError::Protocol("期望 Done 信令".to_string())),
    }
}
