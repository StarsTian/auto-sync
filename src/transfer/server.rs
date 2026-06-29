// 接收方常驻 TCP 服务
//
// 在独立线程中运行 tokio runtime，监听 0.0.0.0:<随机端口>。
// 每个连接 spawn 一个任务，执行握手 → 接收文件循环 → Bye 流程。
// 进度通过 progress_tx 推送，每个连接的统计通过 result_tx 回传。
// ServerHandle drop 时发送停止信号并等待线程退出。

use std::path::PathBuf;
use std::sync::Arc;
use std::thread;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use super::error::{Result, TransferError};
use super::protocol::{compute_file_hash, read_frame, write_frame, FileMeta, TransferDirection, TransferMessage, TransferStats};
use super::TransferProgress;
use crate::sync_engine::SyncCancel;

/// 接收服务句柄：drop 时停止服务
pub struct ServerHandle {
    stop_tx: Option<oneshot::Sender<()>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl ServerHandle {
    pub fn stop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// 启动接收服务：返回实际绑定端口 + 停止句柄。
/// `save_dir` 为接收文件保存目录（自动创建）。
pub fn start_server(
    save_dir: PathBuf,
    progress_tx: crossbeam_channel::Sender<TransferProgress>,
    result_tx: crossbeam_channel::Sender<TransferStats>,
    cancel: SyncCancel,
) -> Result<(u16, ServerHandle)> {
    // 预创建保存目录
    std::fs::create_dir_all(&save_dir).map_err(|e| {
        TransferError::Protocol(format!("创建接收目录失败: {}: {e}", save_dir.display()))
    })?;

    let (port_tx, port_rx) = std::sync::mpsc::channel::<std::result::Result<u16, String>>();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    let save_dir = Arc::new(save_dir);
    let progress_tx = Arc::new(progress_tx);
    let result_tx = Arc::new(result_tx);
    let cancel = Arc::new(cancel);

    let handle = thread::Builder::new()
        .name("transfer-server".to_string())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = port_tx.send(Err(e.to_string()));
                    return;
                }
            };
            rt.block_on(async move {
                let listener = match TcpListener::bind("0.0.0.0:0").await {
                    Ok(l) => l,
                    Err(e) => {
                        let _ = port_tx.send(Err(e.to_string()));
                        return;
                    }
                };
                let port = match listener.local_addr() {
                    Ok(a) => a.port(),
                    Err(e) => {
                        let _ = port_tx.send(Err(e.to_string()));
                        return;
                    }
                };
                if port_tx.send(Ok(port)).is_err() {
                    return;
                }

                loop {
                    if cancel.is_cancelled() {
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = &mut stop_rx => break,
                        accept = listener.accept() => {
                            let (stream, peer) = match accept {
                                Ok((s, p)) => (s, p),
                                Err(_) => continue,
                            };
                            let save_dir = save_dir.clone();
                            let progress_tx = progress_tx.clone();
                            let result_tx = result_tx.clone();
                            let cancel = cancel.clone();
                            tokio::spawn(async move {
                                if let Err(e) = handle_connection(
                                    stream, peer.to_string(), save_dir, progress_tx, result_tx, cancel,
                                ).await {
                                    crate::logger::push_log("ERROR", &format!("接收连接处理失败: {e}"));
                                }
                            });
                        }
                    }
                }
            });
        })
        .map_err(|e| TransferError::Protocol(format!("启动接收服务线程失败: {e}")))?;

    let port = port_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .map_err(|_| TransferError::Protocol("接收服务启动超时（10秒）".to_string()))?
        .map_err(TransferError::Protocol)?;

    Ok((port, ServerHandle {
        stop_tx: Some(stop_tx),
        handle: Some(handle),
    }))
}

/// 处理单个连接：握手 → 文件接收循环 → Bye
async fn handle_connection(
    stream: tokio::net::TcpStream,
    peer: String,
    save_dir: Arc<PathBuf>,
    progress_tx: Arc<crossbeam_channel::Sender<TransferProgress>>,
    result_tx: Arc<crossbeam_channel::Sender<TransferStats>>,
    cancel: Arc<SyncCancel>,
) -> Result<()> {
    let (mut reader, mut writer) = stream.into_split();

    // 1. 握手：读 Hello，校验版本，回 Ready
    let hello = read_frame(&mut reader).await?;
    let (peer_device, peer_version) = match hello {
        TransferMessage::Hello {
            device_name,
            protocol_version,
        } => (device_name, protocol_version),
        _ => return Err(TransferError::Protocol("期望 Hello 信令".to_string())),
    };
    if peer_version != super::discovery::PROTOCOL_VERSION {
        let msg = format!("协议版本不兼容: 本机 {}, 对端 {}", super::discovery::PROTOCOL_VERSION, peer_version);
        let _ = write_frame(&mut writer, &TransferMessage::Ready {
            accept: false,
            save_dir: String::new(),
            device_name: String::new(),
        }).await;
        return Err(TransferError::Protocol(msg));
    }
    write_frame(&mut writer, &TransferMessage::Ready {
        accept: true,
        save_dir: save_dir.display().to_string(),
        device_name: "self".to_string(),
    }).await?;

    let mut stats = TransferStats {
        direction: TransferDirection::Receive,
        peer_device: peer_device.clone(),
        ..Default::default()
    };

    // 2. 文件接收循环
    loop {
        if cancel.is_cancelled() {
            stats.cancelled = true;
            break;
        }
        let msg = match read_frame(&mut reader).await {
            Ok(m) => m,
            Err(TransferError::Io(_)) => break, // 连接断开
            Err(e) => {
                crate::logger::push_log("ERROR", &format!("接收信令失败: {e}"));
                break;
            }
        };
        match msg {
            TransferMessage::FileMeta(meta) => {
                let r = receive_one_file(&mut reader, &mut writer, &meta, &save_dir, &progress_tx, &cancel).await;
                let (success, hash_ok, msg) = match &r {
                    Ok(()) => (true, true, String::new()),
                    Err(TransferError::HashMismatch { expected, actual }) => {
                        (false, false, format!("哈希不匹配: {} vs {}", expected, actual))
                    }
                    Err(e) => (false, false, e.to_string()),
                };
                if success {
                    stats.files_received += 1;
                    stats.bytes_transferred += meta.size;
                } else {
                    stats.files_failed += 1;
                    crate::sync_engine::push_failure_bounded(
                        &mut stats.failures,
                        &mut stats.truncated_failures,
                        save_dir.join(&meta.name),
                        msg.clone(),
                    );
                }
                let _ = write_frame(&mut writer, &TransferMessage::Done {
                    success,
                    hash_ok,
                    msg,
                }).await;
            }
            TransferMessage::Bye => break,
            other => {
                crate::logger::push_log("WARN", &format!("接收阶段收到意外信令: {:?}", other));
                break;
            }
        }
    }

    let _ = result_tx.send(stats);
    let _ = peer; // peer 地址暂未用于 UI
    Ok(())
}

/// 接收单个文件：回 Accept → 读 size 字节 → 校验哈希
async fn receive_one_file(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    meta: &FileMeta,
    save_dir: &std::path::Path,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
) -> Result<()> {
    // 安全文件名：只取 basename，防止路径穿越
    let safe_name = std::path::Path::new(&meta.name)
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "received".to_string());
    // 文件名冲突时自动重命名：name.ext → name (1).ext → name (2).ext ...
    let dest = resolve_conflict(save_dir, &safe_name);

    // 磁盘空间预检查（剩余空间需大于文件大小）
    if let Ok(avail) = available_space(save_dir) {
        if avail < meta.size {
            return Err(TransferError::InsufficientSpace {
                required: meta.size,
                available: avail,
            });
        }
    }

    // 回 Accept { offset: 0 }
    write_frame(writer, &TransferMessage::Accept { offset: 0 }).await?;

    // 读 size 字节写入文件
    let file = tokio::fs::File::create(&dest).await?;
    let mut writer_file = file;
    let mut remaining = meta.size;
    let mut buf = [0u8; 8192];
    let mut processed: u64 = 0;
    while remaining > 0 {
        if cancel.is_cancelled() {
            // 删除半成品文件
            let _ = tokio::fs::remove_file(&dest).await;
            return Err(TransferError::Protocol("接收已取消".to_string()));
        }
        let to_read = remaining.min(buf.len() as u64) as usize;
        let n = reader.read_exact(&mut buf[..to_read]).await?;
        writer_file.write_all(&buf[..n]).await?;
        remaining -= n as u64;
        processed += n as u64;
        // 推进度（try_send 满则丢帧，避免阻塞）
        let _ = progress_tx.try_send(TransferProgress {
            current_file: safe_name.clone(),
            processed_bytes: processed,
            total_bytes: meta.size,
            files_done: 0,
            files_total: 0,
            direction: TransferDirection::Receive,
        });
    }
    writer_file.flush().await?;
    drop(writer_file);

    // 校验哈希（同步 IO，用 spawn_blocking 避免阻塞 runtime）
    let dest_clone = dest.clone();
    let actual_hash = tokio::task::spawn_blocking(move || compute_file_hash(&dest_clone))
        .await
        .map_err(|e| TransferError::Protocol(format!("哈希计算任务失败: {e}")))??;
    if actual_hash != meta.hash {
        let _ = tokio::fs::remove_file(&dest).await;
        return Err(TransferError::HashMismatch {
            expected: meta.hash.clone(),
            actual: actual_hash,
        });
    }
    Ok(())
}

/// 文件名冲突时自动重命名：name.ext → name (1).ext → name (2).ext ...
/// 不冲突则原样返回。
fn resolve_conflict(save_dir: &std::path::Path, name: &str) -> PathBuf {
    let direct = save_dir.join(name);
    if !direct.exists() {
        return direct;
    }
    let path = std::path::Path::new(name);
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| name.to_string());
    let ext = path
        .extension()
        .map(|s| format!(".{}", s.to_string_lossy()))
        .unwrap_or_default();
    for i in 1..1000 {
        let candidate = format!("{} ({}){}", stem, i, ext);
        let p = save_dir.join(&candidate);
        if !p.exists() {
            return p;
        }
    }
    // 极端情况：1000 个同名文件，用 PID 后缀避免无限循环
    let fallback = format!(
        "{}_{}{}",
        stem,
        std::process::id(),
        ext
    );
    save_dir.join(fallback)
}

/// 查询目录所在分区的可用磁盘空间（字节）
#[cfg(unix)]
fn available_space(path: &std::path::Path) -> std::io::Result<u64> {
    use std::ffi::CString;
    let p = path.to_string_lossy().into_owned();
    let c_path = CString::new(p).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    unsafe {
        let mut statvfs: libc::statvfs = std::mem::zeroed();
        let ret = libc::statvfs(c_path.as_ptr(), &mut statvfs);
        if ret != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(statvfs.f_bavail as u64 * statvfs.f_frsize as u64)
    }
}

#[cfg(not(unix))]
fn available_space(_path: &std::path::Path) -> std::io::Result<u64> {
    // 非 Unix 平台暂不支持磁盘空间检查，返回 Ok(u64::MAX) 跳过检查
    Ok(u64::MAX)
}
