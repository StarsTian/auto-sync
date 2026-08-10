// 接收方常驻 TCP 服务
//
// 在独立线程中运行 tokio runtime，监听 0.0.0.0:<随机端口>。
// 每个连接 spawn 一个任务，执行握手 → 接收文件循环 → Bye 流程。
// v2 协议支持分块接收与断点续传：
//   - 收到 FileMeta 后检查本地是否已有部分文件，计算续传偏移
//   - 分块模式下逐块接收、校验、确认，写入临时文件
//   - 全部块接收完毕后校验整体哈希，重命名为最终文件名

use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Semaphore};

use super::error::{Result, TransferError};
use super::protocol::{
    compute_chunk_hash, compute_file_hash, read_frame_timeout, write_frame, FileMeta,
    TransferDirection, TransferMessage, TransferStats, CHUNK_SIZE,
};
use super::TransferProgress;
use crate::sync_engine::SyncCancel;

const RECV_BUF_SIZE: usize = 1024 * 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(200);
/// 握手阶段读超时（秒）
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
/// 传输阶段读超时（秒）：等待下一个信令（FileMeta/Bye/ChunkAck/Done）
// M11：从 120s 降至 15s，配合循环边界 cancel 检查，取消延迟从 2 分钟降到 15 秒
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(15);
/// 数据读取超时（秒）：单次 read_exact 最长等待，防止慢速发送方 DoS
const READ_DATA_TIMEOUT: Duration = Duration::from_secs(120);

/// 断点续传元数据文件后缀
const RESUME_META_SUFFIX: &str = ".autosync_resume";

/// 计算断点续传偏移量（公开接口，供 iroh 模块复用）
pub fn compute_resume_offset_pub(save_dir: &std::path::Path, meta: &FileMeta) -> u64 {
    compute_resume_offset(save_dir, meta)
}

/// 保存断点续传元数据（公开接口，供 iroh 模块复用）
pub fn save_resume_meta_pub(tmp_path: &std::path::Path, meta: &FileMeta, completed_chunks: &[u64]) {
    save_resume_meta(tmp_path, meta, completed_chunks);
}

/// 加载断点续传已完成块列表（公开接口，供 iroh 模块复用）
pub fn load_completed_chunks_pub(tmp_path: &std::path::Path) -> Vec<u64> {
    let meta_path = tmp_path.with_extension(RESUME_META_SUFFIX.trim_start_matches('.'));
    if let Ok(content) = std::fs::read_to_string(&meta_path) {
        if let Ok(rm) = serde_json::from_str::<ResumeMeta>(&content) {
            return rm.completed_chunks;
        }
    }
    Vec::new()
}

/// 文件名冲突解决（公开接口，供 iroh 模块复用）
pub fn resolve_conflict(save_dir: &std::path::Path, name: &str) -> PathBuf {
    resolve_conflict_impl(save_dir, name)
}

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

pub fn start_server(
    save_dir: PathBuf,
    progress_tx: crossbeam_channel::Sender<TransferProgress>,
    result_tx: crossbeam_channel::Sender<TransferStats>,
    cancel: SyncCancel,
    auth_token: String,
) -> Result<(u16, ServerHandle)> {
    std::fs::create_dir_all(&save_dir).map_err(|e| {
        TransferError::Protocol(format!("创建接收目录失败: {}: {e}", save_dir.display()))
    })?;

    let (port_tx, port_rx) = std::sync::mpsc::channel::<std::result::Result<u16, String>>();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    let save_dir = Arc::new(save_dir);
    let progress_tx = Arc::new(progress_tx);
    let result_tx = Arc::new(result_tx);
    let cancel = Arc::new(cancel);
    let auth_token = Arc::new(auth_token);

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

                let max_conn = Arc::new(Semaphore::new(16));

                loop {
                    tokio::select! {
                        biased;
                        _ = &mut stop_rx => break,
                        // G9: 将 cancel 检查整合进 select，周期性检查取消信号
                        _ = tokio::time::sleep(Duration::from_millis(500)) => {
                            if cancel.is_cancelled() {
                                break;
                            }
                        }
                        accept = listener.accept() => {
                            let (stream, peer) = match accept {
                                Ok((s, p)) => (s, p),
                                Err(_) => continue,
                            };
                            // 限制并发连接数，防止 DoS 耗尽文件描述符
                            let permit = match max_conn.clone().try_acquire_owned() {
                                Ok(p) => p,
                                Err(_) => {
                                    crate::logger::push_log("WARN", "并发连接数已达上限(16)，拒绝新连接");
                                    continue;
                                }
                            };
                            let _ = stream.set_nodelay(true);
                            #[cfg(unix)]
                            {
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
                                    setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &on as *const _ as *const _, std::mem::size_of::<libc::c_int>() as _);
                                    let idle: libc::c_int = 30;
                                    setsockopt(fd, IPPROTO_TCP, TCP_KEEPALIVE, &idle as *const _ as *const _, std::mem::size_of::<libc::c_int>() as _);
                                }
                            }
                            let save_dir = save_dir.clone();
                            let progress_tx = progress_tx.clone();
                            let result_tx = result_tx.clone();
                            let cancel = cancel.clone();
                            let auth_token = auth_token.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                if let Err(e) = handle_connection(
                                    stream,
                                    peer.to_string(),
                                    save_dir,
                                    progress_tx,
                                    result_tx,
                                    cancel,
                                    auth_token,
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

    Ok((
        port,
        ServerHandle {
            stop_tx: Some(stop_tx),
            handle: Some(handle),
        },
    ))
}

async fn handle_connection(
    stream: tokio::net::TcpStream,
    peer: String,
    save_dir: Arc<PathBuf>,
    progress_tx: Arc<crossbeam_channel::Sender<TransferProgress>>,
    result_tx: Arc<crossbeam_channel::Sender<TransferStats>>,
    cancel: Arc<SyncCancel>,
    auth_token: Arc<String>,
) -> Result<()> {
    let (mut reader, mut writer) = stream.into_split();

    let hello = read_frame_timeout(&mut reader, HANDSHAKE_TIMEOUT).await?;
    let (peer_device, peer_version, peer_auth_token) = match hello {
        TransferMessage::Hello {
            device_name,
            protocol_version,
            auth_token,
        } => (device_name, protocol_version, auth_token),
        _ => return Err(TransferError::Protocol("期望 Hello 信令".to_string())),
    };
    // 安全提示：无连接认证（任意客户端可连接）；协议版本严格相等校验，无向后兼容。
    if peer_version != super::discovery::PROTOCOL_VERSION {
        let msg = format!(
            "协议版本不兼容: 本机 {}, 对端 {}",
            super::discovery::PROTOCOL_VERSION,
            peer_version
        );
        let _ = write_frame(
            &mut writer,
            &TransferMessage::Ready {
                accept: false,
                save_dir: String::new(),
                device_name: String::new(),
                protocol_version: super::discovery::PROTOCOL_VERSION,
            },
        )
        .await;
        return Err(TransferError::Protocol(msg));
    }
    if peer_auth_token.as_deref() != Some(auth_token.as_str()) {
        let _ = write_frame(
            &mut writer,
            &TransferMessage::Ready {
                accept: false,
                save_dir: String::new(),
                device_name: String::new(),
                protocol_version: super::discovery::PROTOCOL_VERSION,
            },
        )
        .await;
        return Err(TransferError::Rejected("握手令牌无效".to_string()));
    }
    write_frame(
        &mut writer,
        &TransferMessage::Ready {
            accept: true,
            save_dir: String::new(),
            device_name: "self".to_string(),
            protocol_version: super::discovery::PROTOCOL_VERSION,
        },
    )
    .await?;

    let mut stats = TransferStats {
        direction: TransferDirection::Receive,
        peer_device: peer_device.clone(),
        ..Default::default()
    };

    loop {
        if cancel.is_cancelled() {
            stats.cancelled = true;
            break;
        }
        let msg = match read_frame_timeout(&mut reader, TRANSFER_TIMEOUT).await {
            Ok(m) => m,
            Err(TransferError::Io(_)) => break,
            Err(TransferError::Timeout) => break,
            Err(e) => {
                crate::logger::push_log("ERROR", &format!("接收信令失败: {e}"));
                break;
            }
        };
        match msg {
            TransferMessage::FileMeta(meta) => {
                let use_chunks = meta.chunk_count > 0;
                let r = if use_chunks {
                    receive_file_chunked(
                        &mut reader,
                        &mut writer,
                        &meta,
                        &save_dir,
                        &progress_tx,
                        &cancel,
                    )
                    .await
                } else {
                    receive_file_stream(
                        &mut reader,
                        &mut writer,
                        &meta,
                        &save_dir,
                        &progress_tx,
                        &cancel,
                    )
                    .await
                };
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
                let _ = write_frame(
                    &mut writer,
                    &TransferMessage::Done {
                        success,
                        hash_ok,
                        msg,
                    },
                )
                .await;
            }
            TransferMessage::Bye => break,
            other => {
                crate::logger::push_log(
                    "WARN",
                    &format!("接收阶段收到意外信令: {:?}", other),
                );
                break;
            }
        }
    }

    let _ = result_tx.send(stats);
    let _ = peer;
    Ok(())
}

/// 断点续传元数据
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct ResumeMeta {
    /// 原始文件名
    name: String,
    /// 文件总大小
    total_size: u64,
    /// 文件整体哈希
    total_hash: String,
    /// 已接收完成的块索引列表
    completed_chunks: Vec<u64>,
    /// 分块数量
    chunk_count: u64,
}

/// 计算断点续传偏移量：检查本地临时文件和元数据，返回 Accept 中的 offset
fn compute_resume_offset(save_dir: &std::path::Path, meta: &FileMeta) -> u64 {
    // 净化文件名，防止路径穿越（与 receive_file_chunked 保持一致）
    let safe_name = std::path::Path::new(&meta.name)
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "received".to_string());

    if meta.chunk_count == 0 {
        let dest = resolve_conflict(save_dir, &safe_name);
        let tmp_path = part_path_for(&dest);
        if tmp_path.exists() {
            if let Ok(file_size) = std::fs::metadata(&tmp_path).map(|m| m.len()) {
                if file_size <= meta.size {
                    return file_size;
                }
            }
        }
        return 0;
    }

    let dest = resolve_conflict(save_dir, &safe_name);
    let tmp_path = part_path_for(&dest);
    let meta_path = tmp_path.with_extension(RESUME_META_SUFFIX.trim_start_matches('.'));

    if !tmp_path.exists() || !meta_path.exists() {
        return 0;
    }

    let meta_content = match std::fs::read_to_string(&meta_path) {
        Ok(c) => c,
        Err(_) => return 0,
    };
    let resume_meta: ResumeMeta = match serde_json::from_str(&meta_content) {
        Ok(m) => m,
        Err(_) => return 0,
    };

    if resume_meta.total_hash != meta.hash || resume_meta.total_size != meta.size {
        return 0;
    }

    let file_size = match std::fs::metadata(&tmp_path).map(|m| m.len()) {
        Ok(s) => s,
        Err(_) => return 0,
    };

    // H6: 同步 G8 过滤逻辑——过滤越界索引、排序、去重
    // 防止 completed_chunks 乱序/重复导致连续性检查提前中断，返回偏小的 offset
    let mut completed_chunks = resume_meta.completed_chunks;
    completed_chunks.retain(|&i| i < meta.chunk_count);
    completed_chunks.sort_unstable();
    completed_chunks.dedup();

    // 仅基于已完成块索引和文件大小计算续传偏移。
    // 注意：此处不校验已接收块的完整性（ResumeMeta 未保存每块哈希），
    // 依赖最终整文件哈希校验兜底。
    // 要求 completed_chunks 从 0 开始连续，遇到间隙时停止，防止跳块导致数据空洞。
    let mut verified_offset: u64 = 0;
    for (expected_idx, &chunk_idx) in (0_u64..).zip(completed_chunks.iter()) {
        if chunk_idx != expected_idx {
            break; // 遇到间隙，停止
        }
        // M5: 使用 checked_mul 防止大 chunk_idx 溢出导致错误的 chunk_start
        let chunk_start = match chunk_idx.checked_mul(CHUNK_SIZE) {
            Some(v) => v,
            None => break,
        };
        // G7: 使用 saturating_sub 防止 chunk_start >= meta.size 时整型下溢
        let chunk_len = meta.size.saturating_sub(chunk_start).min(CHUNK_SIZE);
        let chunk_end = chunk_start + chunk_len;
        if chunk_end > file_size {
            break;
        }
        verified_offset = chunk_end;
    }

    verified_offset
}

/// 保存断点续传元数据（原子写入：先写 .tmp 再 rename，防止崩溃时损坏）
fn save_resume_meta(tmp_path: &std::path::Path, meta: &FileMeta, completed_chunks: &[u64]) {
    let meta_path = tmp_path.with_extension(RESUME_META_SUFFIX.trim_start_matches('.'));
    let tmp_meta = meta_path.with_extension("autosync_resume.tmp");
    let resume_meta = ResumeMeta {
        name: meta.name.clone(),
        total_size: meta.size,
        total_hash: meta.hash.clone(),
        completed_chunks: completed_chunks.to_vec(),
        chunk_count: meta.chunk_count,
    };
    if let Ok(json) = serde_json::to_string(&resume_meta) {
        if std::fs::write(&tmp_meta, &json).is_ok() {
            let _ = std::fs::rename(&tmp_meta, &meta_path);
        }
    }
}

/// 清除断点续传临时文件
pub fn cleanup_resume_meta(tmp_path: &std::path::Path) {
    let meta_path = tmp_path.with_extension(RESUME_META_SUFFIX.trim_start_matches('.'));
    let _ = std::fs::remove_file(&meta_path);
    // H7: 同时清理 save_resume_meta 原子写入时可能残留的 .tmp 文件
    let tmp_meta = meta_path.with_extension("autosync_resume.tmp");
    let _ = std::fs::remove_file(tmp_meta);
}

/// 分块模式接收文件
async fn receive_file_chunked(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    meta: &FileMeta,
    save_dir: &std::path::Path,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
) -> Result<()> {
    let safe_name = std::path::Path::new(&meta.name)
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "received".to_string());
    let dest = resolve_conflict(save_dir, &safe_name);
    let tmp_path = part_path_for(&dest);

    // H5: 校验 chunk_count 与 size 的一致性，防止恶意 chunk_count 导致 index*CHUNK_SIZE 溢出
    if meta.chunk_count != 0 {
        let max_chunks = meta.size / CHUNK_SIZE + (if !meta.size.is_multiple_of(CHUNK_SIZE) { 1 } else { 0 });
        if meta.chunk_count > max_chunks {
            return Err(TransferError::Protocol(format!(
                "chunk_count {} 与 size {} 不匹配（最大应为 {}）",
                meta.chunk_count, meta.size, max_chunks
            )));
        }
    }

    if let Ok(avail) = available_space(save_dir) {
        if avail < meta.size {
            return Err(TransferError::InsufficientSpace {
                required: meta.size,
                available: avail,
            });
        }
    }

    let resume_offset = compute_resume_offset(save_dir, meta);

    write_frame(
        writer,
        &TransferMessage::Accept {
            offset: resume_offset,
        },
    )
    .await?;

    if resume_offset > 0 {
        crate::logger::push_log(
            "INFO",
            &format!(
                "断点续传: {} 从偏移 {} 继续（已传 {} / {}）",
                safe_name,
                resume_offset,
                resume_offset,
                meta.size
            ),
        );
    }

    let mut completed_chunks: Vec<u64> = if resume_offset > 0 {
        let meta_path = tmp_path.with_extension(RESUME_META_SUFFIX.trim_start_matches('.'));
        if let Ok(content) = std::fs::read_to_string(&meta_path) {
            if let Ok(mut rm) = serde_json::from_str::<ResumeMeta>(&content) {
                // G8: 过滤越界索引并去重，防止循环提前结束
                rm.completed_chunks.retain(|&i| i < meta.chunk_count);
                rm.completed_chunks.sort_unstable();
                rm.completed_chunks.dedup();
                rm.completed_chunks
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    let start_chunk = resume_offset / CHUNK_SIZE;

    // R3: 限制丢弃分块数量，防止恶意对端无限发送 index<start_chunk 的分块
    // 造成持续分配+丢弃 4MB 缓冲的内存抖动 DoS。
    let mut discarded_count: u32 = 0;
    const MAX_DISCARDED_CHUNKS: u32 = 1024;

    let file = if resume_offset > 0 && tmp_path.exists() {
        tokio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&tmp_path)
            .await?
    } else {
        tokio::fs::File::create(&tmp_path).await?
    };
    let mut writer_file = file;

    // H8: 从 completed_chunks 反推 processed，反映实际已完成字节数（含非连续块）
    // 配合循环内的 contains() 去重，重发的已完成块不会导致 processed 重复计数
    let mut processed: u64 = 0;
    for &idx in &completed_chunks {
        let chunk_start = idx.saturating_mul(CHUNK_SIZE);
        let chunk_len = meta.size.saturating_sub(chunk_start).min(CHUNK_SIZE);
        processed = processed.checked_add(chunk_len).unwrap_or(meta.size);
    }
    let mut last_progress = Instant::now();

    // H1: 若所有分块已完成（崩溃恢复场景），跳过接收循环直接进入哈希校验
    if (completed_chunks.len() as u64) < meta.chunk_count {
    loop {
        if cancel.is_cancelled() {
            save_resume_meta(&tmp_path, meta, &completed_chunks);
            return Err(TransferError::Protocol("接收已取消（可续传）".to_string()));
        }

        let msg = match read_frame_timeout(reader, TRANSFER_TIMEOUT).await {
            Ok(m) => m,
            Err(TransferError::Io(_)) => {
                save_resume_meta(&tmp_path, meta, &completed_chunks);
                return Err(TransferError::Protocol(
                    "连接断开（已保存进度，可续传）".to_string(),
                ));
            }
            Err(TransferError::Timeout) => {
                save_resume_meta(&tmp_path, meta, &completed_chunks);
                return Err(TransferError::Protocol(
                    "读取帧超时（已保存进度，可续传）".to_string(),
                ));
            }
            Err(e) => {
                save_resume_meta(&tmp_path, meta, &completed_chunks);
                return Err(e);
            }
        };

        match msg {
            TransferMessage::Chunk {
                index,
                offset,
                size,
                hash: expected_hash,
            } => {
                // 校验分块大小不超过 CHUNK_SIZE，防止恶意对端发送超大 size 导致 OOM
                if size as u64 > CHUNK_SIZE {
                    return Err(TransferError::Protocol(format!(
                        "分块大小 {} 超过上限 {}",
                        size, CHUNK_SIZE
                    )));
                }
                if index < start_chunk {
                    // R3: 限制丢弃分块总数，防止恶意对端无限发送已接收分块造成 DoS
                    discarded_count += 1;
                    if discarded_count > MAX_DISCARDED_CHUNKS {
                        save_resume_meta(&tmp_path, meta, &completed_chunks);
                        return Err(TransferError::Protocol(format!(
                            "丢弃分块数超过上限 {}，疑似恶意行为",
                            MAX_DISCARDED_CHUNKS
                        )));
                    }
                    let mut discard_buf = vec![0u8; size as usize];
                    // H3: discard read_exact 增加超时；G17: 错误时保存续传进度
                    match tokio::time::timeout(
                        READ_DATA_TIMEOUT,
                        reader.read_exact(&mut discard_buf),
                    )
                    .await
                    {
                        Ok(Ok(_)) => {}
                        Ok(Err(e)) => {
                            save_resume_meta(&tmp_path, meta, &completed_chunks);
                            return Err(TransferError::Protocol(format!(
                                "跳过已接收分块 {} 时读取失败: {e}",
                                index
                            )));
                        }
                        Err(_) => {
                            save_resume_meta(&tmp_path, meta, &completed_chunks);
                            return Err(TransferError::Protocol(format!(
                                "跳过已接收分块 {} 时读取超时",
                                index
                            )));
                        }
                    }
                    let _ = write_frame(
                        writer,
                        &TransferMessage::ChunkAck {
                            index,
                            ok: true,
                            hash_ok: true,
                        },
                    )
                    .await;
                    continue;
                }

                let mut chunk_data = vec![0u8; size as usize];
                // G3: 分块数据读取增加超时
                match tokio::time::timeout(
                    READ_DATA_TIMEOUT,
                    reader.read_exact(&mut chunk_data[..]),
                )
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => {
                        save_resume_meta(&tmp_path, meta, &completed_chunks);
                        return Err(TransferError::Protocol(format!(
                            "读取分块 {} 数据失败（已保存进度，可续传）: {e}",
                            index
                        )));
                    }
                    Err(_) => {
                        save_resume_meta(&tmp_path, meta, &completed_chunks);
                        return Err(TransferError::Protocol(format!(
                            "读取分块 {} 数据超时（已保存进度，可续传）",
                            index
                        )));
                    }
                }

                let actual_hash = compute_chunk_hash(&chunk_data);
                let hash_ok = actual_hash == expected_hash;

                if hash_ok {
                    // 校验在写入之前，防止越界写入
                    if index >= meta.chunk_count {
                        save_resume_meta(&tmp_path, meta, &completed_chunks);
                        return Err(TransferError::Protocol(format!(
                            "分块索引 {} 超过分块总数 {}",
                            index, meta.chunk_count
                        )));
                    }
                    let expected_offset = match index.checked_mul(CHUNK_SIZE) {
                        Some(v) => v,
                        None => {
                            save_resume_meta(&tmp_path, meta, &completed_chunks);
                            return Err(TransferError::Protocol(format!(
                                "分块 index {} * CHUNK_SIZE 溢出",
                                index
                            )));
                        }
                    };
                    if offset != expected_offset {
                        save_resume_meta(&tmp_path, meta, &completed_chunks);
                        return Err(TransferError::Protocol(format!(
                            "分块 offset 不匹配: 期望 {} 收到 {}",
                            expected_offset, offset
                        )));
                    }
                    // 去重：重复分块仅 ACK，不重复写入
                    if !completed_chunks.contains(&index) {
                        writer_file
                            .seek(std::io::SeekFrom::Start(offset))
                            .await?;
                        writer_file.write_all(&chunk_data).await?;
                        writer_file.flush().await?;
                        completed_chunks.push(index);
                        processed += chunk_data.len() as u64;

                        if completed_chunks.len().is_multiple_of(8) || index == meta.chunk_count - 1 {
                            save_resume_meta(&tmp_path, meta, &completed_chunks);
                        }
                    }
                }

                let _ = write_frame(
                    writer,
                    &TransferMessage::ChunkAck {
                        index,
                        ok: true,
                        hash_ok,
                    },
                )
                .await;

                if !hash_ok {
                    crate::logger::push_log(
                        "WARN",
                        &format!("分块 {} 哈希校验失败，请求重传", index),
                    );
                }

                if last_progress.elapsed() >= PROGRESS_INTERVAL || processed >= meta.size {
                    last_progress = Instant::now();
                    let _ = progress_tx.try_send(TransferProgress {
                        current_file: safe_name.clone(),
                        processed_bytes: processed,
                        total_bytes: meta.size,
                        files_done: 0,
                        files_total: 0,
                        direction: TransferDirection::Receive,
                    });
                }
            }
            other => {
                save_resume_meta(&tmp_path, meta, &completed_chunks);
                return Err(TransferError::Protocol(format!(
                    "分块模式下收到意外信令: {:?}",
                    other
                )));
            }
        }

        if completed_chunks.len() as u64 >= meta.chunk_count {
            break;
        }
    }
    } // end if completed_chunks.len() < meta.chunk_count

    {
        let dest_sync = tmp_path.clone();
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let f = std::fs::File::open(&dest_sync)?;
            f.sync_all()
        })
        .await
        .map_err(|e| TransferError::Protocol(format!("fsync 任务失败: {e}")))??;
    }
    drop(writer_file);

    let tmp_clone = tmp_path.clone();
    let actual_hash = tokio::task::spawn_blocking(move || compute_file_hash(&tmp_clone))
        .await
        .map_err(|e| TransferError::Protocol(format!("哈希计算任务失败: {e}")))??;

    if actual_hash != meta.hash {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        cleanup_resume_meta(&tmp_path);
        return Err(TransferError::HashMismatch {
            expected: meta.hash.clone(),
            actual: actual_hash,
        });
    }

    tokio::fs::rename(&tmp_path, &dest).await?;
    cleanup_resume_meta(&tmp_path);

    Ok(())
}

/// 整文件流式接收（小文件或 v1 回退模式）
async fn receive_file_stream(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    meta: &FileMeta,
    save_dir: &std::path::Path,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
) -> Result<()> {
    let safe_name = std::path::Path::new(&meta.name)
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "received".to_string());
    let dest = resolve_conflict(save_dir, &safe_name);
    let tmp_path = part_path_for(&dest);

    if let Ok(avail) = available_space(save_dir) {
        if avail < meta.size {
            return Err(TransferError::InsufficientSpace {
                required: meta.size,
                available: avail,
            });
        }
    }

    let resume_offset = compute_resume_offset(save_dir, meta);

    write_frame(
        writer,
        &TransferMessage::Accept {
            offset: resume_offset,
        },
    )
    .await?;

    let remaining = meta.size - resume_offset;

    let file = if resume_offset > 0 && tmp_path.exists() {
        tokio::fs::OpenOptions::new()
            .append(true)
            .open(&tmp_path)
            .await?
    } else {
        tokio::fs::File::create(&tmp_path).await?
    };
    let mut writer_file = file;

    let mut remaining = remaining;
    let mut buf = vec![0u8; RECV_BUF_SIZE];
    let mut processed: u64 = resume_offset;
    let mut last_progress = Instant::now();
    while remaining > 0 {
        if cancel.is_cancelled() {
            // G6: 保留 .part 文件供下次续传，不删除已验证的进度
            return Err(TransferError::Protocol("接收已取消（已保留进度，可续传）".to_string()));
        }
        let to_read = remaining.min(buf.len() as u64) as usize;
        // G3: 数据读取增加超时，防止慢速发送方 DoS
        let n = match tokio::time::timeout(
            READ_DATA_TIMEOUT,
            reader.read_exact(&mut buf[..to_read]),
        )
        .await
        {
            Ok(Ok(n)) => n,
            Ok(Err(e)) => return Err(TransferError::Io(e)),
            Err(_) => {
                return Err(TransferError::Protocol(
                    "读取数据超时（已保留进度，可续传）".to_string(),
                ));
            }
        };
        // G11: write_all 失败时截断回已确认长度，防止 .part 文件大于 processed
        if let Err(e) = writer_file.write_all(&buf[..n]).await {
            let _ = writer_file.set_len(processed).await;
            return Err(TransferError::Io(e));
        }
        remaining -= n as u64;
        processed += n as u64;
        if last_progress.elapsed() >= PROGRESS_INTERVAL || remaining == 0 {
            last_progress = Instant::now();
            let _ = progress_tx.try_send(TransferProgress {
                current_file: safe_name.clone(),
                processed_bytes: processed,
                total_bytes: meta.size,
                files_done: 0,
                files_total: 0,
                direction: TransferDirection::Receive,
            });
        }
    }
    writer_file.flush().await?;
    {
        let dest_sync = tmp_path.clone();
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let f = std::fs::File::open(&dest_sync)?;
            f.sync_all()
        })
        .await
        .map_err(|e| TransferError::Protocol(format!("fsync 任务失败: {e}")))??;
    }
    drop(writer_file);

    let tmp_clone = tmp_path.clone();
    let actual_hash = tokio::task::spawn_blocking(move || compute_file_hash(&tmp_clone))
        .await
        .map_err(|e| TransferError::Protocol(format!("哈希计算任务失败: {e}")))??;
    if actual_hash != meta.hash {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        // G13: 清理可能残留的续传元数据，与 iroh 路径保持一致
        cleanup_resume_meta(&tmp_path);
        return Err(TransferError::HashMismatch {
            expected: meta.hash.clone(),
            actual: actual_hash,
        });
    }

    tokio::fs::rename(&tmp_path, &dest).await?;
    // G12: rename 后清理续传元数据，与 iroh 路径保持一致
    cleanup_resume_meta(&tmp_path);

    Ok(())
}

/// 计算临时 .part 文件路径（追加后缀而非替换扩展名）
///
/// 旧实现 `dest.with_extension("part")` 会替换最后一个扩展名，
/// 对源文件名本身以 `.part` 结尾的文件，临时路径 == 目标路径，
/// 导致 rename 空操作或被误删。追加后缀则无此冲突（与 sync_engine 保持一致）。
pub fn part_path_for(dest: &std::path::Path) -> PathBuf {
    let parent = dest.parent();
    let mut name = dest
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    name.push(".part");
    match parent {
        Some(p) => p.join(name),
        None => PathBuf::from(name),
    }
}

fn resolve_conflict_impl(save_dir: &std::path::Path, name: &str) -> PathBuf {
    let direct = save_dir.join(name);
    let direct_part = part_path_for(&direct);
    // 续传场景：.part 已存在（非空，上次传输残留），直接返回 direct 走续传逻辑
    if !direct.exists() && direct_part.exists() {
        return direct;
    }
    // 全新文件：用 create_new 原子占位 .part，防止并发 TOCTOU（M10）
    if !direct.exists()
        && std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&direct_part)
            .is_ok()
    {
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
        let p_part = part_path_for(&p);
        if !p.exists() && p_part.exists() {
            return p;
        }
        if !p.exists()
            && std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&p_part)
                .is_ok()
        {
            return p;
        }
    }
    let fallback = format!("{}_{}{}", stem, std::process::id(), ext);
    save_dir.join(fallback)
}

#[cfg(unix)]
pub fn available_space(path: &std::path::Path) -> std::io::Result<u64> {
    use std::ffi::CString;
    let p = path.to_string_lossy().into_owned();
    let c_path =
        CString::new(p).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    unsafe {
        let mut statvfs: libc::statvfs = std::mem::zeroed();
        let ret = libc::statvfs(c_path.as_ptr(), &mut statvfs);
        if ret != 0 {
            return Err(std::io::Error::last_os_error());
        }
        // G14: 使用 saturating_mul 防止超大文件系统上乘法溢出
        Ok((statvfs.f_bavail as u64).saturating_mul(statvfs.f_frsize as u64))
    }
}

#[cfg(not(unix))]
pub fn available_space(_path: &std::path::Path) -> std::io::Result<u64> {
    Ok(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transfer::protocol::{read_frame_timeout, write_frame, TransferMessage};
    use tokio::net::TcpStream;

    #[tokio::test]
    async fn test_handshake_rejects_missing_or_invalid_auth_token() {
        let save_dir = std::env::temp_dir().join(format!(
            "autosync_transfer_auth_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&save_dir).unwrap();

        let (progress_tx, _progress_rx) = crossbeam_channel::bounded(1);
        let (result_tx, _result_rx) = crossbeam_channel::bounded(1);
        let cancel = SyncCancel::new();
        let (port, mut handle) = start_server(
            save_dir.clone(),
            progress_tx,
            result_tx,
            cancel,
            "secret-token".to_string(),
        )
        .unwrap();

        let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let (mut reader, mut writer) = stream.into_split();
        write_frame(
            &mut writer,
            &TransferMessage::Hello {
                device_name: "attacker".to_string(),
                protocol_version: super::super::discovery::PROTOCOL_VERSION,
                auth_token: None,
            },
        )
        .await
        .unwrap();

        let ready = read_frame_timeout(&mut reader, Duration::from_secs(2))
            .await
            .unwrap();
        match ready {
            TransferMessage::Ready { accept, .. } => {
                assert!(!accept, "缺少握手令牌的连接应被拒绝");
            }
            other => panic!("期望 Ready，实际: {:?}", other),
        }

        handle.stop();
        let _ = std::fs::remove_dir_all(&save_dir);
    }
}
