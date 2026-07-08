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
use tokio::sync::oneshot;

use super::error::{Result, TransferError};
use super::protocol::{
    compute_chunk_hash, compute_file_hash, compute_range_hash, read_frame, write_frame, FileMeta,
    TransferDirection, TransferMessage, TransferStats, CHUNK_SIZE,
};
use super::TransferProgress;
use crate::sync_engine::SyncCancel;

const RECV_BUF_SIZE: usize = 1024 * 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(200);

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
                            let _ = stream.set_nodelay(true);
                            #[cfg(unix)]
                            {
                                use std::os::unix::io::AsRawFd;
                                use libc::{setsockopt, IPPROTO_TCP, SOL_SOCKET, SO_KEEPALIVE, TCP_KEEPALIVE};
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
) -> Result<()> {
    let (mut reader, mut writer) = stream.into_split();

    let hello = read_frame(&mut reader).await?;
    let (peer_device, peer_version) = match hello {
        TransferMessage::Hello {
            device_name,
            protocol_version,
        } => (device_name, protocol_version),
        _ => return Err(TransferError::Protocol("期望 Hello 信令".to_string())),
    };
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
            },
        )
        .await;
        return Err(TransferError::Protocol(msg));
    }
    write_frame(
        &mut writer,
        &TransferMessage::Ready {
            accept: true,
            save_dir: save_dir.display().to_string(),
            device_name: "self".to_string(),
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
        let msg = match read_frame(&mut reader).await {
            Ok(m) => m,
            Err(TransferError::Io(_)) => break,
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
    if meta.chunk_count == 0 {
        let dest = resolve_conflict(save_dir, &meta.name);
        let tmp_path = dest.with_extension("part");
        if tmp_path.exists() {
            if let Ok(file_size) = std::fs::metadata(&tmp_path).map(|m| m.len()) {
                if file_size <= meta.size {
                    return file_size;
                }
            }
        }
        return 0;
    }

    let dest = resolve_conflict(save_dir, &meta.name);
    let tmp_path = dest.with_extension("part");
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

    let mut verified_offset: u64 = 0;
    for &chunk_idx in &resume_meta.completed_chunks {
        let chunk_start = chunk_idx * CHUNK_SIZE;
        let chunk_len = (meta.size - chunk_start).min(CHUNK_SIZE);
        let chunk_end = chunk_start + chunk_len;
        if chunk_end > file_size {
            break;
        }
        match compute_range_hash(&tmp_path, chunk_start, chunk_len) {
            Ok(_) => verified_offset = chunk_end,
            Err(_) => break,
        }
    }

    verified_offset
}

/// 保存断点续传元数据
fn save_resume_meta(tmp_path: &std::path::Path, meta: &FileMeta, completed_chunks: &[u64]) {
    let meta_path = tmp_path.with_extension(RESUME_META_SUFFIX.trim_start_matches('.'));
    let resume_meta = ResumeMeta {
        name: meta.name.clone(),
        total_size: meta.size,
        total_hash: meta.hash.clone(),
        completed_chunks: completed_chunks.to_vec(),
        chunk_count: meta.chunk_count,
    };
    if let Ok(json) = serde_json::to_string(&resume_meta) {
        let _ = std::fs::write(&meta_path, json);
    }
}

/// 清除断点续传临时文件
pub fn cleanup_resume_meta(tmp_path: &std::path::Path) {
    let meta_path = tmp_path.with_extension(RESUME_META_SUFFIX.trim_start_matches('.'));
    let _ = std::fs::remove_file(meta_path);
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
    let tmp_path = dest.with_extension("part");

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
            if let Ok(rm) = serde_json::from_str::<ResumeMeta>(&content) {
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

    let start_chunk = (resume_offset / CHUNK_SIZE) as u64;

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

    let mut processed: u64 = resume_offset;
    let mut last_progress = Instant::now();

    loop {
        if cancel.is_cancelled() {
            save_resume_meta(&tmp_path, meta, &completed_chunks);
            return Err(TransferError::Protocol("接收已取消（可续传）".to_string()));
        }

        let msg = match read_frame(reader).await {
            Ok(m) => m,
            Err(TransferError::Io(_)) => {
                save_resume_meta(&tmp_path, meta, &completed_chunks);
                return Err(TransferError::Protocol(
                    "连接断开（已保存进度，可续传）".to_string(),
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
                    let mut discard_buf = vec![0u8; size as usize];
                    let _ = reader.read_exact(&mut discard_buf).await;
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
                if let Err(e) = reader.read_exact(&mut chunk_data[..]).await {
                    save_resume_meta(&tmp_path, meta, &completed_chunks);
                    return Err(TransferError::Protocol(format!(
                        "读取分块 {} 数据失败（已保存进度，可续传）: {e}",
                        index
                    )));
                }

                let actual_hash = compute_chunk_hash(&chunk_data);
                let hash_ok = actual_hash == expected_hash;

                if hash_ok {
                    writer_file
                        .seek(std::io::SeekFrom::Start(offset))
                        .await?;
                    writer_file.write_all(&chunk_data).await?;
                    writer_file.flush().await?;

                    if index >= meta.chunk_count {
                        return Err(TransferError::Protocol(format!(
                            "分块索引 {} 超过分块总数 {}",
                            index, meta.chunk_count
                        )));
                    }
                    completed_chunks.push(index);
                    processed = (index + 1) * CHUNK_SIZE;
                    if processed > meta.size {
                        processed = meta.size;
                    }

                    if completed_chunks.len() % 8 == 0 || index == meta.chunk_count - 1 {
                        save_resume_meta(&tmp_path, meta, &completed_chunks);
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
    let tmp_path = dest.with_extension("part");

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
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(TransferError::Protocol("接收已取消".to_string()));
        }
        let to_read = remaining.min(buf.len() as u64) as usize;
        let n = reader.read_exact(&mut buf[..to_read]).await?;
        writer_file.write_all(&buf[..n]).await?;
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
        return Err(TransferError::HashMismatch {
            expected: meta.hash.clone(),
            actual: actual_hash,
        });
    }

    tokio::fs::rename(&tmp_path, &dest).await?;

    Ok(())
}

fn resolve_conflict_impl(save_dir: &std::path::Path, name: &str) -> PathBuf {
    let direct = save_dir.join(name);
    if !direct.exists() && !direct.with_extension("part").exists() {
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
        if !p.exists() && !p.with_extension("part").exists() {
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
        Ok(statvfs.f_bavail as u64 * statvfs.f_frsize as u64)
    }
}

#[cfg(not(unix))]
pub fn available_space(_path: &std::path::Path) -> std::io::Result<u64> {
    Ok(u64::MAX)
}