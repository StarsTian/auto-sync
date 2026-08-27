// iroh P2P 连接层：跨外网设备发现 + 文件传输
//
// 基于 iroh 的 QUIC 连接，通过公钥寻址实现 NAT 穿透。
// - 自动打洞（hole punching），失败回退到 Relay 中继
// - 公钥作为设备唯一标识，无需知道对方 IP
// - 复用现有 protocol.rs 信令协议，通过 QUIC 双向流传输
//
// iroh Endpoint 在独立线程的 tokio runtime 中运行，
// 通过 crossbeam channel 与主线程通信。

use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use iroh::endpoint::{presets, Connection, Endpoint};
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use super::error::{Result, TransferError};
use super::protocol::{
    compute_chunk_hash, read_frame_timeout, write_frame, FileMeta,
    TransferDirection, TransferMessage, TransferStats, CHUNK_SIZE,
};
use super::TransferProgress;
use crate::sync_engine::SyncCancel;

/// iroh ALPN 协议标识
const ALPN: &[u8] = b"autosync/transfer/1";

/// 连接超时
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// 发送缓冲区大小
const SEND_BUF_SIZE: usize = 1024 * 1024;

/// 进度推送间隔
const PROGRESS_INTERVAL: Duration = Duration::from_millis(200);

/// 分块最大重试次数
const MAX_CHUNK_RETRIES: u32 = 3;
/// 分块流水线窗口：一次性发送该数量的分块再统一读取 ACK，掩盖网络 RTT。
const PIPELINE_WINDOW: usize = 4;

/// 握手阶段读超时（秒）
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// 传输阶段读超时（秒）：等待 Accept/ChunkAck/Done/Chunk
// M11：从 120s 降至 15s，配合循环边界 cancel 检查，取消延迟从 2 分钟降到 15 秒
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(15);

/// 数据读取超时（秒）：单次 read_exact 最长等待，防止慢速发送方 DoS
const READ_DATA_TIMEOUT: Duration = Duration::from_secs(120);

/// iroh 设备信息（用于设备列表显示）
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct IrohDevice {
    /// 设备名
    pub name: String,
    /// EndpointId 的 hex 编码字符串
    pub endpoint_id: String,
    /// 是否在线
    pub connected: bool,
}

/// iroh 传输句柄
pub struct IrohTransferHandle {
    /// 停止信号
    stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
    /// 线程句柄
    handle: Option<thread::JoinHandle<()>>,
}

impl IrohTransferHandle {
    pub fn stop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for IrohTransferHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// iroh 接收服务启动结果
pub struct IrohServerStartResult {
    /// 本机 EndpointId（hex 字符串，用于分享给对端）
    pub endpoint_id: String,
    /// 接收服务句柄
    pub handle: IrohTransferHandle,
}

/// 启动 iroh 接收服务
///
/// 在独立线程中运行 tokio runtime + iroh Endpoint，
/// 接受传入连接并接收文件。
pub fn start_iroh_server(
    device_name: String,
    save_dir: PathBuf,
    progress_tx: crossbeam_channel::Sender<TransferProgress>,
    result_tx: crossbeam_channel::Sender<TransferStats>,
    cancel: SyncCancel,
) -> Result<IrohServerStartResult> {
    std::fs::create_dir_all(&save_dir).map_err(|e| {
        TransferError::Protocol(format!("创建接收目录失败: {}: {e}", save_dir.display()))
    })?;

    let (id_tx, id_rx) = std::sync::mpsc::channel::<std::result::Result<String, String>>();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();

    let save_dir = Arc::new(save_dir);
    let progress_tx = Arc::new(progress_tx);
    let result_tx = Arc::new(result_tx);
    let cancel = Arc::new(cancel);

    let handle = thread::Builder::new()
        .name("iroh-server".to_string())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = id_tx.send(Err(e.to_string()));
                    return;
                }
            };
            rt.block_on(async move {
                // 创建 iroh Endpoint，使用 N0 preset（内置 DNS 发现 + Relay）
                let endpoint = match Endpoint::bind(presets::N0).await {
                    Ok(ep) => ep,
                    Err(e) => {
                        let _ = id_tx.send(Err(format!("创建 iroh Endpoint 失败: {e}")));
                        return;
                    }
                };

                // 等待 Endpoint 连接到 Relay（获取网络地址）
                // G4: 增加超时，防止 Relay 不可达时永久阻塞
                if tokio::time::timeout(Duration::from_secs(15), endpoint.online())
                    .await
                    .is_err()
                {
                    crate::logger::push_log("WARN", "iroh 接收端 endpoint.online() 超时(15s)，降级继续");
                }

                let endpoint_id = endpoint.id().to_string();
                let _ = id_tx.send(Ok(endpoint_id));

                // 创建 Router，接受 ALPN 连接
                let handler = Arc::new(IrohAcceptHandler {
                    device_name: device_name.clone(),
                    save_dir: save_dir.clone(),
                    progress_tx: progress_tx.clone(),
                    result_tx: result_tx.clone(),
                    cancel: cancel.clone(),
                    conn_sem: Arc::new(tokio::sync::Semaphore::new(16)),
                });
                let router = Router::builder(endpoint.clone())
                    .accept(ALPN, handler)
                    .spawn();

                // 等待停止信号
                let _ = stop_rx.await;
                let _ = router.shutdown().await;
                let _ = endpoint.close().await;
            });
        })
        .map_err(|e| TransferError::Protocol(format!("启动 iroh 接收线程失败: {e}")))?;

    let endpoint_id = id_rx
        .recv_timeout(Duration::from_secs(30))
        .map_err(|_| TransferError::Protocol("iroh 接收服务启动超时（30秒）".to_string()))?
        .map_err(TransferError::Protocol)?;

    Ok(IrohServerStartResult {
        endpoint_id,
        handle: IrohTransferHandle {
            stop_tx: Some(stop_tx),
            handle: Some(handle),
        },
    })
}

/// iroh 接收连接处理器
#[derive(Debug, Clone)]
struct IrohAcceptHandler {
    device_name: String,
    save_dir: Arc<PathBuf>,
    progress_tx: Arc<crossbeam_channel::Sender<TransferProgress>>,
    result_tx: Arc<crossbeam_channel::Sender<TransferStats>>,
    cancel: Arc<SyncCancel>,
    /// G2: 并发连接限制，防止 DoS 耗尽内存
    conn_sem: Arc<tokio::sync::Semaphore>,
}

impl ProtocolHandler for IrohAcceptHandler {
    fn accept(&self, connection: Connection) -> impl std::future::Future<Output = std::result::Result<(), AcceptError>> + Send {
        let device_name = self.device_name.clone();
        let save_dir = self.save_dir.clone();
        let progress_tx = self.progress_tx.clone();
        let result_tx = self.result_tx.clone();
        let cancel = self.cancel.clone();
        let conn_sem = self.conn_sem.clone();
        async move {
            // G16: 接收前检查 cancel
            if cancel.is_cancelled() {
                return Ok(());
            }
            // G2: 并发连接限制，超限直接关闭
            let _permit = match conn_sem.try_acquire_owned() {
                Ok(p) => p,
                Err(_) => {
                    crate::logger::push_log("WARN", "iroh 并发连接数已达上限(16)，拒绝新连接");
                    return Ok(());
                }
            };
            if let Err(e) = handle_iroh_connection(
                connection,
                device_name,
                save_dir,
                progress_tx,
                result_tx,
                cancel,
            )
            .await
            {
                crate::logger::push_log("ERROR", &format!("iroh 接收连接处理失败: {e}"));
            }
            Ok(())
        }
    }
}

/// 处理 iroh 连接：握手 -> 接收文件循环 -> Bye
async fn handle_iroh_connection(
    connection: Connection,
    device_name: String,
    save_dir: Arc<PathBuf>,
    progress_tx: Arc<crossbeam_channel::Sender<TransferProgress>>,
    result_tx: Arc<crossbeam_channel::Sender<TransferStats>>,
    cancel: Arc<SyncCancel>,
) -> Result<()> {
    let (mut writer, mut reader) = connection
        .accept_bi()
        .await
        .map_err(|e| TransferError::Protocol(format!("accept_bi 失败: {e}")))?;

    let hello = read_frame_timeout(&mut reader, HANDSHAKE_TIMEOUT).await?;
    let (peer_device, peer_version) = match hello {
        TransferMessage::Hello {
            device_name,
            protocol_version,
            auth_token: _,
        } => (device_name, protocol_version),
        _ => return Err(TransferError::Protocol("期望 Hello 信令".to_string())),
    };
    // 安全提示：无连接认证（任意知道 endpoint_id 的对端可连接）；协议版本严格相等校验，无向后兼容。
    if peer_version != super::discovery::PROTOCOL_VERSION {
        let _ = write_frame(
            &mut writer,
            &TransferMessage::Ready {
                accept: false,
                save_dir: String::new(),
                device_name,
                protocol_version: super::discovery::PROTOCOL_VERSION,
            },
        )
        .await;
        return Err(TransferError::Protocol(format!(
            "协议版本不兼容: 本机 {}, 对端 {}",
            super::discovery::PROTOCOL_VERSION,
            peer_version
        )));
    }
    write_frame(
        &mut writer,
        &TransferMessage::Ready {
            accept: true,
            save_dir: String::new(),
            device_name,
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
    Ok(())
}

/// 启动 iroh 发送：连接目标 EndpointId，发送文件
///
/// 在独立线程中运行 tokio runtime + iroh Endpoint。
pub fn start_iroh_send(
    target_endpoint_id: String,
    target_name: String,
    files: Vec<PathBuf>,
    progress_tx: crossbeam_channel::Sender<TransferProgress>,
    result_tx: crossbeam_channel::Sender<TransferStats>,
    cancel: SyncCancel,
    local_device_name: String,
) {
    // 预留副本，用于线程 spawn 失败时上报错误
    let err_target_name = target_name.clone();
    let err_files = files.clone();
    let err_result_tx = result_tx.clone();
    thread::Builder::new()
        .name("iroh-sender".to_string())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    crate::logger::push_log("ERROR", &format!("创建 iroh 发送 runtime 失败: {e}"));
                    let _ = result_tx.send(TransferStats {
                        direction: TransferDirection::Send,
                        peer_device: target_name,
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
                let stats = run_iroh_send(
                    target_endpoint_id,
                    target_name,
                    files,
                    &progress_tx,
                    &cancel,
                    local_device_name,
                )
                .await;
                let _ = result_tx.send(stats);
            });
        })
        .map_err(|e| {
            crate::logger::push_log("ERROR", &format!("启动 iroh 发送线程失败: {e}"));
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

/// iroh 发送主逻辑
async fn run_iroh_send(
    target_endpoint_id: String,
    target_name: String,
    files: Vec<PathBuf>,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
    local_device_name: String,
) -> TransferStats {
    let mut stats = TransferStats {
        direction: TransferDirection::Send,
        peer_device: target_name.clone(),
        ..Default::default()
    };

    // 创建发送端 Endpoint
    let endpoint = match Endpoint::bind(presets::N0).await {
        Ok(ep) => ep,
        Err(e) => {
            crate::logger::push_log("ERROR", &format!("创建 iroh Endpoint 失败: {e}"));
            stats.files_failed = files.len() as u64;
            stats.failures = files
                .iter()
                .map(|p| (p.clone(), format!("创建 Endpoint 失败: {e}")))
                .collect();
            return stats;
        }
    };

    // 将主逻辑包裹在内部 async 块，确保所有早退路径后 endpoint.close() 都被调用
    let result = async {
        // G4: endpoint.online() 增加超时，防止 Relay 不可达时永久阻塞
        if tokio::time::timeout(Duration::from_secs(15), endpoint.online())
            .await
            .is_err()
        {
            crate::logger::push_log("WARN", "iroh endpoint.online() 超时(15s)，降级继续");
        }

        // 解析目标 EndpointId
        let endpoint_id: iroh::EndpointId = match target_endpoint_id.parse() {
            Ok(id) => id,
            Err(e) => {
                crate::logger::push_log("ERROR", &format!("解析 EndpointId 失败: {e}"));
                stats.files_failed = files.len() as u64;
                return stats;
            }
        };

        // 连接目标
        crate::logger::push_log("INFO", &format!("正在连接 iroh 对端: {}", target_name));
        let connection = match tokio::time::timeout(
            CONNECT_TIMEOUT,
            endpoint.connect(endpoint_id, ALPN),
        )
        .await
        {
            Ok(Ok(conn)) => conn,
            Ok(Err(e)) => {
                crate::logger::push_log("ERROR", &format!("iroh 连接失败: {e}"));
                stats.files_failed = files.len() as u64;
                stats.failures = files
                    .iter()
                    .map(|p| (p.clone(), format!("连接失败: {e}")))
                    .collect();
                return stats;
            }
            Err(_) => {
                crate::logger::push_log(
                    "ERROR",
                    &format!("iroh 连接超时（{}秒）", CONNECT_TIMEOUT.as_secs()),
                );
                stats.files_failed = files.len() as u64;
                return stats;
            }
        };

        let (mut writer, mut reader) = match connection.open_bi().await {
            Ok(streams) => streams,
            Err(e) => {
                crate::logger::push_log("ERROR", &format!("打开 QUIC 流失败: {e}"));
                stats.files_failed = files.len() as u64;
                return stats;
            }
        };

        crate::logger::push_log("INFO", &format!("已连接到 {}", target_name));

        // 握手
        let protocol_version = super::discovery::PROTOCOL_VERSION;
        if let Err(e) = write_frame(
            &mut writer,
            &TransferMessage::Hello {
                device_name: local_device_name,
                protocol_version,
                auth_token: None,
            },
        )
        .await
        {
            crate::logger::push_log("ERROR", &format!("发送 Hello 失败: {e}"));
            stats.files_failed = files.len() as u64;
            return stats;
        }

        let (peer_accept, peer_version) = match read_frame_timeout(&mut reader, HANDSHAKE_TIMEOUT).await {
            Ok(TransferMessage::Ready { accept, protocol_version: peer_ver, .. }) => (accept, peer_ver),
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
        let _ = writer.finish();
        let _ = tokio::time::timeout(Duration::from_secs(5), connection.closed()).await;

        stats
    }
    .await;

    // G1: 统一在所有早退路径之后关闭 endpoint，防止 socket 与 Relay 会话泄漏
    let _ = endpoint.close().await;

    result
}

/// 发送单个文件（通过 QUIC 流）
#[allow(clippy::too_many_arguments)]
async fn send_one_file(
    reader: &mut iroh::endpoint::RecvStream,
    writer: &mut iroh::endpoint::SendStream,
    path: &PathBuf,
    idx: u64,
    total: u64,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
    use_chunks: bool,
) -> Result<u64> {
    // P2: 去掉发送端的整文件哈希预读（与 Local TCP 发送端一致），分块哈希已保证完整性。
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
        _ => return Err(TransferError::Protocol("期望 Accept 信令".to_string())),
    };

    // 校验续传偏移不超过文件大小，防止恶意/异常对端返回超大 offset 导致 seek 越界
    if resume_offset > meta.size {
        return Err(TransferError::Protocol(format!(
            "续传偏移 {} 超过文件大小 {}",
            resume_offset, meta.size
        )));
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

/// 分块模式发送文件
#[allow(clippy::too_many_arguments)]
async fn send_file_chunked(
    reader: &mut iroh::endpoint::RecvStream,
    writer: &mut iroh::endpoint::SendStream,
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
    let seek_pos = (start_chunk as u64)
        .checked_mul(CHUNK_SIZE)
        .ok_or_else(|| TransferError::Protocol(format!("seek 位置计算溢出: {} * {}", start_chunk, CHUNK_SIZE)))?;
    let mut file = tokio::fs::File::open(path).await?;
    if seek_pos > 0 {
        file.seek(std::io::SeekFrom::Start(seek_pos)).await?;
    }

    let mut buf = vec![0u8; CHUNK_SIZE as usize];
    let mut processed: u64 = seek_pos;
    let mut bytes_sent: u64 = 0;
    let mut last_progress = std::time::Instant::now();

    // P1: 分块流水线 —— 与 Local TCP 发送端相同的窗口化发送策略，掩盖跨网络 RTT。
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
            AsyncWriteExt::write_all(writer, chunk_data).await?;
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
                AsyncWriteExt::write_all(writer, chunk_data).await?;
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
            last_progress = std::time::Instant::now();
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

/// 整文件流式发送（小文件）
#[allow(clippy::too_many_arguments)]
async fn send_file_stream(
    reader: &mut iroh::endpoint::RecvStream,
    writer: &mut iroh::endpoint::SendStream,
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
    let mut last_progress = std::time::Instant::now();
    loop {
        if cancel.is_cancelled() {
            return Err(TransferError::Protocol("发送已取消".to_string()));
        }
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        AsyncWriteExt::write_all(writer, &buf[..n]).await?;
        processed += n as u64;
        if last_progress.elapsed() >= PROGRESS_INTERVAL || processed >= meta.size {
            last_progress = std::time::Instant::now();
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

// === 接收端文件写入（与 server.rs 逻辑一致，适配 QUIC 流类型） ===

/// 分块模式接收文件
async fn receive_file_chunked(
    reader: &mut iroh::endpoint::RecvStream,
    writer: &mut iroh::endpoint::SendStream,
    meta: &FileMeta,
    save_dir: &std::path::Path,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
) -> Result<()> {
    use super::server::resolve_conflict;
    let safe_name = std::path::Path::new(&meta.name)
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "received".to_string());
    let dest = resolve_conflict(save_dir, &safe_name);
    let tmp_path = super::server::part_path_for(&dest);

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

    if let Ok(avail) = super::server::available_space(save_dir) {
        if avail < meta.size {
            return Err(TransferError::InsufficientSpace {
                required: meta.size,
                available: avail,
            });
        }
    }

    let resume_offset = super::server::compute_resume_offset_pub(save_dir, meta);

    write_frame(
        writer,
        &TransferMessage::Accept {
            offset: resume_offset,
        },
    )
    .await?;

    let start_chunk = resume_offset / CHUNK_SIZE;

    // R3: 限制丢弃分块数量，防止恶意对端无限发送 index<start_chunk 的分块（M7）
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

    let mut completed_chunks: Vec<u64> = if resume_offset > 0 {
        let mut chunks = super::server::load_completed_chunks_pub(&tmp_path);
        // G8: 过滤越界索引并去重
        chunks.retain(|&i| i < meta.chunk_count);
        chunks.sort_unstable();
        chunks.dedup();
        chunks
    } else {
        Vec::new()
    };

    // H8: 从 completed_chunks 反推 processed，反映实际已完成字节数（含非连续块）
    // 配合循环内的 contains() 去重，重发的已完成块不会导致 processed 重复计数
    let mut processed: u64 = 0;
    for &idx in &completed_chunks {
        let chunk_start = idx.saturating_mul(CHUNK_SIZE);
        let chunk_len = meta.size.saturating_sub(chunk_start).min(CHUNK_SIZE);
        processed = processed.checked_add(chunk_len).unwrap_or(meta.size);
    }
    let mut last_progress = std::time::Instant::now();

    // G4: 复用单个分块缓冲区，避免每个分块都分配/释放最多 4MB，降低大文件传输的内存抖动。
    let mut chunk_data: Vec<u8> = Vec::with_capacity(CHUNK_SIZE as usize);

    // H1: 若所有分块已完成（崩溃恢复场景），跳过接收循环直接进入哈希校验
    if (completed_chunks.len() as u64) < meta.chunk_count {
    loop {
        if cancel.is_cancelled() {
            super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
            return Err(TransferError::Protocol("接收已取消（可续传）".to_string()));
        }

        let msg = match read_frame_timeout(reader, TRANSFER_TIMEOUT).await {
            Ok(m) => m,
            Err(TransferError::Io(_)) => {
                super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
                return Err(TransferError::Protocol(
                    "连接断开（已保存进度，可续传）".to_string(),
                ));
            }
            Err(TransferError::Timeout) => {
                super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
                return Err(TransferError::Protocol(
                    "读取帧超时（已保存进度，可续传）".to_string(),
                ));
            }
            Err(e) => {
                super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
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
                    // R3: 限制丢弃分块总数，防止恶意对端无限发送已接收分块造成 DoS（M7）
                    discarded_count += 1;
                    if discarded_count > MAX_DISCARDED_CHUNKS {
                        super::server::save_resume_meta_pub(
                            &tmp_path,
                            meta,
                            &completed_chunks,
                        );
                        return Err(TransferError::Protocol(format!(
                            "丢弃分块数超过上限 {}，疑似恶意行为",
                            MAX_DISCARDED_CHUNKS
                        )));
                    }
                    let mut discard_buf = vec![0u8; size as usize];
                    // H2+H3: discard read_exact 增加超时与错误处理；错误时保存续传进度
                    match tokio::time::timeout(
                        READ_DATA_TIMEOUT,
                        reader.read_exact(&mut discard_buf),
                    )
                    .await
                    {
                        Ok(Ok(_)) => {}
                        Ok(Err(e)) => {
                            super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
                            return Err(TransferError::Protocol(format!(
                                "跳过已接收分块 {} 时读取失败: {e}",
                                index
                            )));
                        }
                        Err(_) => {
                            super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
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

                // G4: 复用分块缓冲区（按需 resize，不每次分配 4MB）
                let size_usize = size as usize;
                chunk_data.clear();
                chunk_data.resize(size_usize, 0);
                // G3: 分块数据读取增加超时
                match tokio::time::timeout(
                    READ_DATA_TIMEOUT,
                    AsyncReadExt::read_exact(reader, &mut chunk_data[..]),
                )
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => {
                        super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
                        return Err(TransferError::Protocol(format!(
                            "读取分块 {} 数据失败（已保存进度，可续传）: {e}",
                            index
                        )));
                    }
                    Err(_) => {
                        super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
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
                        super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
                        return Err(TransferError::Protocol(format!(
                            "分块索引 {} 超过分块总数 {}",
                            index, meta.chunk_count
                        )));
                    }
                    let expected_offset = match index.checked_mul(CHUNK_SIZE) {
                        Some(v) => v,
                        None => {
                            super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
                            return Err(TransferError::Protocol(format!(
                                "分块 index {} * CHUNK_SIZE 溢出",
                                index
                            )));
                        }
                    };
                    if offset != expected_offset {
                        super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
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
                            super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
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

                if last_progress.elapsed() >= PROGRESS_INTERVAL || processed >= meta.size {
                    last_progress = std::time::Instant::now();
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
                super::server::save_resume_meta_pub(&tmp_path, meta, &completed_chunks);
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

    writer_file.flush().await?;
    {
        let tmp_sync = tmp_path.clone();
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let f = std::fs::File::open(&tmp_sync)?;
            f.sync_all()
        })
        .await
        .map_err(|e| TransferError::Protocol(format!("fsync 任务失败: {e}")))??;
    }
    drop(writer_file);

    // P2: 去掉接收端整文件哈希复算（分块哈希已逐块校验完整性），直接 rename 交付。
    tokio::fs::rename(&tmp_path, &dest).await?;
    super::server::cleanup_resume_meta(&tmp_path);
    Ok(())
}

/// 整文件流式接收（小文件）
async fn receive_file_stream(
    reader: &mut iroh::endpoint::RecvStream,
    writer: &mut iroh::endpoint::SendStream,
    meta: &FileMeta,
    save_dir: &std::path::Path,
    progress_tx: &crossbeam_channel::Sender<TransferProgress>,
    cancel: &SyncCancel,
) -> Result<()> {
    use super::server::resolve_conflict;
    let safe_name = std::path::Path::new(&meta.name)
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "received".to_string());
    let dest = resolve_conflict(save_dir, &safe_name);
    let tmp_path = super::server::part_path_for(&dest);

    if let Ok(avail) = super::server::available_space(save_dir) {
        if avail < meta.size {
            return Err(TransferError::InsufficientSpace {
                required: meta.size,
                available: avail,
            });
        }
    }

    let resume_offset = super::server::compute_resume_offset_pub(save_dir, meta);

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
    let mut buf = vec![0u8; SEND_BUF_SIZE];
    let mut processed: u64 = resume_offset;
    let mut last_progress = std::time::Instant::now();
    while remaining > 0 {
        if cancel.is_cancelled() {
            // G6: 保留 .part 文件供下次续传，不删除已验证的进度
            return Err(TransferError::Protocol("接收已取消（已保留进度，可续传）".to_string()));
        }
        let to_read = remaining.min(buf.len() as u64) as usize;
        // G3: 数据读取增加超时，防止慢速发送方 DoS
        let n = match tokio::time::timeout(
            READ_DATA_TIMEOUT,
            AsyncReadExt::read_exact(reader, &mut buf[..to_read]),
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
            last_progress = std::time::Instant::now();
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
        let tmp_sync = tmp_path.clone();
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let f = std::fs::File::open(&tmp_sync)?;
            f.sync_all()
        })
        .await
        .map_err(|e| TransferError::Protocol(format!("fsync 任务失败: {e}")))??;
    }
    drop(writer_file);

    // P2: 去掉接收端整文件哈希复算（流式小文件亦直接 rename 交付，完整性由传输层保证）。
    tokio::fs::rename(&tmp_path, &dest).await?;
    super::server::cleanup_resume_meta(&tmp_path);
    Ok(())
}
