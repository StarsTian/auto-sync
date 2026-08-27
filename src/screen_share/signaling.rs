// 屏幕投屏信令：TCP 信令服务器 / 客户端
//
// 基于 WebRTC 的投屏需要带外信令交换 SDP Offer/Answer 与 ICE 候选。
// 本模块复用文件传输模块的长度前缀 JSON 帧协议：
//   - 4 字节大端长度前缀 + JSON 载荷
//   - `#[serde(tag = "type")]` 内部标签枚举，便于扩展
//
// 信令流：
//   接收方 → 发送方: Hello(设备名, 协议版本)
//   发送方 → 接收方: Welcome(设备名)
//   双向: Offer / Answer / IceCandidate / Chat / Bye
//
// 服务器在独立线程中运行 tokio runtime，监听 0.0.0.0:<随机端口>。
// 每个连接 spawn 一个任务，同时读取远端信令并写入待发送信令（双向）。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Mutex, Semaphore};

use super::error::{Result, ScreenShareError};

/// 帧最大长度（10 MiB），防止恶意超大帧导致 OOM
const MAX_FRAME_LEN: u32 = 10 * 1024 * 1024;

/// 连接超时（10 秒）
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// 端口绑定回传超时（10 秒）
const PORT_RECV_TIMEOUT: Duration = Duration::from_secs(10);

/// 单个对端的待发送信令通道容量（有界，防止恶意对端不发信令导致发送端堆积）
const PER_PEER_SIGNAL_CHANNEL_CAP: usize = 64;

/// 信令服务器最大并发连接数（含未完成握手的连接）
const MAX_CONCURRENT_CONNECTIONS: usize = 32;

/// 所有信令的统一枚举。`type` 字段做内部标签，序列化后形如 `{"type":"hello",...}`。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ScreenSignal {
    /// 接收方 → 发送方：握手，声明本机身份与协议版本
    #[serde(rename = "hello")]
    Hello {
        device_name: String,
        protocol_version: u32,
    },
    /// 发送方 → 接收方：握手应答，回告设备名
    #[serde(rename = "welcome")]
    Welcome { device_name: String },
    /// 接收方 → 发送方：WebRTC SDP Offer
    #[serde(rename = "offer")]
    Offer { sdp: String },
    /// 发送方 → 接收方：WebRTC SDP Answer
    #[serde(rename = "answer")]
    Answer { sdp: String },
    /// 双向：WebRTC ICE 候选
    #[serde(rename = "ice")]
    IceCandidate { candidate: String },
    /// 双向：文字聊天（DataChannel 未建立前走信令兜底）
    #[serde(rename = "chat")]
    Chat {
        text: String,
        from: String,
        timestamp: u64,
    },
    /// 任意一方：关闭连接
    #[serde(rename = "bye")]
    Bye,
}

/// 写一帧信令：4 字节大端长度 + JSON
pub async fn write_signal<W>(w: &mut W, msg: &ScreenSignal) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    let json = serde_json::to_vec(msg)?;
    let len = json.len() as u32;
    if len > MAX_FRAME_LEN {
        return Err(ScreenShareError::Signaling(format!(
            "帧长度 {} 超过上限 {}",
            len, MAX_FRAME_LEN
        )));
    }
    w.write_all(&len.to_be_bytes()).await?;
    w.write_all(&json).await?;
    w.flush().await?;
    Ok(())
}

/// 读一帧信令：先读 4 字节长度，再读对应字节并反序列化
pub async fn read_signal<R>(r: &mut R) -> Result<ScreenSignal>
where
    R: AsyncRead + Unpin,
{
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf);
    if len == 0 {
        return Err(ScreenShareError::Signaling("帧长度为 0".to_string()));
    }
    if len > MAX_FRAME_LEN {
        return Err(ScreenShareError::Signaling(format!(
            "帧长度 {} 超过上限 {}",
            len, MAX_FRAME_LEN
        )));
    }
    let mut buf = vec![0u8; len as usize];
    r.read_exact(&mut buf).await?;
    let msg: ScreenSignal = serde_json::from_slice(&buf)?;
    Ok(msg)
}

/// 信令服务器推送给主线程的事件
#[derive(Debug, Clone)]
pub enum SignalingEvent {
    /// 新对端连接（握手 Hello 收到后推送）
    NewPeer { stream_id: String, device_name: String },
    /// 收到一条信令
    Signal { stream_id: String, signal: ScreenSignal },
    /// 对端断开
    PeerDisconnected { stream_id: String },
    /// 服务器内部错误
    Error(String),
}

/// 对端路由表：stream_id → mpsc 发送端（用于向对端回送信令）
type PeerRoutes = Arc<Mutex<HashMap<String, tokio::sync::mpsc::Sender<ScreenSignal>>>>;

/// 信令服务器句柄：主线程持有，drop 时停止服务
pub struct SignalingServerHandle {
    stop_tx: Option<oneshot::Sender<()>>,
    handle: Option<thread::JoinHandle<()>>,
    /// 对端路由表（用于 send_to 方法）
    routes: PeerRoutes,
}

impl SignalingServerHandle {
    /// 停止信令服务器并等待线程退出
    pub fn stop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }

    /// 向指定 stream_id 的对端发送信令
    ///
    /// 发送方主线程调用此方法将 Answer / ICE 候选 / Welcome / Bye 等信令
    /// 回送给对应接收方。连接已断开时静默忽略。
    /// 使用 try_send 避免在对端消费缓慢时阻塞调用方。
    #[allow(dead_code)]
    pub async fn send_to(&self, stream_id: &str, signal: ScreenSignal) {
        let guard = self.routes.lock().await;
        if let Some(tx) = guard.get(stream_id) {
            let _ = tx.try_send(signal);
        }
    }

    /// 获取可克隆的信令发送器
    ///
    /// 返回一个轻量级的 `SignalingSender`，可安全克隆到 `'static` 回调中使用。
    /// 内部共享路由表的 `Arc` 引用。
    pub fn sender(&self) -> SignalingSender {
        SignalingSender {
            routes: self.routes.clone(),
        }
    }
}

/// 可克隆的信令发送器
///
/// 用于在 WebRTC 回调（如 `on_ice_candidate`）中发送信令给对端，
/// 这些回调要求 `'static` 生命周期，无法持有 `&SignalingServerHandle`。
#[derive(Clone)]
pub struct SignalingSender {
    routes: PeerRoutes,
}

impl SignalingSender {
    /// 向指定 stream_id 的对端发送信令
    pub async fn send_to(&self, stream_id: &str, signal: ScreenSignal) {
        let guard = self.routes.lock().await;
        if let Some(tx) = guard.get(stream_id) {
            let _ = tx.try_send(signal);
        }
    }
}

impl Drop for SignalingServerHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// 信令服务器：在独立线程中监听 TCP，接收信令并转发给主线程
pub struct SignalingServer;

impl SignalingServer {
    /// 启动信令服务器。
    ///
    /// 在 `0.0.0.0:0` 上绑定随机端口，后台线程持有独立 tokio runtime。
    /// `event_tx` 用于将信令事件推送给主线程。
    /// 返回绑定的端口号与服务器句柄（drop 即停止）。
    pub fn start(
        event_tx: crossbeam_channel::Sender<SignalingEvent>,
    ) -> Result<(u16, SignalingServerHandle)> {
        let (port_tx, port_rx) = std::sync::mpsc::channel::<std::result::Result<u16, String>>();
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

        let event_tx = Arc::new(event_tx);
        let id_counter = Arc::new(AtomicU64::new(0));
        let routes: PeerRoutes = Arc::new(Mutex::new(HashMap::new()));
        // 信号量限制并发连接数，防止恶意客户端打开大量连接耗尽内存
        let conn_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));

        let routes_for_handle = routes.clone();

        let handle = thread::Builder::new()
            .name("screen-signaling-server".to_string())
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
                        tokio::select! {
                            biased;
                            _ = &mut stop_rx => break,
                            accept = listener.accept() => {
                                let (stream, _peer) = match accept {
                                    Ok((s, p)) => (s, p),
                                    Err(_) => continue,
                                };
                                if let Err(e) = stream.set_nodelay(true) {
                                    crate::logger::push_log("WARN", &format!("set_nodelay 失败: {e}"));
                                }
                                let event_tx = event_tx.clone();
                                let id_counter = id_counter.clone();
                                let routes = routes.clone();
                                let sem = conn_sem.clone();
                                tokio::spawn(async move {
                                    // 获取信号量许可，超过上限时连接等待或丢弃
                                    let permit = match sem.acquire_owned().await {
                                        Ok(p) => p,
                                        Err(_) => return, // 信号量已关闭
                                    };
                                    handle_signaling_connection(stream, event_tx, id_counter, routes).await;
                                    drop(permit);
                                });
                            }
                        }
                    }
                });
            })
            .map_err(|e| ScreenShareError::Signaling(format!("启动信令服务线程失败: {e}")))?;

        let port = port_rx
            .recv_timeout(PORT_RECV_TIMEOUT)
            .map_err(|_| ScreenShareError::Signaling("信令服务启动超时（10秒）".to_string()))?
            .map_err(ScreenShareError::Signaling)?;

        Ok((
            port,
            SignalingServerHandle {
                stop_tx: Some(stop_tx),
                handle: Some(handle),
                routes: routes_for_handle,
            },
        ))
    }
}

/// 处理单个信令连接：双向读写
///
/// 同时处理：
/// - 从 TCP 读取远端信令 → 转发给主线程（通过 event_tx）
/// - 从 mpsc 通道读取待发送信令 → 写入 TCP（通过 routes 路由）
async fn handle_signaling_connection(
    stream: TcpStream,
    event_tx: Arc<crossbeam_channel::Sender<SignalingEvent>>,
    id_counter: Arc<AtomicU64>,
    routes: PeerRoutes,
) {
    let stream_id = format!("peer-{}", id_counter.fetch_add(1, Ordering::Relaxed));
    let (mut reader, mut writer) = stream.into_split();

    // 为此连接创建待发送信令的 mpsc 通道（有界，防止对端不读信令导致发送端内存堆积）
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<ScreenSignal>(PER_PEER_SIGNAL_CHANNEL_CAP);

    // 首帧期望 Hello，提取设备名后推送 NewPeer
    let first = match tokio::time::timeout(Duration::from_secs(30), read_signal(&mut reader)).await {
        Ok(Ok(m)) => m,
        Ok(Err(e)) => {
            let _ = event_tx.try_send(SignalingEvent::Error(format!(
                "读取首帧信令失败: {e}"
            )));
            return;
        }
        Err(_) => {
            // 读取首帧超时：发送 Bye 并断开连接
            crate::logger::push_log(
                "WARN",
                &format!("读取首帧信令超时（30秒），发送 Bye 并断开连接 ({stream_id})"),
            );
            let _ = write_signal(&mut writer, &ScreenSignal::Bye).await;
            return;
        }
    };

    let device_name = match &first {
        ScreenSignal::Hello {
            device_name,
            protocol_version,
        } => {
            // M7: 校验信令协议版本号
            if *protocol_version != super::discovery::SCREEN_PROTOCOL_VERSION {
                crate::logger::push_log(
                    "WARN",
                    &format!(
                        "协议版本不匹配: 本机 {} / 对端 {}，发送 Bye 并断开连接 ({stream_id})",
                        super::discovery::SCREEN_PROTOCOL_VERSION, protocol_version
                    ),
                );
                let _ = write_signal(&mut writer, &ScreenSignal::Bye).await;
                return;
            }
            // 对端设备名不可信：sanitize 后再用于 UI 展示（#5）
            super::discovery::sanitize_display_name(device_name)
        }
        other => {
            let _ = event_tx.try_send(SignalingEvent::Error(format!(
                "期望 Hello 信令，收到 {:?}",
                other
            )));
            return;
        }
    };

    // 注册路由：允许主线程通过 send_to 向此对端发送信令
    {
        let mut guard = routes.lock().await;
        guard.insert(stream_id.clone(), out_tx);
    }

    let _ = event_tx.try_send(SignalingEvent::NewPeer {
        stream_id: stream_id.clone(),
        device_name: device_name.clone(),
    });

    // 双向循环：select 读取 TCP 输入 + mpsc 待发送信令
    loop {
        tokio::select! {
            // 从 TCP 读取远端信令（30 秒超时，防止对端长时间不发数据导致连接挂起）
            result = tokio::time::timeout(Duration::from_secs(30), read_signal(&mut reader)) => {
                match result {
                    Ok(Ok(signal)) => {
                        let is_bye = matches!(signal, ScreenSignal::Bye);
                        let _ = event_tx.try_send(SignalingEvent::Signal {
                            stream_id: stream_id.clone(),
                            signal,
                        });
                        if is_bye {
                            break;
                        }
                    }
                    Ok(Err(ScreenShareError::Io(_))) => break,
                    Ok(Err(e)) => {
                        let _ = event_tx.try_send(SignalingEvent::Error(format!(
                            "读取信令失败: {e}"
                        )));
                        break;
                    }
                    Err(_) => {
                        // 读取超时：发送 Bye 并断开连接
                        crate::logger::push_log(
                            "WARN",
                            &format!("读取信令超时（30秒），发送 Bye 并断开连接 ({stream_id})"),
                        );
                        let _ = write_signal(&mut writer, &ScreenSignal::Bye).await;
                        break;
                    }
                }
            }
            // 从 mpsc 通道取出待发送信令，写入 TCP
            result = out_rx.recv() => {
                match result {
                    Some(signal) => {
                        if let Err(e) = write_signal(&mut writer, &signal).await {
                            crate::logger::push_log(
                                "WARN",
                                &format!("写入信令失败 ({stream_id}): {e}"),
                            );
                            break;
                        }
                        if matches!(signal, ScreenSignal::Bye) {
                            break;
                        }
                    }
                    None => break, // 发送端被 drop，退出
                }
            }
        }
    }

    // 清理路由表
    {
        let mut guard = routes.lock().await;
        guard.remove(&stream_id);
    }

    let _ = event_tx.try_send(SignalingEvent::PeerDisconnected {
        stream_id: stream_id.clone(),
    });
}

/// 作为接收方连接到投屏发送方的信令服务器
///
/// 完成 Hello/Welcome 握手后返回 TCP 流与发送方设备名，
/// 调用方随后在该流上交换 Offer/Answer/ICE。
pub async fn connect_to_sender(
    address: String,
    port: u16,
    device_name: String,
) -> Result<(TcpStream, String)> {
    // IPv6 地址需要方括号格式（如 [fe80::1]:8080），否则 TcpStream::connect 解析失败
    let addr = if address.contains(':') {
        format!("[{}]:{}", address, port)
    } else {
        format!("{}:{}", address, port)
    };
    let mut stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&addr))
        .await
        .map_err(|_| {
            ScreenShareError::Signaling(format!(
                "连接信令服务器 {} 超时（{}秒）",
                addr,
                CONNECT_TIMEOUT.as_secs()
            ))
        })??;
    if let Err(e) = stream.set_nodelay(true) {
        crate::logger::push_log("WARN", &format!("set_nodelay 失败: {e}"));
    }

    // 发送 Hello
    write_signal(
        &mut stream,
        &ScreenSignal::Hello {
            device_name: device_name.clone(),
            protocol_version: super::discovery::SCREEN_PROTOCOL_VERSION,
        },
    )
    .await?;

    // 等待 Welcome，提取发送方设备名
    let welcome = read_signal(&mut stream).await?;
    let peer_device = match welcome {
        ScreenSignal::Welcome { device_name } => device_name,
        other => {
            return Err(ScreenShareError::Signaling(format!(
                "期望 Welcome 信令，收到 {:?}",
                other
            )));
        }
    };

    Ok((stream, peer_device))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signal_serde_roundtrip() {
        let cases = vec![
            ScreenSignal::Hello {
                device_name: "A".into(),
                protocol_version: 1,
            },
            ScreenSignal::Welcome {
                device_name: "B".into(),
            },
            ScreenSignal::Offer {
                sdp: "v=0...".into(),
            },
            ScreenSignal::Answer {
                sdp: "v=0...".into(),
            },
            ScreenSignal::IceCandidate {
                candidate: "candidate:...".into(),
            },
            ScreenSignal::Chat {
                text: "hi".into(),
                from: "A".into(),
                timestamp: 0,
            },
            ScreenSignal::Bye,
        ];
        for m in cases {
            let json = serde_json::to_string(&m).unwrap();
            let back: ScreenSignal = serde_json::from_str(&json).unwrap();
            let back_json = serde_json::to_string(&back).unwrap();
            assert_eq!(json, back_json);
        }
    }

    #[tokio::test]
    async fn signal_frame_roundtrip() {
        let msg = ScreenSignal::Offer {
            sdp: "v=0\r\no=- 1 1 IN IP4 0.0.0.0\r\n".into(),
        };
        let mut buf = Vec::new();
        write_signal(&mut buf, &msg).await.unwrap();
        let mut cursor = std::io::Cursor::new(buf);
        let back = read_signal(&mut cursor).await.unwrap();
        let a = serde_json::to_string(&msg).unwrap();
        let b = serde_json::to_string(&back).unwrap();
        assert_eq!(a, b);
    }

    #[tokio::test]
    async fn server_start_returns_port() {
        let (tx, _rx) = crossbeam_channel::unbounded::<SignalingEvent>();
        let (port, mut handle) = SignalingServer::start(tx).unwrap();
        assert!(port > 0);
        handle.stop();
    }
}
