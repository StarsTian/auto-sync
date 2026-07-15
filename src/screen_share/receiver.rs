// 屏幕投屏接收方：WebRTC 单连接接收 + 解码 + 渲染
//
// 接收方通过信令 TCP 连接到发送方，交换 SDP Offer/Answer 与 ICE 候选，
// 建立 WebRTC P2P 连接后：
// - 视频轨：TrackRemote.read → VP8 解码 → I420→RGBA → 存入共享帧缓存（供 egui 渲染）
// - 音频轨：TrackRemote.read → Opus 解码 → PCM → cpal 输出流播放
// - 聊天：DataChannel.on_message → ChatMessage → 事件推送
//
// 线程模型：
// - "screen-share-receiver"：主控线程，运行独立 tokio runtime
// - 视频解码 task（tokio::spawn）
// - 音频解码+播放 task（tokio::spawn）

use std::sync::{Arc, Mutex as StdMutex};
use std::thread;

use tokio::sync::oneshot;

use webrtc::api::interceptor_registry::register_default_interceptors;
use webrtc::api::media_engine::MediaEngine;
use webrtc::api::APIBuilder;
use webrtc::data_channel::data_channel_message::DataChannelMessage;
use webrtc::data_channel::RTCDataChannel;
use webrtc::ice_transport::ice_candidate::RTCIceCandidate;
use webrtc::interceptor::registry::Registry;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;
use webrtc::peer_connection::sdp::sdp_type::RTCSdpType;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::rtp_transceiver::rtp_receiver::RTCRtpReceiver;
use webrtc::rtp_transceiver::RTCRtpTransceiver;
use webrtc::track::track_remote::TrackRemote;

use super::chat::ChatMessage;
use super::discovery::ScreenSenderDevice;
use super::error::{Result, ScreenShareError};
use super::signaling::{connect_to_sender, read_signal, write_signal, ScreenSignal};
use super::{make_handle, ScreenShareEvent, ScreenShareHandle};

use crate::sync_engine::SyncCancel;

/// 解码后的视频帧（RGBA 格式，供 egui 纹理渲染）
pub struct VideoFrame {
    pub rgba: Vec<u8>,
    pub width: u32,
    pub height: u32,
}

/// 接收方共享状态：主线程通过此结构读取最新视频帧和发送聊天消息
pub struct ReceiverState {
    /// 最新解码视频帧（UI 线程每帧拉取）
    pub latest_frame: Arc<StdMutex<Option<Arc<VideoFrame>>>>,
    /// 聊天 DataChannel（UI 线程通过 send_chat 发送消息）
    pub chat_channel: Arc<StdMutex<Option<Arc<RTCDataChannel>>>>,
    /// tokio runtime handle：UI 线程通过此 handle spawn 异步发送任务
    /// （send_text 是 async，但 UI 线程不在 tokio runtime 中）
    pub runtime_handle: tokio::runtime::Handle,
}

/// 启动投屏接收方
///
/// 在后台线程中连接到发送方信令服务器，交换 WebRTC 信令，
/// 建立连接后接收视频/音频流并解码。
///
/// # 参数
/// - `sender_device`: 发现到的发送方设备信息
/// - `local_device_name`: 本机设备名
/// - `cancel`: 共享取消标志
/// - `event_tx`: 事件推送通道（接收方线程 → 主线程）
///
/// # 返回
/// (投屏句柄, 接收方共享状态)
pub fn start_receiver(
    sender_device: ScreenSenderDevice,
    local_device_name: String,
    cancel: SyncCancel,
    event_tx: crossbeam_channel::Sender<ScreenShareEvent>,
) -> Result<(ScreenShareHandle, ReceiverState)> {
    let latest_frame: Arc<StdMutex<Option<Arc<VideoFrame>>>> =
        Arc::new(StdMutex::new(None));
    let chat_channel: Arc<StdMutex<Option<Arc<RTCDataChannel>>>> =
        Arc::new(StdMutex::new(None));

    let (stop_tx, stop_rx) = oneshot::channel::<()>();

    // 先创建 tokio runtime，获取 handle 供 ReceiverState 使用
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            return Err(ScreenShareError::WebRTC(format!(
                "创建 tokio runtime 失败: {e}"
            )));
        }
    };
    let runtime_handle = rt.handle().clone();

    let state = ReceiverState {
        latest_frame: latest_frame.clone(),
        chat_channel: chat_channel.clone(),
        runtime_handle,
    };

    let event_tx_clone = event_tx.clone();
    let sender_addr = sender_device.address.clone();
    let sender_port = sender_device.signal_port;
    let sender_name = sender_device.name.clone();

    // 保留 cancel 副本给 make_handle（原 cancel 会被 move 到线程闭包）
    let cancel_for_handle = cancel.clone();

    let handle = thread::Builder::new()
        .name("screen-share-receiver".to_string())
        .spawn(move || {
            // runtime 已在外层创建，此处直接使用
            rt.block_on(async move {
                if let Err(e) = run_receiver(
                    sender_addr,
                    sender_port,
                    sender_name,
                    local_device_name,
                    cancel,
                    event_tx,
                    latest_frame,
                    chat_channel,
                    stop_rx,
                )
                .await
                {
                    let _ = event_tx_clone.try_send(ScreenShareEvent::Error(format!(
                        "接收方运行错误: {e}"
                    )));
                }
            });
        })
        .map_err(|e| ScreenShareError::WebRTC(format!("启动接收方线程失败: {e}")))?;

    Ok((make_handle(stop_tx, handle, cancel_for_handle), state))
}

/// 接收方主逻辑
async fn run_receiver(
    sender_addr: String,
    sender_port: u16,
    sender_name: String,
    local_device_name: String,
    cancel: SyncCancel,
    event_tx: crossbeam_channel::Sender<ScreenShareEvent>,
    latest_frame: Arc<StdMutex<Option<Arc<VideoFrame>>>>,
    chat_channel: Arc<StdMutex<Option<Arc<RTCDataChannel>>>>,
    stop_rx: oneshot::Receiver<()>,
) -> Result<()> {
    // ===== 1. 连接到发送方信令服务器 =====
    crate::logger::push_log(
        "INFO",
        &format!("正在连接到投屏发送方: {} ({}:{})", sender_name, sender_addr, sender_port),
    );

    let (stream, peer_device) = connect_to_sender(sender_addr, sender_port, local_device_name)
        .await?;

    let (signal_reader, signal_writer) = stream.into_split();

    crate::logger::push_log("INFO", &format!("已连接到发送方: {}", peer_device));

    // 发送方设备名通过 Arc 共享给 PeerConnection 状态回调（S5）
    let peer_device = Arc::new(peer_device);

    // ===== 2. 创建 WebRTC PeerConnection =====
    let mut m = MediaEngine::default();
    m.register_default_codecs()
        .map_err(|e| ScreenShareError::WebRTC(format!("注册编解码器失败: {e}")))?;

    let mut registry = Registry::new();
    registry = register_default_interceptors(registry, &mut m)
        .map_err(|e| ScreenShareError::WebRTC(format!("注册拦截器失败: {e}")))?;

    let api = APIBuilder::new()
        .with_media_engine(m)
        .with_interceptor_registry(registry)
        .build();

    let config = RTCConfiguration {
        ice_servers: Vec::new(),
        ..Default::default()
    };

    let pc = api
        .new_peer_connection(config)
        .await
        .map_err(|e| ScreenShareError::WebRTC(format!("创建 PeerConnection 失败: {e}")))?;
    let pc = Arc::new(pc);

    // 注意：webrtc-rs 的 RTCPeerConnection 未实现 Drop trait，
    // 必须显式调用 close() 释放底层 ICE/DTLS/SRTP/SCTP 资源。
    // 将 pc 创建后的逻辑放在内部函数中，确保任何退出路径都执行 close。
    let result = run_receiver_with_pc(
        &pc,
        signal_reader,
        signal_writer,
        cancel,
        peer_device,
        event_tx,
        latest_frame,
        chat_channel,
        stop_rx,
    )
    .await;

    // 统一清理：无论成功还是失败都关闭 PeerConnection
    let _ = pc.close().await;
    if result.is_ok() {
        crate::logger::push_log("INFO", "投屏接收方已停止");
    }
    result
}

/// 接收方主逻辑（PeerConnection 创建后部分）
///
/// 此函数在 pc 创建后调用，所有 `?` 错误返回都由调用方统一 close pc。
async fn run_receiver_with_pc(
    pc: &Arc<RTCPeerConnection>,
    mut signal_reader: tokio::net::tcp::OwnedReadHalf,
    signal_writer: tokio::net::tcp::OwnedWriteHalf,
    cancel: SyncCancel,
    peer_device: Arc<String>,
    event_tx: crossbeam_channel::Sender<ScreenShareEvent>,
    latest_frame: Arc<StdMutex<Option<Arc<VideoFrame>>>>,
    chat_channel: Arc<StdMutex<Option<Arc<RTCDataChannel>>>>,
    mut stop_rx: oneshot::Receiver<()>,
) -> Result<()> {

    // ===== 3. 注册 on_data_channel 回调（接收发送方创建的 DataChannel）=====
    // 不能双方都 create_data_channel：会创建两个独立的 SCTP stream，
    // 各自只在自建的 DC 上注册 on_message，对端发来的消息无人监听。
    // 正确模式：发送方创建 DC，接收方通过 on_data_channel 回调接收。
    let chat_channel_for_dc = chat_channel.clone();
    let event_tx_dc = event_tx.clone();
    pc.on_data_channel(Box::new(move |dc: Arc<RTCDataChannel>| {
        let tx = event_tx_dc.clone();
        let cc = chat_channel_for_dc.clone();
        Box::pin(async move {
            crate::logger::push_log(
                "INFO",
                &format!("收到 DataChannel: label={}", dc.label()),
            );

            // 在收到的 DataChannel 上注册 on_message 回调
            dc.on_message(Box::new(move |msg: DataChannelMessage| {
                let tx = tx.clone();
                Box::pin(async move {
                    if let Ok(text) = String::from_utf8(msg.data.to_vec()) {
                        match serde_json::from_str::<ChatMessage>(&text) {
                            Ok(chat_msg) => {
                                let _ = tx.try_send(ScreenShareEvent::ChatReceived(chat_msg));
                            }
                            Err(e) => {
                                crate::logger::push_log(
                                    "WARN",
                                    &format!("解析 DataChannel 聊天消息失败: {e}"),
                                );
                            }
                        }
                    }
                })
            }));

            // 存储 DataChannel 到共享状态（供主线程通过 send_chat 发送消息）
            if let Ok(mut guard) = cc.lock() {
                *guard = Some(dc);
            } else {
                crate::logger::push_log(
                    "WARN",
                    "chat_channel mutex poisoned，无法存储 DataChannel",
                );
            }
        })
    }));

    // ===== 4. 注册 on_track 回调（视频/音频轨到达时启动解码 task）=====
    let latest_frame_clone = latest_frame.clone();
    let event_tx_track = event_tx.clone();
    let pc_for_track = pc.clone();
    pc.on_track(Box::new(move |track: Arc<TrackRemote>, _receiver: Arc<RTCRtpReceiver>, _transceiver: Arc<RTCRtpTransceiver>| {
        let lf = latest_frame_clone.clone();
        let etx = event_tx_track.clone();
        let pc = pc_for_track.clone();
        let codec = track.codec();
        let mime = codec.capability.mime_type.clone();
        Box::pin(async move {
            if mime.starts_with("video/") {
                crate::logger::push_log("INFO", &format!("收到视频轨: {}", mime));
                tokio::spawn(handle_video_track(track, lf, etx, pc));
            } else if mime.starts_with("audio/") {
                crate::logger::push_log("INFO", &format!("收到音频轨: {}", mime));
                tokio::spawn(handle_audio_track(track, etx));
            }
        })
    }));

    // ===== 5. 注册 on_ice_candidate 回调 =====
    // 本地 ICE 候选通过信令 TCP 发送给发送方
    // 使用 tokio::sync::Mutex 而非 std::sync::Mutex，因为需要在 async 回调中
    // 持有锁跨 .await 调用 write_signal（tokio MutexGuard 是 Send，std 的不是）
    let signal_writer_arc = Arc::new(tokio::sync::Mutex::new(signal_writer));
    pc.on_ice_candidate(Box::new({
        let sw = signal_writer_arc.clone();
        move |candidate: Option<RTCIceCandidate>| {
            let sw = sw.clone();
            Box::pin(async move {
                if let Some(c) = candidate {
                    match c.to_json() {
                        Ok(init) => {
                            match serde_json::to_string(&init) {
                                Ok(json) => {
                                    let signal = ScreenSignal::IceCandidate { candidate: json };
                                    let mut writer = sw.lock().await;
                                    if let Err(e) = write_signal(&mut *writer, &signal).await {
                                        crate::logger::push_log(
                                            "WARN",
                                            &format!("发送 ICE 候选失败: {e}"),
                                        );
                                    }
                                }
                                Err(e) => {
                                    crate::logger::push_log(
                                        "WARN",
                                        &format!("序列化 ICE 候选失败: {e}"),
                                    );
                                }
                            }
                        }
                        Err(e) => {
                            crate::logger::push_log(
                                "WARN",
                                &format!("ICE 候选转 JSON 失败: {e}"),
                            );
                        }
                    }
                }
            })
        }
    }));

    // ===== 6. 注册 on_peer_connection_state_change 回调 =====
    let event_tx_state = event_tx.clone();
    let peer_device_for_cb = peer_device.clone();
    pc.on_peer_connection_state_change(Box::new(move |state: RTCPeerConnectionState| {
        let tx = event_tx_state.clone();
        let peer_device = peer_device_for_cb.clone();
        Box::pin(async move {
            crate::logger::push_log("INFO", &format!("PeerConnection 状态: {state}"));
            match state {
                RTCPeerConnectionState::Connected => {
                    let _ = tx.try_send(ScreenShareEvent::ConnectedToSender {
                        device_name: (*peer_device).clone(),
                    });
                }
                RTCPeerConnectionState::Disconnected
                | RTCPeerConnectionState::Failed
                | RTCPeerConnectionState::Closed => {
                    let _ = tx.try_send(ScreenShareEvent::Disconnected);
                }
                _ => {}
            }
        })
    }));

    // ===== 7. 创建 SDP Offer 并发送给发送方 =====
    let offer = pc
        .create_offer(None)
        .await
        .map_err(|e| ScreenShareError::WebRTC(format!("创建 Offer 失败: {e}")))?;

    pc.set_local_description(offer)
        .await
        .map_err(|e| ScreenShareError::WebRTC(format!("设置本地描述失败: {e}")))?;

    let local_desc = pc
        .local_description()
        .await
        .ok_or_else(|| ScreenShareError::WebRTC("获取本地描述失败".to_string()))?;

    // 通过信令发送 Offer
    {
        let mut writer = signal_writer_arc.lock().await;
        write_signal(
            &mut *writer,
            &ScreenSignal::Offer {
                sdp: local_desc.sdp,
            },
        )
        .await?;
    }

    // ===== 8. 等待 Answer 并设置远端描述 =====
    // 同时监听信令消息（Answer / ICE 候选）和停止信号
    loop {
        if cancel.is_cancelled() {
            crate::logger::push_log("INFO", "接收方收到取消信号，退出");
            break;
        }

        tokio::select! {
            biased;
            _ = &mut stop_rx => {
                crate::logger::push_log("INFO", "接收方收到停止信号，退出");
                break;
            }
            result = read_signal(&mut signal_reader) => {
                match result {
                    Ok(signal) => match signal {
                        ScreenSignal::Answer { sdp } => {
                            let mut answer = RTCSessionDescription::default();
                            answer.sdp_type = RTCSdpType::Answer;
                            answer.sdp = sdp;
                            if let Err(e) = pc.set_remote_description(answer).await {
                                crate::logger::push_log(
                                    "WARN",
                                    &format!("设置远端描述失败: {e}"),
                                );
                            }
                        }
                        ScreenSignal::IceCandidate { candidate } => {
                            match serde_json::from_str::<
                                webrtc::ice_transport::ice_candidate::RTCIceCandidateInit,
                            >(&candidate)
                            {
                                Ok(init) => {
                                    if let Err(e) = pc.add_ice_candidate(init).await {
                                        crate::logger::push_log(
                                            "WARN",
                                            &format!("添加 ICE 候选失败: {e}"),
                                        );
                                    }
                                }
                                Err(e) => {
                                    crate::logger::push_log(
                                        "WARN",
                                        &format!("解析 ICE 候选失败: {e}"),
                                    );
                                }
                            }
                        }
                        ScreenSignal::Chat { text, from, timestamp: _timestamp } => {
                            let msg = ChatMessage::new_with_timestamp(text, from, _timestamp);
                            let _ = event_tx.try_send(ScreenShareEvent::ChatReceived(msg));
                        }
                        ScreenSignal::Bye => {
                            crate::logger::push_log("INFO", "发送方发送 Bye，断开连接");
                            let _ = event_tx.try_send(ScreenShareEvent::Disconnected);
                            break;
                        }
                        _ => {
                            crate::logger::push_log(
                                "DEBUG",
                                &format!("接收方收到非预期信令: {:?}", signal),
                            );
                        }
                    },
                    Err(ScreenShareError::Io(_)) => {
                        crate::logger::push_log("INFO", "信令连接断开");
                        // 信令断开不一定意味着 WebRTC 断开，继续等待
                        break;
                    }
                    Err(e) => {
                        crate::logger::push_log("WARN", &format!("读取信令失败: {e}"));
                        break;
                    }
                }
            }
        }
    }

    // pc.close() 由调用方 run_receiver 统一执行
    Ok(())
}

/// 视频轨处理：读取 RTP 采样 → VP8 解码 → I420→RGBA → 存入帧缓存
///
/// 解码错误时发送 PLI（Picture Loss Indication）请求关键帧。
/// 每秒上报一次接收统计（FPS/码率）。
async fn handle_video_track(
    track: Arc<TrackRemote>,
    latest_frame: Arc<StdMutex<Option<Arc<VideoFrame>>>>,
    event_tx: crossbeam_channel::Sender<ScreenShareEvent>,
    pc: Arc<RTCPeerConnection>,
) {
    let ssrc = track.ssrc();

    // 创建 VP8 解码器
    let mut decoder = match super::video_decoder::Vp8Decoder::new() {
        Ok(d) => d,
        Err(e) => {
            crate::logger::push_log("ERROR", &format!("创建 VP8 解码器失败: {e}"));
            return;
        }
    };

    let mut buf = vec![0u8; 1024 * 1024]; // 1MB 接收缓冲

    // 接收统计
    let mut last_stat_time = std::time::Instant::now();
    let mut frames_since_stat: u32 = 0;
    let mut bytes_since_stat: u64 = 0;
    let mut consecutive_decode_errors: u32 = 0;

    // 连接建立后立即请求关键帧（避免等待首个关键帧到达）
    send_pli(&pc, ssrc).await;
    // PLI 限流：每秒最多发送一次，避免解码错误时 PLI 风暴（M10）
    let mut last_pli_time = std::time::Instant::now();

    loop {
        match track.read(&mut buf).await {
            Ok((packet, _)) => {
                if packet.payload.is_empty() {
                    continue;
                }

                frames_since_stat += 1;
                bytes_since_stat += packet.payload.len() as u64;

                match decoder.decode(&packet.payload) {
                    Ok(decoded_frames) => {
                        for frame in decoded_frames {
                            let rgba = i420_to_rgba(
                                &frame.y,
                                &frame.u,
                                &frame.v,
                                frame.width as usize,
                                frame.height as usize,
                            );
                            let video_frame = VideoFrame {
                                rgba,
                                width: frame.width,
                                height: frame.height,
                            };
                            // 存入共享帧缓存（覆盖旧帧）
                            // 用 Arc 包裹，UI 端可先 clone Arc 再释放锁，减少持锁时间（M3）
                            if let Ok(mut guard) = latest_frame.lock() {
                                *guard = Some(Arc::new(video_frame));
                            }
                            // 通知 UI 拉取新帧
                            let _ = event_tx.try_send(ScreenShareEvent::FrameReady {
                                width: frame.width,
                                height: frame.height,
                            });
                        }
                        consecutive_decode_errors = 0;
                    }
                    Err(e) => {
                        consecutive_decode_errors += 1;
                        crate::logger::push_log(
                            "WARN",
                            &format!("VP8 解码失败(第{consecutive_decode_errors}次): {e}"),
                        );
                        // 解码错误时请求关键帧（限流：每秒最多一次，避免 PLI 风暴）
                        if last_pli_time.elapsed() >= std::time::Duration::from_secs(1) {
                            send_pli(&pc, ssrc).await;
                            last_pli_time = std::time::Instant::now();
                        }
                        if consecutive_decode_errors == 10 {
                            crate::logger::push_log(
                                "WARN",
                                "连续解码失败已达 10 次，持续请求关键帧中",
                            );
                        }
                    }
                }

                // 每秒上报统计
                if last_stat_time.elapsed() >= std::time::Duration::from_secs(1) {
                    let fps = frames_since_stat;
                    let bitrate_kbps = (bytes_since_stat * 8 / 1000) as u32;
                    let _ = event_tx.try_send(ScreenShareEvent::Stats {
                        fps,
                        bitrate_kbps,
                        viewers: 0,
                    });
                    frames_since_stat = 0;
                    bytes_since_stat = 0;
                    last_stat_time = std::time::Instant::now();
                }
            }
            Err(e) => {
                crate::logger::push_log("WARN", &format!("读取视频采样失败: {e}"));
                break;
            }
        }
    }
}

/// 发送 PLI（Picture Loss Indication）请求关键帧
async fn send_pli(pc: &Arc<RTCPeerConnection>, media_ssrc: u32) {
    use webrtc::rtcp::payload_feedbacks::picture_loss_indication::PictureLossIndication;
    let pli = PictureLossIndication {
        sender_ssrc: 0,
        media_ssrc,
    };
    if let Err(e) = pc.write_rtcp(&[Box::new(pli)]).await {
        crate::logger::push_log("WARN", &format!("发送 PLI 失败: {e}"));
    }
}

/// 音频轨处理：读取 RTP 采样 → Opus 解码 → PCM → cpal 播放
///
/// 使用 AudioPlayer 封装 Opus 解码 + cpal 输出流。
/// 空载荷时执行 PLC（丢包补偿）。
async fn handle_audio_track(
    track: Arc<TrackRemote>,
    _event_tx: crossbeam_channel::Sender<ScreenShareEvent>,
) {
    let mut player = match super::audio_decoder::AudioPlayer::new() {
        Ok(p) => p,
        Err(e) => {
            crate::logger::push_log("WARN", &format!("创建音频播放器失败: {e}"));
            return;
        }
    };

    let mut buf = vec![0u8; 1024 * 64]; // 64KB 接收缓冲

    loop {
        match track.read(&mut buf).await {
            Ok((packet, _)) => {
                if packet.payload.is_empty() {
                    // 空载荷：执行 PLC（丢包补偿）
                    let _ = player.decode_plc();
                    continue;
                }
                if let Err(e) = player.play(&packet.payload) {
                    crate::logger::push_log("WARN", &format!("音频播放失败: {e}"));
                }
            }
            Err(e) => {
                crate::logger::push_log("WARN", &format!("读取音频采样失败: {e}"));
                break;
            }
        }
    }
}

/// I420 (YUV 4:2:0) 转 RGBA
///
/// BT.601 色彩空间转换：
///   Y  = 0.299R + 0.587G + 0.114B
///   Cb = -0.169R - 0.331G + 0.500B
///   Cr = 0.500R - 0.419G - 0.081B
// TODO: 逐像素 BT.601 转换在高分辨率下可能成为瓶颈，
// 后续可考虑使用 yuv crate 或 rayon 并行迭代器优化。
fn i420_to_rgba(y: &[u8], u: &[u8], v: &[u8], width: usize, height: usize) -> Vec<u8> {
    let mut rgba = vec![0u8; width * height * 4];
    let y_stride = width;
    let uv_stride = width / 2;

    for j in 0..height {
        for i in 0..width {
            let y_val = y[j * y_stride + i] as i32;
            // 奇数尺寸时 i/2 可能超出 uv_stride 范围导致越界，clamp 到有效区间（N1）
            let uv_x = (i / 2).min(uv_stride.saturating_sub(1));
            let uv_y = (j / 2).min((height / 2).saturating_sub(1));
            let u_val = u[uv_y * uv_stride + uv_x] as i32 - 128;
            let v_val = v[uv_y * uv_stride + uv_x] as i32 - 128;

            // BT.601 转换公式（定点运算）
            let r = (y_val + 1436 * v_val / 1024).clamp(0, 255) as u8;
            let g = (y_val - (352 * u_val + 731 * v_val) / 1024).clamp(0, 255) as u8;
            let b = (y_val + 1815 * u_val / 1024).clamp(0, 255) as u8;

            let idx = (j * width + i) * 4;
            rgba[idx] = r;
            rgba[idx + 1] = g;
            rgba[idx + 2] = b;
            rgba[idx + 3] = 255;
        }
    }

    rgba
}

/// 通过共享状态发送聊天消息
///
/// 主线程调用此函数将聊天消息通过 DataChannel 发送给发送方。
pub fn send_chat(state: &ReceiverState, msg: &ChatMessage) -> Result<()> {
    let dc = {
        // lock 失败（poisoned）时返回错误，不 panic
        let guard = state.chat_channel.lock();
        match guard {
            Ok(g) => g.as_ref().cloned(),
            Err(_) => {
                return Err(ScreenShareError::WebRTC(
                    "chat_channel mutex poisoned".to_string(),
                ));
            }
        }
    };
    let dc = dc.ok_or_else(|| {
        ScreenShareError::WebRTC("DataChannel 尚未建立".to_string())
    })?;
    let json = serde_json::to_string(msg)?;

    // send_text 是 async，但 UI 线程不在 tokio runtime 中。
    // 通过 ReceiverState 中保存的 runtime handle spawn 异步发送任务。
    state.runtime_handle.spawn(async move {
        if let Err(e) = dc.send_text(json).await {
            crate::logger::push_log("WARN", &format!("接收方发送聊天消息失败: {e}"));
        }
    });

    Ok(())
}
