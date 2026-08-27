// 屏幕投屏发送方：WebRTC 一对多广播
//
// 基于 webrtc-rs 实现屏幕画面的多 PeerConnection 广播：
// - 共享 TrackLocalStaticSample：同一视频/音频 Track 被多个 PeerConnection 复用，
//   write_sample 自动广播到所有已连接的对端
// - 信令通过 signaling 模块的 TCP 服务器交换 SDP Offer/Answer 与 ICE 候选
// - 文字聊天通过 DataChannel 实时传输
//
// 线程模型：
// - "screen-share-sender"：主控线程，运行独立 tokio runtime，处理信令事件与帧编码
// - "screen-capture"：屏幕捕获线程（capture 模块，crossbeam channel 推送 BGRA 帧）
// - "audio-capture"：音频捕获线程（audio_capture 模块，crossbeam channel 推送 PCM 帧）
//
// 数据流：
//   scrap 捕获 → BGRA Frame → Vp8Encoder → VP8 Sample → video_track.write_sample
//   cpal 捕获 → PCM AudioFrame → OpusAudioEncoder → Opus Sample → audio_track.write_sample
//   write_sample 内部自动向所有 PeerConnection 的 RtpSender 广播

use std::collections::HashMap;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use tokio::sync::{oneshot, Mutex};

use webrtc::api::interceptor_registry::register_default_interceptors;
use webrtc::api::media_engine::MediaEngine;
use webrtc::api::APIBuilder;
use webrtc::data_channel::data_channel_message::DataChannelMessage;
use webrtc::data_channel::RTCDataChannel;
use webrtc::ice_transport::ice_candidate::{RTCIceCandidate, RTCIceCandidateInit};
use webrtc::interceptor::registry::Registry;
use webrtc::media::Sample;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;
use webrtc::peer_connection::sdp::sdp_type::RTCSdpType;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::rtp_transceiver::rtp_codec::RTCRtpCodecCapability;
use webrtc::rtp_transceiver::rtp_sender::RTCRtpSender;
use webrtc::rtcp::payload_feedbacks::picture_loss_indication::PictureLossIndication;
use webrtc::track::track_local::track_local_static_sample::TrackLocalStaticSample;

use super::audio_capture::{start_audio_capture, AudioFrame};
use super::audio_encoder::OpusAudioEncoder;
use super::capture::{start_capture_thread, Frame, ScreenCapturer};
use super::chat::{ChatMessage, CHAT_CHANNEL_LABEL};
use super::error::{Result, ScreenShareError};
use super::signaling::{
    ScreenSignal, SignalingEvent, SignalingServer, SignalingServerHandle, SignalingSender,
};
use super::video_encoder::Vp8Encoder;
use super::{make_handle, ScreenShareEvent, ScreenShareHandle, MAX_VIEWERS};

use crate::sync_engine::SyncCancel;

// ===== 公共类型 =====

/// 发送方控制句柄：主线程持有，用于向所有观众广播聊天消息
///
/// 通过 `send_chat()` 向发送方线程投递消息，发送方线程再通过各 PeerConnection
/// 的 DataChannel 广播给所有已连接的观众。
pub struct SenderControl {
    /// 聊天消息发送端（主线程 → 发送方线程）
    chat_tx: crossbeam_channel::Sender<ChatMessage>,
}

/// 单个对端连接：封装 PeerConnection、聊天 DataChannel 与设备名
struct PeerConn {
    /// WebRTC 对等连接（共享同一 video/audio TrackLocal）
    pc: Arc<RTCPeerConnection>,
    /// 聊天 DataChannel（创建 PeerConnection 时立即建立）
    chat_channel: Option<Arc<RTCDataChannel>>,
    /// 视频 RTP Sender（用于读取对端发来的 RTCP 包，如 PLI 关键帧请求）
    #[allow(dead_code)]
    video_sender: Arc<RTCRtpSender>,
    /// 对端设备名
    device_name: String,
    /// RTCP 读取 task 的 JoinHandle，停止时 abort 以加速退出（H7）
    rtcp_handle: Option<tokio::task::JoinHandle<()>>,
}

// ===== 启动入口 =====

/// 启动投屏发送方
///
/// 在后台线程中运行 WebRTC 发送方逻辑：
/// 1. 启动信令服务器，监听 TCP 端口等待接收方连接
/// 2. 创建共享的视频/音频 TrackLocalStaticSample
/// 3. 启动屏幕捕获与音频捕获线程
/// 4. 主循环：处理信令事件 → 创建 PeerConnection → 编码帧 → write_sample 广播
///
/// # 参数
/// - `device_name`: 本机设备名（用于聊天消息发送者标识与观众列表显示）
/// - `fps`: 目标帧率（如 30）
/// - `bitrate`: VP8 目标码率（bps，如 4_000_000）
/// - `display_idx`: 显示器索引（0 = 主显示器）
/// - `cancel`: 共享取消标志
/// - `event_tx`: 事件推送通道（发送方线程 → 主线程）
///
/// # 返回
/// (信令端口, 投屏句柄, 控制句柄)
pub fn start_sender(
    device_name: String,
    fps: u32,
    bitrate: u32,
    display_idx: usize,
    cancel: SyncCancel,
    event_tx: crossbeam_channel::Sender<ScreenShareEvent>,
) -> Result<(u16, ScreenShareHandle, SenderControl)> {
    // 屏幕捕获提前创建：失败时直接返回错误，不启动信令服务器、不注册 mDNS
    // 避免接收方通过 mDNS 发现发送方后连接被拒绝
    let capturer = ScreenCapturer::new(display_idx, fps)?;

    // 保留 cancel 副本给 make_handle（原 cancel 会被 move 到线程闭包）
    let cancel_for_handle = cancel.clone();

    // 信令事件通道：信令服务器 → 发送方线程（有界，防止信令洪水导致内存堆积）
    let (signal_event_tx, signal_event_rx) = crossbeam_channel::bounded::<SignalingEvent>(64);

    // 启动信令服务器，获取监听端口
    let (port, signal_handle) = SignalingServer::start(signal_event_tx)?;

    // 聊天消息通道：主线程 → 发送方线程（有界 64，用户不会秒级发送上百条消息）
    let (chat_tx, chat_rx) = crossbeam_channel::bounded::<ChatMessage>(64);

    // 停止信号通道
    let (stop_tx, stop_rx) = oneshot::channel::<()>();

    let event_tx_clone = event_tx.clone();
    let sender_device = device_name.clone();

    // 启动发送方后台线程
    let handle = thread::Builder::new()
        .name("screen-share-sender".to_string())
        .spawn(move || {
            // 创建独立 tokio runtime（与项目其他后台任务模式一致）
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = event_tx_clone.try_send(ScreenShareEvent::Error(format!(
                        "创建 tokio runtime 失败: {e}"
                    )));
                    return;
                }
            };
            rt.block_on(async move {
                // 保持信令服务器存活：signal_handle 在此作用域内持有，
                // drop 时会停止信令服务线程。同时传递引用给 run_sender 用于回送信令。
                if let Err(e) = run_sender(
                    sender_device,
                    fps,
                    bitrate,
                    capturer,
                    cancel,
                    event_tx,
                    signal_event_rx,
                    chat_rx,
                    stop_rx,
                    signal_handle,
                )
                .await
                {
                    let _ = event_tx_clone.try_send(ScreenShareEvent::Error(format!(
                        "发送方运行错误: {e}"
                    )));
                }
            });
        })
        .map_err(|e| ScreenShareError::WebRTC(format!("启动发送方线程失败: {e}")))?;

    Ok((
        port,
        make_handle(stop_tx, handle, cancel_for_handle),
        SenderControl { chat_tx },
    ))
}

// ===== 发送方主逻辑 =====

/// 发送方主循环
///
/// 在 tokio runtime 内运行，通过 tokio::select! 多路复用：
/// - 停止信号（oneshot）
/// - 定时器（驱动 crossbeam channel 轮询）
///
/// 每次 tick 轮询以下通道（try_recv 非阻塞）：
/// - 信令事件（NewPeer / Signal / PeerDisconnected）
/// - 视频帧（BGRA → VP8 编码 → write_sample）
/// - 音频帧（PCM → Opus 编码 → write_sample）
/// - 聊天消息（广播到所有 DataChannel）
#[allow(clippy::too_many_arguments)]
async fn run_sender(
    device_name: String,
    fps: u32,
    bitrate: u32,
    capturer: ScreenCapturer,
    cancel: SyncCancel,
    event_tx: crossbeam_channel::Sender<ScreenShareEvent>,
    signal_event_rx: crossbeam_channel::Receiver<SignalingEvent>,
    chat_rx: crossbeam_channel::Receiver<ChatMessage>,
    mut stop_rx: oneshot::Receiver<()>,
    signal_handle: SignalingServerHandle,
) -> Result<()> {
    // ===== 创建共享 TrackLocal =====

    // 共享视频轨道：VP8 编码，track_id = "video"，stream_id = "screen"
    let video_track = Arc::new(TrackLocalStaticSample::new(
        RTCRtpCodecCapability {
            mime_type: "video/vp8".to_string(),
            clock_rate: 90000,
            ..Default::default()
        },
        "video".to_string(),
        "screen".to_string(),
    ));

    // 共享音频轨道：Opus 编码，track_id = "audio"，stream_id = "screen"
    let audio_track = Arc::new(TrackLocalStaticSample::new(
        RTCRtpCodecCapability {
            mime_type: "audio/opus".to_string(),
            clock_rate: 48000,
            channels: 2,
            ..Default::default()
        },
        "audio".to_string(),
        "screen".to_string(),
    ));

    // ===== 信令回送 =====
    // signal_sender 可克隆，用于在 WebRTC 回调中向对端回送信令。
    // signal_handle 保持在此作用域，drop 时停止信令服务。
    let signal_sender = signal_handle.sender();

    // ===== 启动捕获线程 =====

    // 屏幕捕获：bounded(1) 通道，满时丢帧保证实时性
    // capturer 在 start_sender() 中提前创建，失败时不启动信令服务器和 mDNS
    let (frame_tx, frame_rx) = crossbeam_channel::bounded::<Frame>(1);
    let capture_handle = start_capture_thread(
        capturer,
        cancel.clone(),
        frame_tx,
        event_tx.clone(),
    )?;

    // 音频捕获：bounded(4) 通道
    // 音频捕获失败时需清理已启动的屏幕捕获线程，避免资源泄漏
    let (audio_tx, audio_rx) = crossbeam_channel::bounded::<AudioFrame>(4);
    let audio_handle = match start_audio_capture(
        cancel.clone(),
        audio_tx,
        event_tx.clone(),
    ) {
        Ok(h) => h,
        Err(e) => {
            cancel.cancel();
            let _ = capture_handle.join();
            return Err(e);
        }
    };

    // ===== 编码器初始化 =====

    // 视频编码器延迟初始化：首帧到达时已知画面尺寸，再创建 Vp8Encoder
    let mut video_encoder: Option<Vp8Encoder> = None;

    // 音频编码器：固定 48kHz 立体声（与 cpal 默认配置匹配）
    // 失败时必须清理已启动的捕获/音频线程，否则会泄漏屏幕与音频输入设备
    let mut audio_encoder = match OpusAudioEncoder::new(48_000, 2) {
        Ok(enc) => enc,
        Err(e) => {
            cancel.cancel();
            let _ = capture_handle.join();
            let _ = audio_handle.join();
            return Err(e);
        }
    };

    // ===== 对端管理 =====

    // 已连接的对端映射：stream_id → PeerConn
    // 使用 tokio::sync::Mutex 因为需要在 async 上下文中加锁
    let peers: Arc<Mutex<HashMap<String, PeerConn>>> = Arc::new(Mutex::new(HashMap::new()));

    // PLI 信号通道：RTCP 读取 task → 编码循环
    // 收到对端 PLI 请求时通知编码器强制下一帧为关键帧，实现快速画面恢复
    let (pli_tx, pli_rx) = crossbeam_channel::bounded::<()>(16);

    // 帧间隔（用于 Sample.duration 与编码时间戳推算）
    // capture.rs 中有同名私有函数，此处直接内联计算
    let frame_interval = Duration::from_millis(
        1000u64.checked_div(fps as u64).filter(|&v| v > 0).unwrap_or(33),
    );

    // 发送方统计：每秒汇总一次 fps/码率/观众数并推送给主线程
    // （此前发送方从不发 Stats，导致 UI 的"投屏统计"面板始终显示 0）
    let mut stat_last_time = std::time::Instant::now();
    let mut stat_frames: u64 = 0;
    let mut stat_bytes: u64 = 0;

    crate::logger::push_log("INFO", "投屏发送方已启动，等待观众连接...");

    // ===== 主循环 =====
    // 使用 tokio::time::interval 定时器驱动 crossbeam channel 轮询。
    // 停止信号通过 select! 优先响应（biased）。
    let mut ticker = tokio::time::interval(Duration::from_millis(5));

    loop {
        // 检查取消标志（SyncCancel 由主线程在 drop ScreenShareHandle 时触发）
        if cancel.is_cancelled() {
            crate::logger::push_log("INFO", "发送方收到取消信号，退出主循环");
            break;
        }

        tokio::select! {
            biased;
            // 停止信号优先
            _ = &mut stop_rx => {
                crate::logger::push_log("INFO", "发送方收到停止信号，退出主循环");
                break;
            }
            // 定时器触发：轮询所有 crossbeam channel
            _ = ticker.tick() => {
                // ----- 处理信令事件 -----
                while let Ok(ev) = signal_event_rx.try_recv() {
                    handle_signaling_event(
                        ev,
                        &video_track,
                        &audio_track,
                        &peers,
                        &event_tx,
                        &signal_sender,
                        &device_name,
                        &pli_tx,
                        &cancel,
                    )
                    .await;
                }

                // ----- 检查 PLI 关键帧请求 -----
                // 对端通过 RTCP PLI 请求关键帧时（画面丢失/解码失败），
                // 通知编码器在下一帧输出关键帧，实现快速画面恢复
                while pli_rx.try_recv().is_ok() {
                    if let Some(enc) = video_encoder.as_mut() {
                        enc.force_keyframe();
                        crate::logger::push_log("DEBUG", "收到 PLI 请求，强制下一帧为关键帧");
                    }
                }

                // ----- 处理视频帧（每次处理 1 帧，避免长时间阻塞其他任务）-----
                if let Ok(frame) = frame_rx.try_recv() {
                    // 首帧到达时初始化 VP8 编码器
                    if video_encoder.is_none() {
                        match Vp8Encoder::new(frame.width, frame.height, fps, bitrate) {
                            Ok(enc) => {
                                crate::logger::push_log(
                                    "INFO",
                                    &format!(
                                        "VP8 编码器已初始化: {}x{} @ {}fps, {}bps",
                                        frame.width, frame.height, fps, bitrate
                                    ),
                                );
                                video_encoder = Some(enc);
                            }
                            Err(e) => {
                                crate::logger::push_log(
                                    "ERROR",
                                    &format!("初始化 VP8 编码器失败: {e}"),
                                );
                            }
                        }
                    }

                    // 无观众时跳过编码（仍消耗帧防止 channel 积压）
                    let has_viewers = !peers.lock().await.is_empty();
                    if has_viewers {
                        // 编码并广播到所有对端
                        if let Some(enc) = video_encoder.as_mut() {
                            match enc.encode(&frame.data) {
                                Ok(encoded_frames) => {
                                    for ef in encoded_frames {
                                        // 统计：累计帧数与字节数（每秒上报一次）
                                        stat_frames += 1;
                                        stat_bytes += ef.data.len() as u64;

                                        let sample = Sample {
                                            // Vec<u8> → bytes::Bytes（通过 Into 隐式转换）
                                            data: ef.data.into(),
                                            duration: frame_interval,
                                            ..Default::default()
                                        };
                                        if let Err(e) = video_track.write_sample(&sample).await {
                                            crate::logger::push_log(
                                                "WARN",
                                                &format!("写入视频采样失败: {e}"),
                                            );
                                        }
                                    }
                                }
                                Err(e) => {
                                    crate::logger::push_log(
                                        "WARN",
                                        &format!("VP8 编码失败: {e}"),
                                    );
                                }
                            }
                        }
                    }

                    // ----- 发送方统计上报（每秒一次）-----
                    if stat_last_time.elapsed() >= Duration::from_secs(1) {
                        let elapsed_secs =
                            stat_last_time.elapsed().as_secs_f64().max(0.001);
                        let fps = (stat_frames as f64 / elapsed_secs) as u32;
                        // 用 f64 除法避免 elapsed_secs as u64 截断导致码率偏差
                        let bitrate_kbps =
                            (stat_bytes as f64 * 8.0 / 1000.0 / elapsed_secs) as u32;
                        let viewers = peers.lock().await.len() as u32;
                        let _ = event_tx.try_send(ScreenShareEvent::Stats {
                            fps,
                            bitrate_kbps,
                            viewers,
                        });
                        stat_frames = 0;
                        stat_bytes = 0;
                        stat_last_time = std::time::Instant::now();
                    }
                }

                // ----- 处理音频帧（批量处理已就绪的帧）-----
                while let Ok(audio) = audio_rx.try_recv() {
                    // 缓冲式编码：累积 PCM 样本，每凑满 960*channels 个样本输出一个 Opus 包
                    let encoded_packets = audio_encoder.encode_buffered(&audio.samples);
                    for encoded in encoded_packets {
                        let sample = Sample {
                            data: encoded.into(),
                            // Opus 20ms 帧
                            duration: Duration::from_millis(20),
                            ..Default::default()
                        };
                        if let Err(e) = audio_track.write_sample(&sample).await {
                            crate::logger::push_log(
                                "WARN",
                                &format!("写入音频采样失败: {e}"),
                            );
                        }
                    }
                }

                // ----- 处理待发送的聊天消息 -----
                // 主线程通过 SenderControl::chat_tx 发来，广播到所有对端的 DataChannel
                while let Ok(msg) = chat_rx.try_recv() {
                    broadcast_chat(&peers, &msg).await;
                    // 同时回传给主线程显示（发送方自己也能看到自己发的消息）
                    let _ = event_tx.try_send(ScreenShareEvent::ChatReceived(msg));
                }
            }
        }
    }

    // ===== 清理：关闭所有 PeerConnection =====
    let mut peers_guard = peers.lock().await;
    for (sid, mut peer) in peers_guard.drain() {
        // 先取走 RTCP handle，再 close pc（close 后 read_rtcp 会返回错误，task 退出）
        let rtcp_handle = peer.rtcp_handle.take();
        let _ = peer.pc.close().await;
        // abort RTCP task 以加速退出（H7），避免 runtime drop 时延迟
        if let Some(h) = rtcp_handle {
            h.abort();
        }
        crate::logger::push_log("INFO", &format!("已关闭对端连接: {sid}"));
    }
    drop(peers_guard);

    // 触发 cancel 确保 capture/audio 线程退出（ScreenShareHandle::stop 也会触发，此处兜底）
    cancel.cancel();
    // join 捕获线程和音频线程，确保资源释放
    let _ = capture_handle.join();
    let _ = audio_handle.join();

    crate::logger::push_log("INFO", "投屏发送方已停止");
    Ok(())
}

// ===== 信令事件处理 =====

/// 处理单个信令事件
///
/// 根据 SignalingEvent 类型分别处理：
/// - NewPeer：检查观众上限 → 发送 Welcome → 创建 PeerConnection
/// - Signal(Offer)：设置远端描述 → 创建 Answer → 回送
/// - Signal(IceCandidate)：添加远端 ICE 候选
/// - Signal(Bye)：移除对端
/// - Signal(Chat)：信令兜底聊天
/// - PeerDisconnected：移除对端
#[allow(clippy::too_many_arguments)]
async fn handle_signaling_event(
    ev: SignalingEvent,
    video_track: &Arc<TrackLocalStaticSample>,
    audio_track: &Arc<TrackLocalStaticSample>,
    peers: &Arc<Mutex<HashMap<String, PeerConn>>>,
    event_tx: &crossbeam_channel::Sender<ScreenShareEvent>,
    signal_sender: &SignalingSender,
    sender_device: &str,
    pli_tx: &crossbeam_channel::Sender<()>,
    cancel: &SyncCancel,
) {
    match ev {
        // 新对端连接（接收方发送 Hello 后，信令服务器推送此事件）
        SignalingEvent::NewPeer {
            stream_id,
            device_name,
        } => {
            // 先创建 PeerConnection（不持锁），再原子地检查上限 + 插入
            // 避免先检查再插入之间的竞态导致超过 MAX_VIEWERS
            crate::logger::push_log(
                "INFO",
                &format!("新观众连接: {stream_id} ({device_name})"),
            );

            // 创建 PeerConnection（耗时操作，不持锁）
            let peer = match create_peer_connection(
                video_track,
                audio_track,
                peers,
                stream_id.clone(),
                device_name.clone(),
                signal_sender,
                event_tx,
                pli_tx.clone(),
                cancel.clone(),
            )
            .await
            {
                Ok(p) => p,
                Err(e) => {
                    crate::logger::push_log(
                        "ERROR",
                        &format!("创建 PeerConnection 失败: {e}"),
                    );
                    let _ = event_tx.try_send(ScreenShareEvent::Error(format!(
                        "创建 PeerConnection 失败: {e}"
                    )));
                    // 通知对端连接失败
                    signal_sender.send_to(&stream_id, ScreenSignal::Bye).await;
                    return;
                }
            };

            // 原子检查上限 + 插入（持锁时间极短，仅 HashMap 操作）
            {
                let mut guard = peers.lock().await;
                if guard.len() >= MAX_VIEWERS {
                    crate::logger::push_log(
                        "WARN",
                        &format!(
                            "观众数已达上限 ({MAX_VIEWERS})，拒绝新连接: {stream_id} ({device_name})"
                        ),
                    );
                    drop(guard); // 释放锁后再 close，避免持锁跨 await
                    let _ = peer.pc.close().await;
                    signal_sender.send_to(&stream_id, ScreenSignal::Bye).await;
                    let _ = event_tx.try_send(ScreenShareEvent::Error(format!(
                        "观众数已达上限 ({MAX_VIEWERS})，已拒绝新观众: {device_name}"
                    )));
                    return;
                }
                guard.insert(stream_id.clone(), peer);
            }

            // 发送 Welcome 回信（不持锁）
            signal_sender
                .send_to(
                    &stream_id,
                    ScreenSignal::Welcome {
                        device_name: sender_device.to_string(),
                    },
                )
                .await;

            let _ = event_tx.try_send(ScreenShareEvent::ViewerConnected {
                peer_id: stream_id,
                device_name,
            });
        }

        // 收到一条信令
        SignalingEvent::Signal { stream_id, signal } => {
            match signal {
                // 接收方发来 SDP Offer → 创建 Answer 并回送
                ScreenSignal::Offer { sdp } => {
                    // 取出 PeerConnection 的 Arc 引用后立即释放锁，避免持锁 await 导致死锁
                    let pc = {
                        let guard = peers.lock().await;
                        guard.get(&stream_id).map(|p| p.pc.clone())
                    };
                    if let Some(pc) = pc {
                        if let Err(e) =
                            handle_offer(&pc, sdp, signal_sender, &stream_id).await
                        {
                            crate::logger::push_log(
                                "WARN",
                                &format!("处理 Offer 失败 ({stream_id}): {e}"),
                            );
                            // 通知对端处理失败，避免接收方死等 Answer
                            signal_sender.send_to(&stream_id, ScreenSignal::Bye).await;
                        }
                    } else {
                        crate::logger::push_log(
                            "WARN",
                            &format!("收到 Offer 但未找到对端: {stream_id}"),
                        );
                    }
                }

                // 远端 ICE 候选
                ScreenSignal::IceCandidate { candidate } => {
                    let pc = {
                        let guard = peers.lock().await;
                        guard.get(&stream_id).map(|p| p.pc.clone())
                    };
                    if let Some(pc) = pc {
                        // candidate 是 RTCIceCandidateInit 的 JSON 字符串
                        match serde_json::from_str::<RTCIceCandidateInit>(&candidate) {
                            Ok(init) => {
                                if let Err(e) = pc.add_ice_candidate(init).await {
                                    crate::logger::push_log(
                                        "WARN",
                                        &format!("添加 ICE 候选失败 ({stream_id}): {e}"),
                                    );
                                }
                            }
                            Err(e) => {
                                crate::logger::push_log(
                                    "WARN",
                                    &format!("解析 ICE 候选 JSON 失败 ({stream_id}): {e}"),
                                );
                            }
                        }
                    }
                }

                // 对端主动断开
                ScreenSignal::Bye => {
                    crate::logger::push_log(
                        "INFO",
                        &format!("对端发送 Bye，断开连接: {stream_id}"),
                    );
                    remove_peer(peers, &stream_id, event_tx).await;
                }

                // 信令通道兜底聊天（DataChannel 未建立时通过 TCP 传递）
                ScreenSignal::Chat { text, from, timestamp: _timestamp } => {
                    // 忽略对端时间戳，使用本地时间防止伪造（#6）
                    let msg = ChatMessage::new(text, from);
                    let _ = event_tx.try_send(ScreenShareEvent::ChatReceived(msg));
                }

                // Hello / Welcome / Answer 在发送方不应出现，忽略
                _ => {
                    crate::logger::push_log(
                        "DEBUG",
                        &format!("发送方收到非预期信令 ({stream_id}): {:?}", signal),
                    );
                }
            }
        }

        // 对端 TCP 连接断开
        SignalingEvent::PeerDisconnected { stream_id } => {
            remove_peer(peers, &stream_id, event_tx).await;
        }

        // 信令服务器内部错误
        SignalingEvent::Error(msg) => {
            crate::logger::push_log("WARN", &format!("信令服务器错误: {msg}"));
            let _ = event_tx.try_send(ScreenShareEvent::Error(format!("信令错误: {msg}")));
        }
    }
}

// ===== PeerConnection 创建 =====

/// 创建 PeerConnection
///
/// 流程：
/// 1. 创建 MediaEngine，注册默认编解码器（含 VP8 / Opus）
/// 2. 创建 InterceptorRegistry，注册默认拦截器（NACK / RTCP 等）
/// 3. 构建 API（MediaEngine + Interceptor）
/// 4. 创建 PeerConnection（空 ICE 服务器，仅使用 host 候选，适合局域网）
/// 5. 添加共享的视频和音频轨道
/// 6. 创建聊天 DataChannel
/// 7. 注册回调：on_ice_candidate / on_peer_connection_state_change
#[allow(clippy::too_many_arguments)]
async fn create_peer_connection(
    video_track: &Arc<TrackLocalStaticSample>,
    audio_track: &Arc<TrackLocalStaticSample>,
    peers: &Arc<Mutex<HashMap<String, PeerConn>>>,
    stream_id: String,
    device_name: String,
    signal_sender: &SignalingSender,
    event_tx: &crossbeam_channel::Sender<ScreenShareEvent>,
    pli_tx: crossbeam_channel::Sender<()>,
    cancel: SyncCancel,
) -> Result<PeerConn> {
    // --- MediaEngine：注册默认编解码器 ---
    let mut m = MediaEngine::default();
    m.register_default_codecs()
        .map_err(|e| ScreenShareError::WebRTC(format!("注册编解码器失败: {e}")))?;

    // --- InterceptorRegistry：注册默认拦截器（NACK 重传、RTCP 反馈等）---
    let mut registry = Registry::new();
    registry = register_default_interceptors(registry, &mut m)
        .map_err(|e| ScreenShareError::WebRTC(format!("注册拦截器失败: {e}")))?;

    // --- 构建 API ---
    let api = APIBuilder::new()
        .with_media_engine(m)
        .with_interceptor_registry(registry)
        .build();

    // --- RTCConfiguration：空 ICE 服务器（局域网内仅使用 host 候选）---
    let config = RTCConfiguration {
        ice_servers: Vec::new(),
        ..Default::default()
    };

    // --- 创建 PeerConnection ---
    let pc = api
        .new_peer_connection(config)
        .await
        .map_err(|e| ScreenShareError::WebRTC(format!("创建 PeerConnection 失败: {e}")))?;
    let pc = Arc::new(pc);

    // --- 添加共享视频轨道 ---
    // 保存 video_sender 用于读取对端发来的 RTCP 包（如 PLI 关键帧请求）
    let video_sender = pc
        .add_track(video_track.clone())
        .await
        .map_err(|e| ScreenShareError::WebRTC(format!("添加视频轨道失败: {e}")))?;

    // --- 添加共享音频轨道 ---
    pc.add_track(audio_track.clone())
        .await
        .map_err(|e| ScreenShareError::WebRTC(format!("添加音频轨道失败: {e}")))?;

    // --- 创建聊天 DataChannel ---
    // 发送方主动创建 DataChannel，接收方通过 on_data_channel 接收。
    // DataChannel 在 WebRTC 连接建立后自动转为 open 状态。
    let chat_dc = pc
        .create_data_channel(CHAT_CHANNEL_LABEL, None)
        .await
        .map_err(|e| ScreenShareError::WebRTC(format!("创建 DataChannel 失败: {e}")))?;

    // DataChannel on_message：接收对端发来的聊天消息
    let event_tx_dc = event_tx.clone();
    chat_dc.on_message(Box::new(move |msg: DataChannelMessage| {
        let tx = event_tx_dc.clone();
        Box::pin(async move {
            // 尝试将收到的字节流解析为 JSON 聊天消息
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

    // --- on_ice_candidate：收集本地 ICE 候选并通过信令发送给对端 ---
    let signal_sender_ice = signal_sender.clone();
    let stream_id_ice = stream_id.clone();
    pc.on_ice_candidate(Box::new(move |candidate: Option<RTCIceCandidate>| {
        let sender = signal_sender_ice.clone();
        let sid = stream_id_ice.clone();
        Box::pin(async move {
            if let Some(c) = candidate {
                // RTCIceCandidate → RTCIceCandidateInit → JSON 字符串
                match c.to_json() {
                    Ok(init) => {
                        match serde_json::to_string(&init) {
                            Ok(json) => {
                                sender
                                    .send_to(
                                        &sid,
                                        ScreenSignal::IceCandidate { candidate: json },
                                    )
                                    .await;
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
    }));

    // --- on_peer_connection_state_change：通知主线程连接状态变化 ---
    let event_tx_state = event_tx.clone();
    let stream_id_state = stream_id.clone();
    let peers_state = peers.clone();
    pc.on_peer_connection_state_change(Box::new(move |state: RTCPeerConnectionState| {
        let tx = event_tx_state.clone();
        let sid = stream_id_state.clone();
        let peers_inner = peers_state.clone();
        Box::pin(async move {
            crate::logger::push_log(
                "INFO",
                &format!("PeerConnection 状态变更 ({sid}): {state}"),
            );
            match state {
                RTCPeerConnectionState::Connected => {
                    // 连接已建立，无需额外通知（NewPeer 时已通知 ViewerConnected）
                }
                RTCPeerConnectionState::Failed => {
                    // Failed 状态：异步移除对端并关闭 PeerConnection
                    // 回调本身非 async 上下文，无法直接 await，通过 tokio::spawn 处理
                    let peers_clone = peers_inner.clone();
                    let sid_clone = sid.clone();
                    tokio::spawn(async move {
                        let removed = peers_clone.lock().await.remove(&sid_clone);
                        if let Some(mut peer) = removed {
                            let rtcp_handle = peer.rtcp_handle.take();
                            let _ = peer.pc.close().await;
                            if let Some(h) = rtcp_handle {
                                h.abort();
                            }
                            crate::logger::push_log(
                                "INFO",
                                &format!("Failed 状态已清理对端: {sid_clone}"),
                            );
                        }
                    });
                    let _ = tx.try_send(ScreenShareEvent::ViewerDisconnected { peer_id: sid });
                }
                RTCPeerConnectionState::Disconnected
                | RTCPeerConnectionState::Closed => {
                    let _ = tx.try_send(ScreenShareEvent::ViewerDisconnected { peer_id: sid });
                }
                _ => {}
            }
        })
    }));

    // --- spawn RTCP 读取 task：监听对端 PLI 请求 ---
    // 收到 PLI 时通过通道通知编码循环调用 force_keyframe()，实现快速关键帧恢复。
    // 同时监听 cancel 标志，确保发送方停止或对端移除时 task 能及时退出，
    // 不依赖 webrtc-rs 在 pc.close() 后 read_rtcp 是否返回错误。
    let pli_tx_for_rtcp = pli_tx.clone();
    let sid_for_rtcp = stream_id.clone();
    let video_sender_for_rtcp = Arc::clone(&video_sender);
    let cancel_for_rtcp = cancel.clone();
    let rtcp_handle = tokio::spawn(async move {
        loop {
            // cancel 检查：发送方停止时立即退出
            if cancel_for_rtcp.is_cancelled() {
                break;
            }
            // 用 select! 让 read_rtcp 与超时竞争，超时后回到顶部重新检查 cancel，
            // 避免对端移除后 read_rtcp 永久阻塞导致 task 泄漏
            tokio::select! {
                result = video_sender_for_rtcp.read_rtcp() => {
                    match result {
                        Ok((packets, _)) => {
                            for pkt in &packets {
                                if pkt.as_any().downcast_ref::<PictureLossIndication>().is_some() {
                                    let _ = pli_tx_for_rtcp.try_send(());
                                    break; // 一批 RTCP 包中只需通知一次
                                }
                            }
                        }
                        Err(_) => {
                            crate::logger::push_log(
                                "DEBUG",
                                &format!("RTCP 读取结束，对端可能已断开: {sid_for_rtcp}"),
                            );
                            break;
                        }
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(500)) => {
                    // 超时后回到循环顶部重新检查 cancel
                }
            }
        }
    });

    Ok(PeerConn {
        pc,
        chat_channel: Some(chat_dc),
        video_sender,
        device_name,
        rtcp_handle: Some(rtcp_handle),
    })
}

// ===== SDP Offer 处理 =====

/// 处理接收方发来的 SDP Offer
///
/// 流程：
/// 1. 设置远端描述（Offer SDP）
/// 2. 创建 Answer
/// 3. 设置本地描述（Answer）
/// 4. 通过信令通道将 Answer SDP 回送给对端
async fn handle_offer(
    pc: &Arc<RTCPeerConnection>,
    sdp: String,
    signal_sender: &SignalingSender,
    stream_id: &str,
) -> Result<()> {
    // 构造远端 Offer 描述
    // 注意：RTCSessionDescription 有 pub(crate) parsed 字段，需用 default() 再赋值
    let mut offer = RTCSessionDescription::default();
    offer.sdp_type = RTCSdpType::Offer;
    offer.sdp = sdp;

    // 设置远端描述
    pc.set_remote_description(offer)
        .await
        .map_err(|e| ScreenShareError::WebRTC(format!("设置远端描述失败: {e}")))?;

    // 创建 Answer
    let answer = pc
        .create_answer(None)
        .await
        .map_err(|e| ScreenShareError::WebRTC(format!("创建 Answer 失败: {e}")))?;

    // 设置本地描述
    pc.set_local_description(answer)
        .await
        .map_err(|e| ScreenShareError::WebRTC(format!("设置本地描述失败: {e}")))?;

    // 获取本地描述（包含完整 SDP，可能被 ICE/DTLS 回调修改过）
    let local_desc = pc
        .local_description()
        .await
        .ok_or_else(|| ScreenShareError::WebRTC("获取本地描述失败".to_string()))?;

    // 通过信令通道回送 Answer
    signal_sender
        .send_to(
            stream_id,
            ScreenSignal::Answer {
                sdp: local_desc.sdp,
            },
        )
        .await;

    Ok(())
}

// ===== 聊天广播 =====

/// 向所有已连接对端广播聊天消息
///
/// 遍历 peers 中每个 PeerConn 的 chat_channel，通过 DataChannel.send_text 发送 JSON。
/// 单个发送失败仅记录日志，不影响其他对端。
async fn broadcast_chat(
    peers: &Arc<Mutex<HashMap<String, PeerConn>>>,
    msg: &ChatMessage,
) {
    // 序列化聊天消息为 JSON
    let json = match serde_json::to_string(msg) {
        Ok(j) => j,
        Err(e) => {
            crate::logger::push_log("WARN", &format!("序列化聊天消息失败: {e}"));
            return;
        }
    };

    // 先克隆所有 DataChannel 的 Arc 引用后释放锁，避免持锁跨 await 导致死锁。
    // 如果持锁期间某个 send_text 因网络问题阻塞，会阻塞所有需要访问 peers 的操作
    // （如 NewPeer、remove_peer、handle_offer 等），造成整个发送方卡死。
    let dcs: Vec<Arc<RTCDataChannel>> = {
        let guard = peers.lock().await;
        guard
            .values()
            .filter_map(|p| p.chat_channel.clone())
            .collect()
    };

    for dc in dcs {
        if let Err(e) = dc.send_text(json.clone()).await {
            crate::logger::push_log(
                "WARN",
                &format!("通过 DataChannel 发送聊天消息失败: {e}"),
            );
        }
    }
}

/// 移除对端连接并通知主线程
///
/// 从 peers HashMap 中移除指定 stream_id 的 PeerConn，
/// 关闭 PeerConnection，并推送 ViewerDisconnected 事件。
async fn remove_peer(
    peers: &Arc<Mutex<HashMap<String, PeerConn>>>,
    stream_id: &str,
    event_tx: &crossbeam_channel::Sender<ScreenShareEvent>,
) {
    // 从映射中移除并关闭 PeerConnection
    let removed = peers.lock().await.remove(stream_id);
    if let Some(peer) = removed {
        let _ = peer.pc.close().await;
        crate::logger::push_log(
            "INFO",
            &format!("对端已断开: {stream_id} ({})", peer.device_name),
        );
    }
    // 通知主线程
    let _ = event_tx.try_send(ScreenShareEvent::ViewerDisconnected {
        peer_id: stream_id.to_string(),
    });
}

// ===== 公共 API =====

/// 通过控制句柄向所有观众广播聊天消息
///
/// 主线程调用此函数将聊天消息投递到发送方线程，
/// 发送方线程在主循环中通过 broadcast_chat 广播到所有 DataChannel。
pub fn send_chat(handle: &SenderControl, msg: ChatMessage) -> Result<()> {
    handle
        .chat_tx
        .try_send(msg)
        .map_err(|e| ScreenShareError::WebRTC(format!("发送聊天消息失败: {e}")))
}

// ===== 辅助函数 =====
