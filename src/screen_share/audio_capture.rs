// 音频捕获模块
//
// 使用 cpal (v0.15) 捕获默认输入设备的音频，输出 PCM 16-bit 交错的采样帧。
//
// 设计要点：
// - 捕获逻辑运行在独立线程 "audio-capture" 中，与项目其他后台任务模式一致
// - 通过 crossbeam 有界通道向下游（音频编码器）投递 AudioFrame
// - 通道满时丢弃帧（try_send），优先保证音频回调线程不被阻塞
// - 支持 i16 / f32 / u16 三种采样格式，统一转换为 i16 输出
// - 线程在 SyncCancel 触发后停止流并退出
//
// cpal v0.15 API 说明：
// - `cpal::default_host()` 返回 `Host`（不可失败）
// - `host.default_input_device()` 返回 `Option<Device>`
// - `device.default_input_config()` 返回 `Result<SupportedStreamConfig, DefaultStreamConfigError>`
// - `device.build_input_stream(&config, data_cb, err_cb, None)` 构建输入流，
//   最后一个参数 `None` 表示使用默认超时
// - 回调签名：`FnMut(&[T], &cpal::InputCallbackInfo) + Send + 'static`
// - Stream 必须 keep-alive，drop 后自动停止采集

use std::time::Duration;

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use crossbeam_channel::Sender;

use super::error::{Result, ScreenShareError};
use super::{PermissionKind, ScreenShareEvent};

// ===== macOS 麦克风权限预检 =====
//
// cpal 的 build_input_stream 在 macOS 上会触发系统麦克风权限弹窗，
// 但被拒绝时错误信息不够明确，且 UI 无法感知。此处通过
// AVCaptureDevice.authorizationStatusForMediaType: 做真正的预检：
// - 0 (notDetermined)：未询问，build_input_stream 会触发系统弹窗
// - 1 (restricted)：受 MDM 等限制，无法授权
// - 2 (denied)：用户已拒绝
// - 3 (authorized)：已授权
// 仅在 denied/restricted 时返回 false，notDetermined 让 cpal 触发弹窗。
//
// AVCaptureDevice authorizationStatusForMediaType: 是 Objective-C 类方法，
// 不能直接作为 C 符号链接，需通过 libobjc 的 objc_msgSend 调用。
#[cfg(target_os = "macos")]
mod macos_mic_permission {
    use std::ffi::CString;
    use std::os::raw::{c_char, c_void};

    extern "C" {
        fn objc_getClass(name: *const c_char) -> *const c_void;
        fn sel_registerName(name: *const c_char) -> *const c_void;
        // objc_msgSend 使用 (*const c_void, SEL, ...) → isize 签名：
        // - 第三个参数 AVMediaType 是 NSString*（64 位指针），传 *const c_void
        // - 返回值 AVAuthorizationStatus 是 NSInteger（isize），不是 u32
        fn objc_msgSend(obj: *const c_void, sel: *const c_void, arg: *const c_void) -> isize;
    }

    // AVFoundation 框架导出的 AVMediaTypeAudio 常量（NSString* 指针）。
    // 旧实现直接传 'soun' 的 four-char code（0x736F756E）作为 u32，
    // 但 authorizationStatusForMediaType: 期望 NSString* 指针，
    // u32 在 64 位寄存器中仅占低 32 位，高 32 位未定义，属于类型不匹配。
    #[link(name = "AVFoundation", kind = "framework")]
    extern "C" {
        static AVMediaTypeAudio: *const c_void;
    }

    /// 返回 true 表示已授权或未决定（允许 cpal 触发系统弹窗）；
    /// 返回 false 表示被拒绝或受限，应向上层报告权限缺失。
    pub fn check_microphone_permission() -> bool {
        unsafe {
            let class_name = CString::new("AVCaptureDevice").unwrap();
            let cls = objc_getClass(class_name.as_ptr());
            if cls.is_null() {
                // 类不存在（极旧 macOS），回退到已授权
                return true;
            }
            let sel_name = CString::new("authorizationStatusForMediaType:").unwrap();
            let sel = sel_registerName(sel_name.as_ptr());
            let status = objc_msgSend(cls, sel, AVMediaTypeAudio);
            // 0=notDetermined, 3=authorized → 允许继续
            // 1=restricted, 2=denied → 报告权限缺失
            status == 0 || status == 3
        }
    }
}

/// 跨平台麦克风权限预检入口。
/// macOS：调用 AVCaptureDevice API 判定；其它平台视为已授权。
#[cfg(target_os = "macos")]
fn preflight_microphone_permission() -> bool {
    macos_mic_permission::check_microphone_permission()
}

#[cfg(not(target_os = "macos"))]
fn preflight_microphone_permission() -> bool {
    true
}

/// 公共麦克风权限预检入口：供 UI 层"重新检测"按钮调用。
///
/// 返回 `true` 表示已授权或未决定（允许 cpal 触发系统弹窗），
/// `false` 表示被拒绝或受限。
pub fn check_microphone_permission() -> bool {
    preflight_microphone_permission()
}

/// 一帧音频数据：PCM 16-bit 交错采样
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct AudioFrame {
    /// PCM 16-bit 交错采样数据（立体声时左右声道交替排列）
    pub samples: Vec<i16>,
    /// 采样率，通常为 48000
    pub sample_rate: u32,
    /// 声道数，通常为 2（立体声）
    pub channels: u16,
}

/// 音频捕获预期配置（实际值以设备默认输入配置为准）
#[allow(dead_code)]
#[derive(Debug, Clone, Copy)]
pub struct AudioCaptureConfig {
    /// 采样率，默认 48000
    pub sample_rate: u32,
    /// 声道数，默认 2（立体声）
    pub channels: u16,
}

impl Default for AudioCaptureConfig {
    fn default() -> Self {
        Self {
            sample_rate: 48_000,
            channels: 2,
        }
    }
}

/// 启动音频捕获线程。
///
/// 在独立线程 "audio-capture" 中通过 cpal 捕获默认输入设备的音频，
/// 将 PCM 16-bit 帧经 `frame_tx` 通道发送给下游（音频编码器）。
/// 线程在 `cancel` 触发后停止流并退出。
///
/// # 参数
/// - `cancel`: 共享取消标志，触发后线程退出
/// - `frame_tx`: 音频帧发送端（建议使用 bounded(4) 通道，满时丢帧）
/// - `event_tx`: 事件通道：麦克风权限缺失等致命错误经此通知主线程
///
/// # 返回
/// 线程句柄。线程内部的设备/配置错误通过日志记录后线程自行退出，
/// 不会通过返回值上报；仅当线程本身无法创建时返回错误。
pub fn start_audio_capture(
    cancel: crate::sync_engine::SyncCancel,
    frame_tx: Sender<AudioFrame>,
    event_tx: crossbeam_channel::Sender<ScreenShareEvent>,
) -> Result<std::thread::JoinHandle<()>> {
    let handle = std::thread::Builder::new()
        .name("audio-capture".to_string())
        .spawn(move || {
            run_audio_capture(cancel, frame_tx, event_tx);
        })
        .map_err(|e| ScreenShareError::AudioCapture(format!("无法启动音频捕获线程: {}", e)))?;
    Ok(handle)
}

/// 音频捕获主逻辑：运行在独立线程中
fn run_audio_capture(
    cancel: crate::sync_engine::SyncCancel,
    frame_tx: Sender<AudioFrame>,
    event_tx: crossbeam_channel::Sender<ScreenShareEvent>,
) {
    // macOS 麦克风权限预检：被拒绝/受限时通知主线程并退出
    if !preflight_microphone_permission() {
        crate::logger::push_log(
            "ERROR",
            "麦克风权限被拒绝，音频捕获已停止（请在系统设置中授权）",
        );
        let _ = event_tx.try_send(ScreenShareEvent::PermissionDenied(
            PermissionKind::Microphone,
        ));
        return;
    }

    // 获取默认音频主机
    let host = cpal::default_host();

    // 获取默认输入设备
    let device = match host.default_input_device() {
        Some(d) => d,
        None => {
            crate::logger::push_log("ERROR", "未找到音频输入设备，音频捕获已停止");
            return;
        }
    };

    // 获取默认输入流配置
    let supported_config = match device.default_input_config() {
        Ok(c) => c,
        Err(e) => {
            crate::logger::push_log(
                "ERROR",
                &format!("获取音频输入配置失败: {}", e),
            );
            return;
        }
    };

    let sample_format = supported_config.sample_format();
    let sample_rate = supported_config.sample_rate().0;
    let channels = supported_config.channels();
    // SupportedStreamConfig → StreamConfig（buffer_size 使用默认值）
    let config: cpal::StreamConfig = supported_config.into();

    crate::logger::push_log(
        "INFO",
        &format!(
            "音频捕获: 采样率={}, 声道={}, 采样格式={:?}",
            sample_rate, channels, sample_format
        ),
    );

    // 构建输入流：根据采样格式分别处理，统一转换为 i16 输出
    let stream = match sample_format {
        cpal::SampleFormat::I16 => {
            let tx = frame_tx.clone();
            device
                .build_input_stream(
                    &config,
                    move |data: &[i16], _: &cpal::InputCallbackInfo| {
                        // 采样率非 48kHz 时，线性插值重采样到 48kHz
                        let samples = if sample_rate != 48_000 {
                            resample_to_48k(data, sample_rate, channels)
                        } else {
                            data.to_vec()
                        };
                        let frame = AudioFrame {
                            samples,
                            sample_rate: 48_000,
                            channels,
                        };
                        // 有界通道满时丢弃帧，保证音频回调不被阻塞
                        let _ = tx.try_send(frame);
                    },
                    stream_error_callback,
                    None,
                )
                .map_err(|e| ScreenShareError::AudioCapture(e.to_string()))
        }
        cpal::SampleFormat::F32 => {
            let tx = frame_tx.clone();
            device
                .build_input_stream(
                    &config,
                    move |data: &[f32], _: &cpal::InputCallbackInfo| {
                        // f32 (-1.0..1.0) → i16，使用 32768.0 缩放并钳位避免越界
                        let samples_i16: Vec<i16> = data
                            .iter()
                            .map(|s| (s * 32768.0).clamp(-32768.0, 32767.0) as i16)
                            .collect();
                        // 采样率非 48kHz 时，线性插值重采样到 48kHz
                        let samples = if sample_rate != 48_000 {
                            resample_to_48k(&samples_i16, sample_rate, channels)
                        } else {
                            samples_i16
                        };
                        let frame = AudioFrame {
                            samples,
                            sample_rate: 48_000,
                            channels,
                        };
                        let _ = tx.try_send(frame);
                    },
                    stream_error_callback,
                    None,
                )
                .map_err(|e| ScreenShareError::AudioCapture(e.to_string()))
        }
        cpal::SampleFormat::U16 => {
            let tx = frame_tx.clone();
            device
                .build_input_stream(
                    &config,
                    move |data: &[u16], _: &cpal::InputCallbackInfo| {
                        // u16 (0..65535) → i16，中心点偏移 32768
                        let samples_i16: Vec<i16> =
                            data.iter().map(|s| (*s as i32 - 32768) as i16).collect();
                        // 采样率非 48kHz 时，线性插值重采样到 48kHz
                        let samples = if sample_rate != 48_000 {
                            resample_to_48k(&samples_i16, sample_rate, channels)
                        } else {
                            samples_i16
                        };
                        let frame = AudioFrame {
                            samples,
                            sample_rate: 48_000,
                            channels,
                        };
                        let _ = tx.try_send(frame);
                    },
                    stream_error_callback,
                    None,
                )
                .map_err(|e| ScreenShareError::AudioCapture(e.to_string()))
        }
        other => {
            crate::logger::push_log(
                "ERROR",
                &format!("不支持的音频采样格式: {:?}", other),
            );
            return;
        }
    };

    // 处理流构建结果
    let stream = match stream {
        Ok(s) => s,
        Err(e) => {
            crate::logger::push_log("ERROR", &format!("构建音频输入流失败: {}", e));
            return;
        }
    };

    // 启动流（stream 必须 keep-alive，否则 drop 后立即停止采集）
    if let Err(e) = stream.play() {
        crate::logger::push_log("ERROR", &format!("启动音频流失败: {}", e));
        return;
    }

    crate::logger::push_log("INFO", "音频捕获已启动");

    // 主循环：等待取消信号，每 20ms 轮询一次
    while !cancel.is_cancelled() {
        std::thread::sleep(Duration::from_millis(20));
    }

    // 取消后 stream 超出作用域自动 drop，停止采集
    crate::logger::push_log("INFO", "音频捕获已停止");
}

/// cpal 流错误回调：将流运行时错误写入日志
///
/// 使用函数指针（而非闭包）作为错误回调，可被多个 build_input_stream 调用复用，
/// 因为 `fn(cpal::StreamError)` 自动满足 `FnMut + Send + 'static` 约束。
fn stream_error_callback(err: cpal::StreamError) {
    crate::logger::push_log("ERROR", &format!("音频流错误: {}", err));
}

/// 线性插值重采样：将交错 PCM 数据从 `sample_rate` 重采样到 48000Hz
///
/// 对每个声道独立做线性插值，按 `ratio = 48000.0 / sample_rate` 计算输出帧数。
/// 简化实现，不使用高质量重采样库，仅满足 Opus 编码器对 48kHz 的要求。
///
/// # 参数
/// - `input`: 交错的 i16 PCM 数据（立体声时为 [L0, R0, L1, R1, ...]）
/// - `sample_rate`: 原始采样率
/// - `channels`: 声道数
///
/// # 返回
/// 重采样到 48kHz 后的 i16 数据
fn resample_to_48k(input: &[i16], sample_rate: u32, channels: u16) -> Vec<i16> {
    if sample_rate == 48_000 || input.is_empty() || channels == 0 {
        return input.to_vec();
    }

    let channels = channels as usize;
    let input_frames = input.len() / channels;
    let ratio = 48_000.0 / sample_rate as f32;
    let output_frames = (input_frames as f32 * ratio).floor() as usize;

    let mut output = Vec::with_capacity(output_frames * channels);

    for i in 0..output_frames {
        // 输出帧 i 对应的输入位置（浮点帧索引）
        let src_pos = i as f32 / ratio;
        let src_idx = src_pos.floor() as usize;
        let frac = src_pos - src_idx as f32;

        // 边界保护：最后一帧时 next_idx 不越界
        let next_idx = (src_idx + 1).min(input_frames - 1);

        for c in 0..channels {
            let s1 = input[src_idx * channels + c] as f32;
            let s2 = input[next_idx * channels + c] as f32;
            let value = s1 * (1.0 - frac) + s2 * frac;
            output.push(value.round().clamp(-32768.0, 32767.0) as i16);
        }
    }

    output
}
