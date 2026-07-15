// 音频解码与播放：Opus 解码 + cpal 输出流
//
// 流程：Opus 码流 → opus::Decoder.decode → PCM i16 → crossbeam channel → cpal 输出流
//
// 与编码端（audio_encoder.rs）镜像：48kHz 立体声 20ms 帧（960 样本/通道）。
//
// 线程模型：
//   - track.read 循环在 tokio task 中，调用 AudioPlayer.play() 解码并推入 channel
//   - cpal 输出流在单独的 "audio-output" 线程中运行，从 channel 拉取 PCM 数据
//   - 解耦避免 cpal 回调阻塞 track.read

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::SampleFormat;
use crossbeam_channel::{bounded, Receiver, Sender, TryRecvError};
use opus::{Channels, Decoder as OpusDecoder};

use super::error::{Result, ScreenShareError};

/// 采样率（与编码端镜像）
const SAMPLE_RATE: u32 = 48000;
/// 每通道样本数（20ms@48kHz）
const FRAME_SIZE: usize = 960;
/// 声道数
const CHANNELS: usize = 2;
/// 单帧 PCM 样本总数（立体声 20ms）
const PCM_FRAME_SIZE: usize = FRAME_SIZE * CHANNELS;

/// 音频播放器：Opus 解码 + cpal 输出
///
/// AudioPlayer 本身是 Send（OpusDecoder 实现了 Send，Sender 实现 Send），
/// cpal::Stream 在单独线程中持有，不跨线程移动。
pub struct AudioPlayer {
    decoder: OpusDecoder,
    pcm_tx: Sender<Vec<i16>>,
    /// audio-output 线程 handle，Drop 时 unpark 唤醒线程使其退出
    output_thread: Option<std::thread::Thread>,
}

impl AudioPlayer {
    /// 创建音频播放器
    ///
    /// 内部启动 "audio-output" 线程运行 cpal 输出流。
    /// 使用系统默认输出设备。
    pub fn new() -> Result<Self> {
        let decoder = OpusDecoder::new(SAMPLE_RATE, Channels::Stereo).map_err(|e| {
            ScreenShareError::AudioDecode(format!("创建 Opus 解码器失败: {e}"))
        })?;

        // 有界队列防止内存积累（32 帧 ≈ 640ms 缓冲）
        let (pcm_tx, pcm_rx) = bounded::<Vec<i16>>(32);

        // 在单独线程中创建并运行 cpal 输出流
        // （cpal::Stream 在某些平台不是 Send，需固定在创建线程中）
        let builder = std::thread::Builder::new()
            .name("audio-output".into());
        let output_thread = builder
            .spawn(move || {
                run_output_stream(pcm_rx);
            })
            .map_err(|e| ScreenShareError::AudioDecode(format!("启动音频输出线程失败: {e}")))?
            .thread()
            .clone();

        Ok(Self {
            decoder,
            pcm_tx,
            output_thread: Some(output_thread),
        })
    }

    /// 解码并播放一个 Opus 包
    ///
    /// `payload` 为 Opus 压缩数据（来自 RTP 包的 payload）。
    pub fn play(&mut self, payload: &[u8]) -> Result<()> {
        let mut pcm = vec![0i16; PCM_FRAME_SIZE];
        let n = self
            .decoder
            .decode(payload, &mut pcm, false)
            .map_err(|e| ScreenShareError::AudioDecode(format!("Opus 解码失败: {e}")))?;
        let total = n * CHANNELS;
        pcm.truncate(total);
        // try_send 防止回调阻塞（队列满时丢弃帧，避免内存积累）
        let _ = self.pcm_tx.try_send(pcm);
        Ok(())
    }

    /// 丢包补偿（PLC）：payload 为空时调用，生成补偿帧
    pub fn decode_plc(&mut self) -> Result<()> {
        let mut pcm = vec![0i16; PCM_FRAME_SIZE];
        let n = self
            .decoder
            .decode(&[], &mut pcm, false)
            .map_err(|e| ScreenShareError::AudioDecode(format!("Opus PLC 失败: {e}")))?;
        let total = n * CHANNELS;
        pcm.truncate(total);
        let _ = self.pcm_tx.try_send(pcm);
        Ok(())
    }
}

/// 在独立线程中运行 cpal 输出流
///
/// 从 channel 拉取 PCM i16 数据，填充到 cpal 输出回调。
/// 如果输出设备配置不是 i16 格式，自动转换（f32 等）。
fn run_output_stream(pcm_rx: Receiver<Vec<i16>>) {
    let host = cpal::default_host();
    let device = match host.default_output_device() {
        Some(d) => d,
        None => {
            crate::logger::push_log("WARN", "音频播放：无可用输出设备");
            return;
        }
    };

    let supported_config = match device.default_output_config() {
        Ok(c) => c,
        Err(e) => {
            crate::logger::push_log("WARN", &format!("音频播放：获取输出配置失败: {e}"));
            return;
        }
    };

    let sample_format = supported_config.sample_format();
    let config: cpal::StreamConfig = supported_config.into();

    // 用 Arc<Mutex<Receiver>> 共享 channel 给回调闭包
    let rx = Arc::new(Mutex::new(pcm_rx));
    // 残余缓冲：保存超出 cpal 输出缓冲剩余空间的样本，避免帧数据被丢弃导致音频断裂
    // I16 与 F32 回调互斥（仅其一被创建），共享同一份 i16 残余缓冲即可
    let residual = Arc::new(Mutex::new(VecDeque::<i16>::new()));

    let stream = match sample_format {
        SampleFormat::I16 => {
            let rx = rx.clone();
            let residual = residual.clone();
            device
                .build_output_stream(
                    &config,
                    move |data: &mut [i16], _: &cpal::OutputCallbackInfo| {
                        fill_from_channel(data, &rx, &residual);
                    },
                    |e| {
                        crate::logger::push_log("WARN", &format!("音频输出流错误: {e}"));
                    },
                    None,
                )
                .map_err(|e| ScreenShareError::AudioDecode(format!("创建输出流失败: {e}")))
        }
        SampleFormat::F32 => {
            let rx = rx.clone();
            let residual = residual.clone();
            device
                .build_output_stream(
                    &config,
                    move |data: &mut [f32], _: &cpal::OutputCallbackInfo| {
                        // 先填充 i16 缓冲，再转为 f32
                        let mut buf = vec![0i16; data.len()];
                        fill_from_channel(&mut buf, &rx, &residual);
                        for (dst, src) in data.iter_mut().zip(buf.iter()) {
                            *dst = *src as f32 / 32768.0;
                        }
                    },
                    |e| {
                        crate::logger::push_log("WARN", &format!("音频输出流错误: {e}"));
                    },
                    None,
                )
                .map_err(|e| ScreenShareError::AudioDecode(format!("创建输出流失败: {e}")))
        }
        _ => Err(ScreenShareError::AudioDecode(format!(
            "不支持的输出格式: {sample_format:?}"
        ))),
    };

    let stream = match stream {
        Ok(s) => s,
        Err(e) => {
            crate::logger::push_log("WARN", &format!("音频播放：创建输出流失败: {e}"));
            return;
        }
    };

    if let Err(e) = stream.play() {
        crate::logger::push_log("WARN", &format!("音频播放：启动输出流失败: {e}"));
        return;
    }

    crate::logger::push_log("INFO", "音频输出流已启动");

    // 保持线程存活：stream drop 后停止播放
    // park 阻塞直到 AudioPlayer Drop 时 unpark 唤醒
    std::thread::park();
    // unpark 后函数返回，stream 被 drop，停止播放并释放音频设备
    crate::logger::push_log("INFO", "音频输出流已停止");
}

impl Drop for AudioPlayer {
    fn drop(&mut self) {
        // pcm_tx drop 后 channel 断开，输出回调将收到空数据（静音）
        // （Sender 的 Drop 自动断开 channel，无需显式操作）
        // unpark 唤醒 audio-output 线程，使其退出 park 并 drop cpal::Stream
        if let Some(t) = self.output_thread.take() {
            t.unpark();
        }
    }
}

/// 从 channel 拉取 PCM i16 数据填充输出缓冲
///
/// 数据不足时填 0（静音），避免音频中断。
///
/// 使用 `residual` 残余缓冲保存上一帧未消费的样本：
/// 当某帧长度超过 cpal 输出缓冲剩余空间时，超出部分存入 `residual`，
/// 下次回调优先消费 `residual`，避免帧数据被丢弃导致音频断裂。
fn fill_from_channel(
    data: &mut [i16],
    rx: &Arc<Mutex<Receiver<Vec<i16>>>>,
    residual: &Arc<Mutex<VecDeque<i16>>>,
) {
    let mut offset = 0;
    let mut res = match residual.lock() {
        Ok(g) => g,
        Err(_) => {
            // residual mutex poisoned，填静音
            for s in data.iter_mut() {
                *s = 0;
            }
            return;
        }
    };

    // 1. 优先消费残余数据
    while offset < data.len() {
        if let Some(sample) = res.pop_front() {
            data[offset] = sample;
            offset += 1;
        } else {
            break;
        }
    }

    // 2. 从 channel 接收新帧
    while offset < data.len() {
        let frame = {
            let rx_guard = match rx.lock() {
                Ok(g) => g,
                Err(_) => {
                    // rx mutex poisoned，剩余填静音
                    for s in &mut data[offset..] {
                        *s = 0;
                    }
                    return;
                }
            };
            rx_guard.try_recv()
        };
        match frame {
            Ok(frame_data) => {
                let remaining = data.len() - offset;
                if frame_data.len() <= remaining {
                    data[offset..offset + frame_data.len()].copy_from_slice(&frame_data);
                    offset += frame_data.len();
                } else {
                    // 放得下的部分拷贝，剩余存入 residual
                    let copy_len = remaining;
                    data[offset..offset + copy_len].copy_from_slice(&frame_data[..copy_len]);
                    offset += copy_len;
                    for &s in &frame_data[copy_len..] {
                        res.push_back(s);
                    }
                    // 残余缓冲上限保护：最多保留 10 帧（960×2×10=19200 样本），
                    // 超过则丢弃最旧样本，防止异常情况下内存无限增长
                    const MAX_RESIDUAL_SAMPLES: usize = 19200;
                    while res.len() > MAX_RESIDUAL_SAMPLES {
                        res.pop_front();
                    }
                }
            }
            Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => {
                // 无数据，剩余填 0（静音）
                while offset < data.len() {
                    data[offset] = 0;
                    offset += 1;
                }
            }
        }
    }
}
