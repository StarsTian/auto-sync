// 音频编码：使用 opus/libopus 进行 Opus 编码
//
// 输入：PCM i16 交错采样（立体声时为 [L0, R0, L1, R1, ...]）
// 输出：Opus 压缩字节流
//
// 帧大小：20ms 帧 @ 48kHz = 960 样本（每通道），
// 立体声时单帧 PCM 输入为 960*2 = 1920 个 i16 值。

use opus::{Application, Channels, Encoder as OpusEncoder};

use super::error::{Result, ScreenShareError};

/// Opus 编码单帧输出缓冲上限（libopus 单包最大约 1275 字节，预留余量）
const MAX_ENCODED_PACKET_SIZE: usize = 4000;

/// Opus 音频编码器
pub struct OpusAudioEncoder {
    encoder: OpusEncoder,
    /// 帧大小（每通道样本数），20ms @ 48kHz = 960
    frame_size: usize,
    /// 声道数（原始 u16 值，用于计算单帧总样本数 = frame_size * channels）
    channels: u16,
    /// PCM 样本缓冲区：累积输入样本，达到一帧大小后编码
    pcm_buffer: Vec<i16>,
}

impl OpusAudioEncoder {
    /// 创建 Opus 编码器
    ///
    /// `sample_rate` 采样率（如 48000）
    /// `channels` 声道数：2 → Stereo，其他 → Mono
    pub fn new(sample_rate: u32, channels: u16) -> Result<Self> {
        // 保存原始声道数用于缓冲帧大小计算
        let channels_count = channels;
        let channels = if channels >= 2 {
            Channels::Stereo
        } else {
            Channels::Mono
        };

        let encoder = OpusEncoder::new(sample_rate, channels, Application::Audio).map_err(|e| {
            ScreenShareError::AudioEncode(format!("创建 Opus 编码器失败: {e}"))
        })?;

        // 20ms 帧的样本数：sample_rate / 50（48kHz → 960）
        let frame_size = (sample_rate as usize) / 50;

        Ok(Self {
            encoder,
            frame_size,
            channels: channels_count,
            pcm_buffer: Vec::new(),
        })
    }

    /// 编码一帧 PCM（i16 交错）为 Opus 字节流
    ///
    /// `pcm` 应包含 frame_size * channels 个 i16 样本。
    pub fn encode(&mut self, pcm: &[i16]) -> Result<Vec<u8>> {
        let encoded = self
            .encoder
            .encode_vec(pcm, MAX_ENCODED_PACKET_SIZE)
            .map_err(|e| ScreenShareError::AudioEncode(format!("Opus 编码失败: {e}")))?;
        Ok(encoded)
    }

    /// 缓冲式编码：将输入 PCM 样本追加到内部缓冲区，
    /// 循环消费 `frame_size * channels` 个样本编码为 Opus 包。
    ///
    /// cpal 回调产生的样本数由设备缓冲区决定（如 512），
    /// 而 Opus 编码器需要固定 960 样本/通道（20ms@48kHz）。
    /// 本方法累积样本直到凑满一帧再编码，解决帧大小不匹配问题。
    ///
    /// 返回 0 或多个 Opus 编码包（每个包对应一个 20ms 帧）。
    /// 编码单个帧失败时跳过该帧并记录日志，不影响后续帧。
    pub fn encode_buffered(&mut self, pcm: &[i16]) -> Vec<Vec<u8>> {
        // 将输入样本追加到缓冲区
        self.pcm_buffer.extend_from_slice(pcm);

        // 单帧总样本数 = 每通道样本数 × 声道数
        let frame_total = self.frame_size * self.channels as usize;
        let mut packets = Vec::new();

        // 循环消费完整帧进行编码
        while self.pcm_buffer.len() >= frame_total {
            let frame: Vec<i16> = self.pcm_buffer.drain(..frame_total).collect();
            match self.encode(&frame) {
                Ok(encoded) => packets.push(encoded),
                Err(e) => {
                    crate::logger::push_log("WARN", &format!("Opus 编码失败: {e}"));
                }
            }
        }

        packets
    }

    /// 返回帧大小（每通道样本数），48kHz 下为 960（对应 20ms）
    #[allow(dead_code)]
    pub fn frame_size(&self) -> usize {
        self.frame_size
    }
}
