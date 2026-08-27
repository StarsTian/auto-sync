// 视频编码：使用 vpx-encode/libvpx 进行 VP8 编码
//
// 流程：BGRA 帧 → I420 (YUV 4:2:0) → VP8 编码 → EncodedFrame
// BGRA→I420 转换采用 BT.601 亮度/色度公式，4:2:0 下采样对 2x2 像素块取平均。
//
// vpx-encode crate 提供 Rust 安全包装：
//   - Config { width, height, timebase, bitrate(kbps), codec }
//   - Encoder::new(Config) → Encoder
//   - encoder.encode(pts: i64, i420_data: &[u8]) → Packets 迭代器
//   - Frame { data: &[u8], key: bool, pts: i64 }

use vpx_encode::{Config, Encoder, VideoCodecId};

use super::error::{Result, ScreenShareError};

/// 编码后的视频帧
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct EncodedFrame {
    /// VP8 压缩数据
    pub data: Vec<u8>,
    /// 是否为关键帧
    pub key_frame: bool,
    /// 时间戳（毫秒）
    pub timestamp: u64,
}

/// VP8 编码器
pub struct Vp8Encoder {
    encoder: Encoder,
    width: usize,
    height: usize,
    fps: u32,
    #[allow(dead_code)]
    target_bitrate: u32,
    frame_count: u64,
    /// 编码器配置，用于重建编码器以强制关键帧
    config: Config,
    /// 标记下一帧需要强制关键帧（PLI 请求）
    pending_keyframe: bool,
    /// 关键帧间隔计数器
    keyframe_interval: u64,
    /// 最大关键帧间隔（帧数），如 300 帧 = 10 秒@30fps
    max_keyframe_interval: u64,
    /// 复用的 I420 缓冲区（每帧 3.1MB@1080p），避免 per-frame 分配
    i420_buf: Vec<u8>,
}

impl Vp8Encoder {
    /// 创建 VP8 编码器
    ///
    /// `width` / `height` 画面尺寸
    /// `fps` 目标帧率（同时作为 timebase 分母）
    /// `bitrate` 目标码率（bps，内部转为 kbps 供 vpx-encode 使用）
    pub fn new(width: usize, height: usize, fps: u32, bitrate: u32) -> Result<Self> {
        let config = Config {
            width: width as std::os::raw::c_uint,
            height: height as std::os::raw::c_uint,
            // timebase = [分子, 分母]，1/fps 表示每帧的时间增量
            timebase: [1, fps as std::os::raw::c_int],
            // vpx-encode 的 bitrate 单位是 kbps
            bitrate: (bitrate / 1000).max(1) as std::os::raw::c_uint,
            codec: VideoCodecId::VP8,
        };

        let encoder = Encoder::new(config).map_err(|e| {
            ScreenShareError::VideoEncode(format!("创建 VP8 编码器失败: {e}"))
        })?;

        Ok(Self {
            encoder,
            width,
            height,
            fps,
            target_bitrate: bitrate,
            frame_count: 0,
            // 保存配置用于后续重建编码器（强制关键帧）
            config,
            pending_keyframe: false,
            keyframe_interval: 0,
            // 900 帧 ≈ 30 秒@30fps，作为定时关键帧的最大间隔。
            // vpx-encode 0.6 不暴露 force_keyframe API，重建编码器会丢失码率控制状态，
            // 定时关键帧间隔过长会导致长时间无关键帧（新观众无法解码），
            // 过短会周期性码率暴冲。30 秒是折中值（H2 缓解）。
            max_keyframe_interval: 900,
            i420_buf: vec![0u8; width * height * 3 / 2],
        })
    }

    /// 编码一帧 BGRA 画面
    ///
    /// 内部先将 BGRA 转为 I420，再送入 VP8 编码器。
    /// 返回 0 或多个编码帧（编码器可能缓存帧，未必每帧都立即输出）。
    pub fn encode(&mut self, bgra: &[u8]) -> Result<Vec<EncodedFrame>> {
        // 检查是否需要强制关键帧：
        // - pending_keyframe：由 force_keyframe() 触发（PLI 请求）
        // - frame_count > 0 且达到 max_keyframe_interval：定时关键帧，避免长时间无关键帧
        let need_keyframe = self.pending_keyframe
            || (self.frame_count > 0 && self.frame_count.is_multiple_of(self.max_keyframe_interval));

        if need_keyframe {
            // vpx-encode 0.6 不暴露 codec control API，
            // 通过重新创建编码器使下一帧成为关键帧。
            // Config 实现 Copy，直接复用保存的配置（width/height/fps/bitrate 不变）。
            self.encoder = Encoder::new(self.config).map_err(|e| {
                ScreenShareError::VideoEncode(format!("重建 VP8 编码器失败: {e}"))
            })?;
            // 重建后帧计数归零，下一帧将成为关键帧
            self.frame_count = 0;
            self.keyframe_interval = 0;
            self.pending_keyframe = false;
        }

        bgra_to_i420(bgra, self.width, self.height, &mut self.i420_buf);

        // 帧时间戳：基于已编码帧数与帧率推算（毫秒）
        let fps_denom = (self.fps as u64).max(1);
        let timestamp = self.frame_count * 1000 / fps_denom;
        let pts = self.frame_count as i64;

        let mut out = Vec::new();
        let packets = self
            .encoder
            .encode(pts, &self.i420_buf)
            .map_err(|e| ScreenShareError::VideoEncode(format!("VP8 编码失败: {e}")))?;

        for frame in packets {
            out.push(EncodedFrame {
                data: frame.data.to_vec(),
                key_frame: frame.key,
                timestamp,
            });
        }

        self.frame_count += 1;
        self.keyframe_interval += 1;
        Ok(out)
    }

    /// 标记下一帧为关键帧
    ///
    /// 由 PLI（Picture Loss Indication）反馈触发：接收端解码失败时
    /// 通过 RTCP PLI 请求关键帧，本端在下次 encode() 时重建编码器，
    /// 使输出的下一帧成为关键帧。
    ///
    /// 注意：vpx-encode 0.6 不直接暴露 force_keyframe API，
    /// 通过重新创建编码器实现。
    pub fn force_keyframe(&mut self) {
        self.pending_keyframe = true;
    }

    /// 画面宽度
    #[allow(dead_code)]
    pub fn width(&self) -> usize {
        self.width
    }

    /// 画面高度
    #[allow(dead_code)]
    pub fn height(&self) -> usize {
        self.height
    }
}

/// BGRA 像素数据转 I420 (YUV 4:2:0) planar 格式
///
/// 输出布局：Y 平面 (width*height) + U 平面 ((width/2)*(height/2)) + V 平面 ((width/2)*(height/2))。
/// 色度下采样：对 2x2 像素块的 R/G/B 分别取平均后计算 U、V。
/// 采用 BT.601 转换公式（定点运算，避免浮点开销）。
fn bgra_to_i420(bgra: &[u8], width: usize, height: usize, out: &mut [u8]) {
    let y_size = width * height;
    let uv_w = width / 2;
    let uv_h = height / 2;
    let uv_size = uv_w * uv_h;

    // 拆分 Y / U / V 三个平面（split_at_mut 避免借用冲突）
    let (y_plane, uv) = out.split_at_mut(y_size);
    let (u_plane, v_plane) = uv.split_at_mut(uv_size);

    // Y 平面：逐像素转换
    for j in 0..height {
        for i in 0..width {
            let idx = (j * width + i) * 4;
            // BGRA 字节序：B, G, R, A
            let b = bgra[idx] as i32;
            let g = bgra[idx + 1] as i32;
            let r = bgra[idx + 2] as i32;
            // BT.601: Y = 0.299R + 0.587G + 0.114B（定点：系数和为 256）
            let y = (77 * r + 150 * g + 29 * b + 128) >> 8;
            y_plane[j * width + i] = y.clamp(0, 255) as u8;
        }
    }

    // U / V 平面：4:2:0 下采样，2x2 块取平均后计算色度
    for j in 0..uv_h {
        for i in 0..uv_w {
            let mut sum_b = 0i32;
            let mut sum_g = 0i32;
            let mut sum_r = 0i32;
            for dy in 0..2 {
                for dx in 0..2 {
                    // 边界保护：奇数尺寸时复用最后一行/列像素
                    let px = (i * 2 + dx).min(width - 1);
                    let py = (j * 2 + dy).min(height - 1);
                    let idx = (py * width + px) * 4;
                    sum_b += bgra[idx] as i32;
                    sum_g += bgra[idx + 1] as i32;
                    sum_r += bgra[idx + 2] as i32;
                }
            }
            let b = sum_b / 4;
            let g = sum_g / 4;
            let r = sum_r / 4;
            // BT.601: U = -0.169R - 0.331G + 0.5B + 128
            let u = ((-43 * r - 85 * g + 128 * b) >> 8) + 128;
            // BT.601: V = 0.5R - 0.419G - 0.081B + 128
            let v = ((128 * r - 107 * g - 21 * b) >> 8) + 128;
            u_plane[j * uv_w + i] = u.clamp(0, 255) as u8;
            v_plane[j * uv_w + i] = v.clamp(0, 255) as u8;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bgra_to_i420_size() {
        // 4x4 像素 → Y=16, U=4, V=4，共 24 字节
        let width = 4;
        let height = 4;
        let bgra = vec![0u8; width * height * 4];
        let expected = width * height + 2 * (width / 2) * (height / 2);
        let mut i420 = vec![0u8; expected];
        bgra_to_i420(&bgra, width, height, &mut i420);
        assert_eq!(i420.len(), expected);
    }

    #[test]
    fn test_bgra_to_i420_black() {
        // 全黑 BGRA → Y 应接近 0，U/V 应为 128（色度中性）
        let width = 2;
        let height = 2;
        let bgra = [0u8, 0u8, 0u8, 255u8].repeat(width * height);
        let mut i420 = vec![0u8; width * height + 2 * (width / 2) * (height / 2)];
        bgra_to_i420(&bgra, width, height, &mut i420);
        // Y 平区
        assert_eq!(i420[0], 0);
        // U 平区（偏移 y_size=4）
        assert_eq!(i420[4], 128);
        // V 平区（偏移 y_size + uv_size = 4 + 1 = 5）
        assert_eq!(i420[5], 128);
    }
}
