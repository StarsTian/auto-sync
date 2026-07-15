// 视频解码：使用 env-libvpx-sys (vpx_sys) FFI 进行 VP8 解码
//
// 流程：VP8 码流 → vpx_codec_decode → vpx_codec_get_frame → I420 帧 → DecodedFrame
//
// 直接调用 libvpx C API（解码），因为 vpx-encode crate 仅提供编码器。
// env-libvpx-sys 已在依赖树中（vpx-encode 的依赖），添加为直接依赖零额外编译成本。
//
// 关键 C API：
//   vpx_codec_dec_init_ver(ctx, iface, cfg, flags, ver) — 初始化（ver 必须传 VPX_DECODER_ABI_VERSION）
//   vpx_codec_decode(ctx, data, len, user_priv, deadline) — 送入码流
//   vpx_codec_get_frame(ctx, &iter) — 迭代取帧（iter 初始传 null）
//   vpx_codec_destroy(ctx) — 释放
//   vpx_codec_error(ctx) — 获取错误信息

use std::ffi::CStr;
use std::os::raw::{c_int, c_uint};

use vpx_sys::{
    vpx_codec_ctx_t, vpx_codec_dec_cfg, vpx_codec_decode, vpx_codec_dec_init_ver,
    vpx_codec_destroy, vpx_codec_error, vpx_codec_get_frame, vpx_codec_iter_t, vpx_codec_vp8_dx,
    vpx_image_t, VPX_CODEC_OK, VPX_DECODER_ABI_VERSION,
};

use super::error::{Result, ScreenShareError};

/// 解码后的 I420 帧（owned 数据，从 vpx_image_t 拷贝而来）
///
/// I420 平面布局：Y (width*height) + U ((width/2)*(height/2)) + V ((width/2)*(height/2))
#[derive(Debug)]
pub struct DecodedFrame {
    pub y: Vec<u8>,
    pub u: Vec<u8>,
    pub v: Vec<u8>,
    pub width: u32,
    pub height: u32,
}

/// VP8 解码器（封装 unsafe FFI）
///
/// 持有 vpx_codec_ctx_t，Drop 时自动调用 vpx_codec_destroy 释放资源。
/// vpx_codec_ctx_t 含裸指针（非 Send），但解码器只在单个 tokio task 中使用，
/// 不会跨线程并发访问，因此手动实现 Send 是安全的。
pub struct Vp8Decoder {
    ctx: vpx_codec_ctx_t,
}

// SAFETY: Vp8Decoder 只在单个 tokio task 中使用，不会跨线程并发访问。
// vpx_codec_ctx_t 的裸指针不会被多个线程同时访问。
unsafe impl Send for Vp8Decoder {}

impl Vp8Decoder {
    /// 创建 VP8 解码器
    ///
    /// 宽高传 0 由码流推断（VP8 码流头部包含分辨率信息）。
    /// 单线程解码（局域网投屏码率不高，多线程增加同步复杂性）。
    pub fn new() -> Result<Self> {
        // vpx_codec_ctx 是 C 结构体，用 zeroed() 初始化安全
        let mut ctx: vpx_codec_ctx_t = unsafe { std::mem::zeroed() };

        let cfg = vpx_codec_dec_cfg {
            threads: 1,
            w: 0, // 由码流推断
            h: 0,
        };

        // vpx_codec_dec_init 在 C 中是宏，Rust 必须调用 _ver 版本并传 ABI 版本
        let ret = unsafe {
            vpx_codec_dec_init_ver(
                &mut ctx,
                vpx_codec_vp8_dx(),
                &cfg,
                0, // flags
                VPX_DECODER_ABI_VERSION as c_int,
            )
        };

        // VPX_CODEC_OK = 0
        if ret != VPX_CODEC_OK {
            let err = last_error(&mut ctx);
            return Err(ScreenShareError::VideoDecode(format!(
                "VP8 解码器初始化失败: {err}"
            )));
        }

        Ok(Self { ctx })
    }

    /// 解码一帧 VP8 码流
    ///
    /// 返回 0 或多个解码后的 I420 帧（解码器可能缓存帧，未必每次都输出）。
    /// `payload` 为 VP8 压缩数据（来自 RTP 包的 payload）。
    pub fn decode(&mut self, payload: &[u8]) -> Result<Vec<DecodedFrame>> {
        if payload.is_empty() {
            return Ok(Vec::new());
        }

        // 送入码流数据（deadline=0 表示实时解码）
        let ret = unsafe {
            vpx_codec_decode(
                &mut self.ctx,
                payload.as_ptr(),
                payload.len() as c_uint,
                std::ptr::null_mut(),
                0,
            )
        };

        if ret != VPX_CODEC_OK {
            let err = last_error(&mut self.ctx);
            return Err(ScreenShareError::VideoDecode(format!(
                "VP8 解码失败: {err}"
            )));
        }

        // 迭代取出所有解码帧
        let mut frames = Vec::new();
        let mut iter: vpx_codec_iter_t = std::ptr::null();

        loop {
            let img_ptr = unsafe { vpx_codec_get_frame(&mut self.ctx, &mut iter) };
            if img_ptr.is_null() {
                break; // 无更多帧
            }

            let img = unsafe { &*img_ptr };
            let frame = extract_i420(img);
            frames.push(frame);
        }

        Ok(frames)
    }
}

impl Drop for Vp8Decoder {
    fn drop(&mut self) {
        unsafe {
            vpx_codec_destroy(&mut self.ctx);
        }
    }
}

/// 从 vpx_image_t 提取 I420 数据并拷贝为 owned Vec
///
/// vpx_image_t 的数据在下次 vpx_codec_decode 前有效，必须立即拷贝。
/// 使用 d_w/d_h（显示尺寸）而非 w/h（对齐后尺寸）。
fn extract_i420(img: &vpx_image_t) -> DecodedFrame {
    let width = img.d_w as usize;
    let height = img.d_h as usize;
    let uv_w = width / 2;
    let uv_h = height / 2;

    // Y 平面：stride[0] 为行跨距，实际有效数据为每行 width 字节
    let y_stride = img.stride[0] as usize;
    let u_stride = img.stride[1] as usize;
    let v_stride = img.stride[2] as usize;

    let y = copy_plane(img.planes[0], y_stride, width, height);
    let u = copy_plane(img.planes[1], u_stride, uv_w, uv_h);
    let v = copy_plane(img.planes[2], v_stride, uv_w, uv_h);

    DecodedFrame {
        y,
        u,
        v,
        width: img.d_w,
        height: img.d_h,
    }
}

/// 从跨距布局的平面拷贝紧凑数据
fn copy_plane(src: *const u8, stride: usize, width: usize, height: usize) -> Vec<u8> {
    if src.is_null() {
        return vec![0u8; width * height];
    }
    let mut out = Vec::with_capacity(width * height);
    for row in 0..height {
        let row_start = unsafe { src.add(row * stride) };
        let slice = unsafe { std::slice::from_raw_parts(row_start, width) };
        out.extend_from_slice(slice);
    }
    out
}

/// 获取解码器最后一次错误信息
fn last_error(ctx: &mut vpx_codec_ctx_t) -> String {
    unsafe {
        let msg_ptr = vpx_codec_error(ctx);
        if msg_ptr.is_null() {
            "unknown error".to_string()
        } else {
            CStr::from_ptr(msg_ptr)
                .to_string_lossy()
                .into_owned()
        }
    }
}
