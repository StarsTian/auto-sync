// 屏幕捕获：使用 scrap 抓取屏幕 BGRA 帧数据
//
// 设计：
// - ScreenCapturer 封装 scrap::Capturer，提供单帧捕获接口
// - capture_frame 处理 WouldBlock 重试与 macOS 屏幕录制权限错误识别
// - CaptureThread 在独立线程循环捕获，通过 bounded(1) channel 推送最新帧；
//   通道满时丢弃旧帧，保证接收方始终拿到最新画面（实时性优先于完整性）
//
// 注意：scrap 的 Capturer / Display 在部分平台（macOS CGDisplayStream）为 !Send，
// 此处通过 unsafe impl Send 让 ScreenCapturer 可移入专用捕获线程，
// 实际仅在单个 "screen-capture" 线程内访问，无并发访问风险。

use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use scrap::{Capturer, Display};

use super::error::{Result, ScreenShareError};
use crate::sync_engine::SyncCancel;

/// WouldBlock 重试次数上限
const MAX_WOULD_BLOCK_RETRIES: usize = 10;

/// 单帧屏幕画面（BGRA 格式）
#[derive(Debug, Clone)]
pub struct Frame {
    /// 像素数据，BGRA 格式
    pub data: Vec<u8>,
    /// 画面宽度（像素）
    pub width: usize,
    /// 画面高度（像素）
    pub height: usize,
    /// 时间戳（毫秒，UNIX 时间）
    pub timestamp: u64,
}

/// 屏幕捕获器：封装 scrap::Capturer
pub struct ScreenCapturer {
    capturer: Capturer,
    width: usize,
    height: usize,
    fps: u32,
    /// 取消标志引用：在 WouldBlock 等待期间检查，以便及时响应取消信号
    cancel: Option<SyncCancel>,
}

// SAFETY: scrap::Capturer 本身为 !Send（macOS 平台句柄限制），但 ScreenCapturer
// 仅在单个专用捕获线程内使用，不会跨线程共享，故手动声明 Send 以便移入线程。
unsafe impl Send for ScreenCapturer {}

impl ScreenCapturer {
    /// 创建捕获器
    ///
    /// `display_idx` 显示器索引（0 为主显示器）
    /// `fps` 目标帧率，用于计算帧间隔与重试等待时长
    pub fn new(display_idx: usize, fps: u32) -> Result<Self> {
        let displays = Display::all().map_err(|e| {
            ScreenShareError::Capture(format!("枚举显示器失败: {e}"))
        })?;
        let display_count = displays.len();
        let display = displays.into_iter().nth(display_idx).ok_or_else(|| {
            ScreenShareError::Capture(format!(
                "显示器索引 {display_idx} 越界，仅检测到 {display_count} 个显示器"
            ))
        })?;
        let width = display.width();
        let height = display.height();

        let capturer = Capturer::new(display).map_err(|e| {
            let msg = e.to_string();
            if is_permission_error(&msg) {
                ScreenShareError::PermissionDenied
            } else if msg.contains("CGDisplayStreamStart failed") {
                // CGDisplayStreamStart 失败在 macOS 上最常见的原因是缺少屏幕录制权限，
                // 即使 is_permission_error 未匹配，也提示用户检查权限
                ScreenShareError::PermissionDenied
            } else {
                ScreenShareError::Capture(format!("创建 Capturer 失败: {msg}"))
            }
        })?;

        Ok(Self {
            capturer,
            width,
            height,
            fps,
            cancel: None,
        })
    }

    /// 捕获一帧画面
    ///
    /// scrap 在帧未就绪时返回 WouldBlock，此处按帧间隔等待重试（最多 10 次）。
    /// 遇到 macOS 屏幕录制权限相关错误时返回 PermissionDenied。
    pub fn capture_frame(&mut self) -> Result<Frame> {
        let frame_interval = Duration::from_millis(frame_interval_ms(self.fps));

        for _ in 0..MAX_WOULD_BLOCK_RETRIES {
            match self.capturer.frame() {
                Ok(frame) => {
                    // scrap::Frame 实现了 Deref<Target=[u8]>，为 BGRA 连续内存
                    let data: Vec<u8> = frame[..].to_vec();
                    return Ok(Frame {
                        data,
                        width: self.width,
                        height: self.height,
                        timestamp: now_millis(),
                    });
                }
                Err(e) => {
                    if e.kind() == std::io::ErrorKind::WouldBlock {
                        // 帧未就绪：将单次等待拆分为最多 10ms 的分段 sleep，
                        // 每段之间检查取消标志，避免在取消后仍长时间阻塞
                        let mut remaining = frame_interval;
                        while remaining > Duration::ZERO {
                            if let Some(cancel) = &self.cancel {
                                if cancel.is_cancelled() {
                                    return Err(ScreenShareError::Capture(
                                        "捕获被取消".to_string(),
                                    ));
                                }
                            }
                            let step = remaining.min(Duration::from_millis(10));
                            thread::sleep(step);
                            remaining = remaining.saturating_sub(step);
                        }
                        continue;
                    }
                    let msg = e.to_string();
                    if is_permission_error(&msg) {
                        return Err(ScreenShareError::PermissionDenied);
                    }
                    return Err(ScreenShareError::Capture(format!("捕获失败: {msg}")));
                }
            }
        }
        Err(ScreenShareError::Capture(
            "捕获超时：连续多次重试均未拿到帧".to_string(),
        ))
    }

    /// 画面宽度
    pub fn width(&self) -> usize {
        self.width
    }

    /// 画面高度
    pub fn height(&self) -> usize {
        self.height
    }

    /// 目标帧率
    pub fn fps(&self) -> u32 {
        self.fps
    }

    /// 设置取消标志引用，供 `capture_frame` 在等待帧就绪期间检查
    pub fn set_cancel(&mut self, cancel: SyncCancel) {
        self.cancel = Some(cancel);
    }
}

/// 列出可用显示器
///
/// 返回 (索引, "宽x高" 字符串) 列表，例如 `[(0, "1920x1080")]`。
pub fn list_displays() -> Vec<(usize, String)> {
    match Display::all() {
        Ok(displays) => displays
            .iter()
            .enumerate()
            .map(|(idx, d)| (idx, format!("{}x{}", d.width(), d.height())))
            .collect(),
        Err(_) => Vec::new(),
    }
}

/// 捕获线程句柄：持有线程 JoinHandle，drop 时自动等待退出
pub struct CaptureThread {
    handle: Option<thread::JoinHandle<()>>,
}

impl CaptureThread {
    /// 从已有 JoinHandle 构造
    pub fn new(handle: thread::JoinHandle<()>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    /// 等待捕获线程退出
    pub fn join(mut self) {
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for CaptureThread {
    fn drop(&mut self) {
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// 启动屏幕捕获线程
///
/// 循环：检查取消标志 → 捕获帧 → 通过 channel 推送最新帧。
/// 通道（建议 bounded(1)）满时丢弃旧帧（try_send 失败即丢弃），保证画面实时性。
///
/// `capturer` 已配置好的捕获器
/// `cancel` 取消标志（主线程触发后线程退出）
/// `frame_tx` 帧推送通道
pub fn start_capture_thread(
    mut capturer: ScreenCapturer,
    cancel: SyncCancel,
    frame_tx: crossbeam_channel::Sender<Frame>,
) -> Result<thread::JoinHandle<()>> {
    // 将取消标志注入捕获器，使 capture_frame 在 WouldBlock 等待期间能及时响应取消
    capturer.set_cancel(cancel.clone());
    let handle = thread::Builder::new()
        .name("screen-capture".to_string())
        .spawn(move || {
            let interval = Duration::from_millis(frame_interval_ms(capturer.fps()));
            loop {
                if cancel.is_cancelled() {
                    crate::logger::push_log("INFO", "屏幕捕获线程收到取消信号，退出");
                    break;
                }

                match capturer.capture_frame() {
                    Ok(frame) => {
                        // 通道满则丢弃：try_send 失败说明接收方尚未消费上一帧，
                        // 直接跳过本帧，保证接收方始终拿到最新画面
                        let _ = frame_tx.try_send(frame);
                    }
                    Err(ScreenShareError::PermissionDenied) => {
                        crate::logger::push_log(
                            "ERROR",
                            "屏幕录制权限被拒绝，捕获线程退出（请在系统设置中授权）",
                        );
                        break;
                    }
                    Err(e) => {
                        // 非致命错误：记录日志后继续重试
                        crate::logger::push_log("WARN", &format!("捕获帧失败: {e}，重试中"));
                        thread::sleep(interval);
                    }
                }

                thread::sleep(interval);
            }
        })
        .map_err(|e| ScreenShareError::Capture(format!("启动屏幕捕获线程失败: {e}")))?;
    Ok(handle)
}

// ===== 辅助函数 =====

/// 根据帧率计算单帧间隔（毫秒），fps 为 0 时回退到 ~30fps
fn frame_interval_ms(fps: u32) -> u64 {
    if fps == 0 {
        return 33;
    }
    (1000 / fps).max(1) as u64
}

/// 当前 UNIX 毫秒时间戳
fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// 判断错误信息是否与 macOS 屏幕录制权限相关
fn is_permission_error(msg: &str) -> bool {
    let lower = msg.to_lowercase();
    lower.contains("permission")
        || lower.contains("not authorized")
        || lower.contains("screen recording")
        || lower.contains("cgdisplaystream")
        || lower.contains("tcc")
}
