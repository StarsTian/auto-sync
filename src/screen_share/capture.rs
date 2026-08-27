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
use super::{PermissionKind, ScreenShareEvent};
use crate::sync_engine::SyncCancel;

/// WouldBlock 重试次数上限
const MAX_WOULD_BLOCK_RETRIES: usize = 10;

/// Capturer 创建重试次数（macOS 上 CGDisplayStreamStart 可能因
/// 旧 stream 未完全停止、系统刚唤醒、显示器热插拔等暂时性原因失败）
const MAX_CAPTURER_NEW_RETRIES: usize = 5;

// ===== macOS 屏幕录制权限预检 =====
//
// 历史问题：旧实现仅靠 CGDisplayStreamStart 的失败反推权限状态，
// 但该 API 在已授权情况下也会因暂时性原因返回非 Success，
// 导致反复误弹"屏幕录制权限未授权"。
// 修复：用 macOS 10.15+ 官方 API CGPreflightScreenCaptureAccess /
// CGRequestScreenCaptureAccess 做真正的权限判定。
#[cfg(target_os = "macos")]
mod macos_permission {
    #[link(name = "CoreGraphics", kind = "framework")]
    extern "C" {
        /// macOS 10.15+：检查当前进程是否已获得屏幕录制权限，不弹窗。
        fn CGPreflightScreenCaptureAccess() -> bool;
        /// macOS 10.15+：若未授权则触发系统授权弹窗（仅一次），返回是否已授权。
        fn CGRequestScreenCaptureAccess() -> bool;
    }

    /// 已授权返回 true；未授权时触发系统授权流程。
    /// 注意：CGRequestScreenCaptureAccess 一次运行期内只会弹一次系统对话框，
    /// 若用户拒绝过，后续调用返回 false 且不再弹窗，需引导用户去系统设置开启。
    pub fn ensure_permission() -> bool {
        unsafe {
            if CGPreflightScreenCaptureAccess() {
                return true;
            }
            // 触发系统授权弹窗（若此前未弹过）
            CGRequestScreenCaptureAccess()
        }
    }
}

/// 跨平台权限预检入口。
/// macOS：调用官方 API 判定；
/// Windows/Linux：无统一权限框架，视为已授权，运行时由 Capturer 创建重试兜底。
#[cfg(target_os = "macos")]
fn preflight_screen_permission() -> bool {
    macos_permission::ensure_permission()
}

#[cfg(not(target_os = "macos"))]
fn preflight_screen_permission() -> bool {
    // Windows/Linux 无类似 macOS TCC 的统一屏幕录制权限框架：
    // - Windows：DXGI Desktop Duplication 在会话锁定、远程桌面（WDDM 限制）、
    //   以服务方式运行（Session 0 隔离）等场景下会失败，但这些属于"会话隔离"
    //   而非"权限缺失"，无法通过预检 API 判定，交由 Capturer 创建重试兜底。
    // - Linux：X11 抓取无权限限制（Wayland 下 scrap 需 PipeWire，但当前 vendor/scrap
    //   仅实现 X11 路径），同样视为已授权。
    true
}

/// 公共权限预检入口：供 UI 层"重新检测"按钮调用。
///
/// 返回 `true` 表示已授权（可继续启动投屏），`false` 表示未授权。
/// 注意：macOS 屏幕录制权限变更后，TCC 缓存需要重启进程才生效，
/// 即使此处返回 `true`，实际创建 Capturer 时仍可能失败。
pub fn check_screen_permission() -> bool {
    preflight_screen_permission()
}

/// 单帧屏幕画面（BGRA 格式）
#[derive(Debug, Clone)]
#[allow(dead_code)]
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
    ///
    /// macOS 流程：
    /// 1. 先用 CGPreflightScreenCaptureAccess / CGRequestScreenCaptureAccess 做真正的权限判定，
    ///    避免把权限问题与 CGDisplayStreamStart 的其它失败混淆。
    /// 2. 创建 Capturer 时对 CGDisplayStreamStart 的暂时性失败做指数退避重试，
    ///    覆盖旧 stream 未完全停止、系统刚从睡眠唤醒、显示器热插拔等场景。
    pub fn new(display_idx: usize, fps: u32) -> Result<Self> {
        // macOS 权限预检：未授权则直接返回 PermissionDenied，不进入 stream 创建流程
        if !preflight_screen_permission() {
            return Err(ScreenShareError::PermissionDenied);
        }

        // Capturer 创建带重试：CGDisplayStreamStart（macOS）等可能在已授权情况下
        // 因旧 stream 未完全停止、系统刚唤醒、显示器热插拔等暂时性原因失败。
        // 每轮重新枚举显示器以应对热插拔，并避免依赖 Display: Clone（非所有平台实现）。
        let mut last_err: Option<String> = None;
        let mut capturer: Option<Capturer> = None;
        let mut width = 0usize;
        let mut height = 0usize;

        for attempt in 0..MAX_CAPTURER_NEW_RETRIES {
            let display = match Display::all() {
                Ok(ds) => {
                    let count = ds.len();
                    match ds.into_iter().nth(display_idx) {
                        Some(d) => {
                            width = d.width();
                            height = d.height();
                            d
                        }
                        None => {
                            return Err(ScreenShareError::Capture(format!(
                                "显示器索引 {display_idx} 越界，仅检测到 {count} 个显示器"
                            )));
                        }
                    }
                }
                Err(e) => {
                    last_err = Some(format!("枚举显示器失败: {e}"));
                    let backoff = Duration::from_millis(50u64 << attempt);
                    thread::sleep(backoff);
                    continue;
                }
            };

            match Capturer::new(display) {
                Ok(c) => {
                    capturer = Some(c);
                    break;
                }
                Err(e) => {
                    let msg = e.to_string();
                    // 仅在错误信息明确指向权限/授权时才判定为权限错误
                    if is_permission_error(&msg) {
                        return Err(ScreenShareError::PermissionDenied);
                    }
                    last_err = Some(msg);
                    // 指数退避：50ms, 100ms, 200ms, 400ms, 800ms
                    let backoff = Duration::from_millis(50u64 << attempt);
                    crate::logger::push_log(
                        "WARN",
                        &format!(
                            "创建 Capturer 失败（第 {} 次，{}ms 后重试）: {}",
                            attempt + 1,
                            backoff.as_millis(),
                            last_err.as_deref().unwrap_or("unknown")
                        ),
                    );
                    thread::sleep(backoff);
                }
            }
        }

        let capturer = capturer.ok_or_else(|| {
            ScreenShareError::Capture(format!(
                "创建 Capturer 失败（已重试 {MAX_CAPTURER_NEW_RETRIES} 次）: {}",
                last_err.unwrap_or_else(|| "unknown".to_string())
            ))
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
    #[allow(dead_code)]
    pub fn width(&self) -> usize {
        self.width
    }

    /// 画面高度
    #[allow(dead_code)]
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
#[allow(dead_code)]
pub struct CaptureThread {
    handle: Option<thread::JoinHandle<()>>,
}

#[allow(dead_code)]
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
/// `event_tx` 事件通道：权限缺失等致命错误经此通知主线程
pub fn start_capture_thread(
    mut capturer: ScreenCapturer,
    cancel: SyncCancel,
    frame_tx: crossbeam_channel::Sender<Frame>,
    event_tx: crossbeam_channel::Sender<ScreenShareEvent>,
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
                        // 成功拿到帧后不再额外 sleep：
                        // capture_frame 内部在帧未就绪时已按帧间隔等待，
                        // 此处再 sleep 会导致实际帧率约为目标值的一半。
                    }
                    Err(ScreenShareError::PermissionDenied) => {
                        crate::logger::push_log(
                            "ERROR",
                            "屏幕录制权限被拒绝，捕获线程退出（请在系统设置中授权）",
                        );
                        // 通知主线程：用户在运行期间撤销权限时 UI 能立即响应
                        let _ = event_tx.try_send(ScreenShareEvent::PermissionDenied(
                            PermissionKind::ScreenRecording,
                        ));
                        break;
                    }
                    Err(e) => {
                        // 非致命错误：记录日志后短暂等待再重试，避免 busy-loop
                        crate::logger::push_log("WARN", &format!("捕获帧失败: {e}，重试中"));
                        thread::sleep(interval);
                    }
                }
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

/// 判断错误信息是否明确指向权限/授权问题
///
/// 设计原则：
/// - 权限判定应优先依赖 `preflight_screen_permission`（CGPreflightScreenCaptureAccess），
///   它是 macOS 10.15+ 的权威 API。
/// - 本函数仅作为运行时兜底：当 scrap 在已通过预检的情况下仍返回明确包含
///   "not authorized" / "screen recording" 等字样的错误时，才判定为权限问题。
/// - 严禁把 "CGDisplayStreamStart failed" 等同于权限错误：该错误在已授权情况下
///   也会因旧 stream 未完全停止、系统刚唤醒、显示器热插拔等暂时性原因出现，
///   需由调用方做重试而非提示权限缺失。
fn is_permission_error(msg: &str) -> bool {
    let lower = msg.to_lowercase();
    // 仅匹配明确指向授权状态的短语，避免误判暂时性错误
    lower.contains("not authorized")
        || lower.contains("screen recording")
        || lower.contains("recording permission")
}
