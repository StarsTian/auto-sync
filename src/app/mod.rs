// GUI 模块：基于 eframe/egui 实现桌面界面，提供概览/配置/手动同步/日志四个页面

use std::collections::HashMap;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use eframe::egui;

use crate::config::Config;
use crate::logger;
use crate::space_scanner;
use crate::sync_engine::{
    available_disk_space, estimate_pending_bytes, format_bytes, push_failure_bounded, sync_one,
    SyncCancel, SyncMode, SyncProgress, SyncStats, MAX_DRY_RUN_PLAN, MAX_FAILURES,
};
use crate::volume_monitor::{list_volumes, VolumeInfo, VolumeWatcher};

mod config_page;
mod logs_page;
mod overview_page;
mod screen_share_page;
mod share_page;
mod space_cleaner_page;
mod sync_page;
mod theme;
mod transfer_page;
mod ui_helpers;

/// 顶部导航的页面枚举
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tab {
    Overview,
    Config,
    Sync,
    Logs,
    SpaceCleaner,
    Transfer,
    Share,
    ScreenShare,
}

/// 空间清理扫描类型
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpaceScanKind {
    /// 扫描最大文件夹
    Folders,
    /// 钻取扫描某文件夹下的大文件
    Files,
}

/// 扫描结果（文件夹或大文件）
enum SpaceScanResult {
    Folders(Vec<space_scanner::FolderSize>),
    Files(Vec<space_scanner::LargeFile>),
}

/// 同步历史记录条目
#[derive(Debug, Clone)]
#[allow(dead_code)]
struct SyncHistoryEntry {
    time: String,
    copied: u64,
    skipped: u64,
    failed: u64,
    copied_bytes: u64,
    cancelled: bool,
    targets: Vec<String>,
}

/// 定时同步状态
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
enum ScheduledSyncState {
    Idle,
    Running,
}

/// 后台磁盘空间估算结果：(可达目标, 空间不足的目标列表)
type DiskCheckResult = (
    Vec<(String, PathBuf)>,
    Vec<(String, PathBuf, u64, u64)>,
);

/// GUI 主应用，持有所有跨页面共享状态
pub struct AutosyncApp {
    /// 当前配置
    config: Config,
    /// 配置是否缺失（用于显示引导）
    config_missing: bool,
    /// 当前所在页面
    current_tab: Tab,
    /// 当前挂载卷列表（定时刷新）
    volumes: Vec<VolumeInfo>,
    /// 上次刷新卷列表的时间
    last_volume_refresh: Instant,

    /// 是否开启自动监听
    watching: bool,
    /// 卷监听器实例
    watcher: Option<VolumeWatcher>,
    /// 挂载事件接收端（watcher 线程 -> 主线程）
    mount_rx: Option<crossbeam_channel::Receiver<String>>,

    /// 手动同步目标勾选列表：(目标名, 是否勾选)
    sync_targets: Vec<(String, bool)>,
    /// 同步模式（Copy 复制 / Move 移动：复制后删除源文件）
    sync_mode: SyncMode,
    /// 是否正在同步
    sync_running: bool,
    /// 同步进度接收端（同步线程 -> 主线程）
    sync_progress_rx: Option<crossbeam_channel::Receiver<SyncProgress>>,
    /// 同步结果接收端（同步线程 -> 主线程）
    sync_result_rx: Option<crossbeam_channel::Receiver<SyncStats>>,
    /// 同步取消句柄：用于用户中途停止同步
    sync_cancel: Option<SyncCancel>,
    /// 空间检查待确认：已检测到目标空间不足，等待用户在 UI 中选择「仍然继续」或「取消」
    /// 每项：(目标名, 目标路径, 所需字节, 可用字节)
    pending_disk_check: Option<Vec<(String, PathBuf, u64, u64)>>,
    /// 磁盘空间估算接收端：后台估算线程 -> 主线程，携带 (可达目标, 空间不足的目标列表)
    disk_check_rx: Option<crossbeam_channel::Receiver<DiskCheckResult>>,
    /// 是否正在后台估算磁盘空间（避免大目录 WalkDir 阻塞 GUI 线程）
    disk_check_estimating: bool,
    /// 上次同步统计
    sync_stats: Option<SyncStats>,
    /// 上次同步时间
    last_sync_time: Option<String>,
    /// 当前正在处理的文件名
    sync_current: String,
    /// 同步计数 (copied, skipped, failed)
    sync_counts: (u64, u64, u64),
    /// 同步总文件数
    sync_total: u64,
    /// 已处理文件数
    sync_processed: u64,
    /// 本次同步的失败列表
    sync_log: Vec<String>,
    /// 同步开始时间（用于计算速度和 ETA）
    sync_start_time: Option<Instant>,
    /// 同步开始时的已处理数（用于计算增量速度）
    sync_start_processed: u64,
    /// 同步速度（文件/秒）
    sync_speed: f64,
    /// 预估剩余时间（秒）
    sync_eta_secs: Option<u64>,
    /// 同步历史记录（最近 20 条）
    sync_history: Vec<SyncHistoryEntry>,

    /// 定时同步状态
    #[allow(dead_code)]
    scheduled_sync_state: ScheduledSyncState,
    /// 上次定时同步触发时间
    last_scheduled_sync: Option<Instant>,

    // 配置页表单状态
    form_source: String,
    /// 同步目标（多行文本，每行一个）
    form_targets: String,
    form_mode: String,
    /// 按名称排除的文件夹/文件列表（多行文本）
    form_exclude_names: String,
    /// 排除规则（多行文本）
    form_exclude: String,
    form_delete_orphans: bool,
    /// 同步变体表单值："update"/"mirror"/"twoway"
    form_sync_variant: String,
    /// 是否启用版本化
    form_versioning: bool,
    /// 版本存放目录（空=默认 target/.autosync-versions）
    form_versioning_dir: String,
    /// 保留版本数
    form_versioning_keep: u32,
    /// 并行工作线程数（0/1=串行）
    form_parallel_workers: u32,
    /// 是否启用哈希校验
    form_verify_hash: bool,
    /// 是否启用重命名检测
    form_detect_renames: bool,
    /// 是否启用定时同步
    form_scheduled_sync_enabled: bool,
    /// 定时同步间隔（分钟）
    form_scheduled_sync_interval_min: u64,
    /// 分享上传收件箱默认保存目录（表单）
    form_share_save_dir: String,
    /// 分享单文件上传大小上限（MB，表单）
    form_share_max_upload_mb: String,
    /// 保存提示信息
    form_message: String,

    // 日志页状态
    /// 日志级别过滤："INFO"/"WARN"/"ERROR"
    log_filter: String,
    /// 日志关键字搜索（按 message 子串过滤，空串=不过滤）
    log_search: String,
    log_buffer: Vec<logger::LogEntry>,
    auto_scroll: bool,

    // 空间清理页状态
    /// 扫描路径输入
    space_scan_root: String,
    /// quick_dir_stats 缓存：(路径, 结果, 上次计算时间)
    space_quick_stats_cache: Option<(String, (u64, u64), std::time::Instant)>,
    /// 当前扫描类型（文件夹扫描 / 大文件钻取扫描）
    space_scan_kind: SpaceScanKind,
    /// 是否正在扫描
    space_scan_running: bool,
    /// 扫描进度接收端
    space_scan_progress_rx: Option<crossbeam_channel::Receiver<space_scanner::ScanProgress>>,
    /// 扫描结果接收端
    space_scan_result_rx: Option<crossbeam_channel::Receiver<SpaceScanResult>>,
    /// 扫描取消句柄
    space_scan_cancel: Option<SyncCancel>,
    /// 当前扫描路径（用于显示）
    space_scan_current: String,
    /// 已扫描文件数
    space_scan_files_scanned: u64,
    /// 已扫描字节数
    space_scan_bytes_scanned: u64,
    /// 文件夹扫描结果
    space_folders: Vec<space_scanner::FolderSize>,
    /// 当前选中的文件夹索引
    space_selected_folder_idx: Option<usize>,
    /// 文件夹勾选状态（用于直接删除整个文件夹）
    space_folder_selected: Vec<bool>,
    /// 大文件扫描结果
    space_large_files: Vec<space_scanner::LargeFile>,
    /// 大文件勾选状态
    space_file_selected: Vec<bool>,
    /// 移动目标卷名
    space_move_target: String,
    /// 操作结果消息
    space_action_message: String,
    /// 待确认删除的文件列表：(路径, 大小)
    space_pending_delete: Option<Vec<(PathBuf, u64)>>,
    /// 待确认删除的文件夹列表：(路径, 大小)
    space_pending_delete_dirs: Option<Vec<(PathBuf, u64)>>,
    /// 是否正在移动
    space_move_running: bool,
    /// 移动进度接收端
    space_move_progress_rx: Option<crossbeam_channel::Receiver<space_scanner::ScanProgress>>,
    /// 移动结果接收端
    space_move_result_rx: Option<crossbeam_channel::Receiver<space_scanner::MoveStats>>,
    /// 移动取消句柄
    space_move_cancel: Option<SyncCancel>,
    /// 移动当前文件
    space_move_current: String,
    /// 移动已处理数
    space_move_processed: u64,
    /// 移动总数
    space_move_total: u64,
    /// 上次移动统计
    space_move_stats: Option<space_scanner::MoveStats>,

    // 局域网传输页状态
    /// 本机设备名（mDNS 广播用）
    transfer_device_name: String,
    /// 接收文件保存目录
    transfer_save_dir: String,
    /// 接收服务是否在运行
    transfer_server_running: bool,
    /// 接收服务是否正在启动中（后台线程进行网络初始化）
    transfer_server_starting: bool,
    /// 接收服务停止句柄
    transfer_server_stop: Option<crate::transfer::ServerHandle>,
    /// 接收服务绑定的端口（用于 mDNS 注册）
    transfer_server_port: u16,
    /// 当前接收服务的握手令牌
    transfer_auth_token: String,
    /// 发现的设备列表
    transfer_devices: Vec<crate::transfer::DiscoveredDevice>,
    /// 发现服务句柄
    transfer_discovery: Option<crate::transfer::DiscoveryHandle>,
    /// 设备列表更新接收端
    transfer_device_rx:
        Option<crossbeam_channel::Receiver<Vec<crate::transfer::DiscoveredDevice>>>,
    /// 选中的目标设备索引
    transfer_selected_device: Option<usize>,
    /// 选中的待发送文件列表
    transfer_selected_files: Vec<PathBuf>,
    /// 文件总大小缓存（U3：避免每帧对每个文件做 metadata 系统调用卡 UI）
    transfer_size_cache: Option<(usize, u64)>,
    /// 是否正在发送
    transfer_sending: bool,
    /// 发送进度接收端
    transfer_progress_rx: Option<crossbeam_channel::Receiver<crate::transfer::TransferProgress>>,
    /// 发送结果接收端
    transfer_result_rx: Option<crossbeam_channel::Receiver<crate::transfer::TransferStats>>,
    /// 发送取消句柄
    transfer_cancel: Option<SyncCancel>,
    /// 当前发送文件名
    transfer_current: String,
    /// 发送进度（已处理字节 / 总字节）
    transfer_processed_bytes: u64,
    transfer_total_bytes: u64,
    /// 发送计数 (done, failed, total_files)
    transfer_counts: (u64, u64, u64),
    /// 上次发送统计
    transfer_stats: Option<crate::transfer::TransferStats>,
    /// 发送失败列表（用于 UI 展示）
    transfer_log: Vec<String>,
    /// 接收统计（接收服务累计）
    transfer_receive_stats: Option<crate::transfer::TransferStats>,
    /// 接收进度接收端
    transfer_receive_progress_rx:
        Option<crossbeam_channel::Receiver<crate::transfer::TransferProgress>>,
    /// 接收结果接收端
    transfer_receive_result_rx:
        Option<crossbeam_channel::Receiver<crate::transfer::TransferStats>>,
    /// 当前接收文件名
    transfer_receive_current: String,
    /// 接收计数 (received, failed, total)
    transfer_receive_counts: (u64, u64, u64),
    /// 当前接收文件已处理字节
    transfer_receive_processed_bytes: u64,
    /// 当前接收文件总字节
    transfer_receive_total_bytes: u64,
    /// 接收服务 progress channel 发送端（存于 self 以便 drop 时关闭）
    transfer_server_progress_tx:
        Option<crossbeam_channel::Sender<crate::transfer::TransferProgress>>,
    /// 接收服务 result channel 发送端
    transfer_server_result_tx:
        Option<crossbeam_channel::Sender<crate::transfer::TransferStats>>,
    /// 接收服务 cancel 句柄
    transfer_server_cancel: Option<SyncCancel>,
    /// 后台启动结果接收端
    transfer_server_start_rx: Option<crossbeam_channel::Receiver<std::result::Result<ServerStartResult, String>>>,

    // ===== 多模式传输 =====
    /// 当前连接模式
    transfer_mode: crate::transfer::ConnectionMode,
    /// iroh 接收服务句柄
    transfer_iroh_handle: Option<crate::transfer::IrohTransferHandle>,
    /// 本机 iroh EndpointId（iroh 服务启动后获得）
    transfer_iroh_endpoint_id: String,
    /// iroh 对端 EndpointId 输入框
    transfer_iroh_target_id: String,
    /// iroh 对端设备名输入框
    transfer_iroh_target_name: String,
    /// NetBird 对端 overlay IP 输入框
    transfer_netbird_target_ip: String,
    /// NetBird 对端设备名输入框
    transfer_netbird_target_name: String,
    /// NetBird 对端端口输入框
    transfer_netbird_target_port: String,
    /// NetBird 对端握手令牌输入框
    transfer_netbird_target_token: String,
    /// iroh 接收服务启动结果接收端（返回 endpoint_id + handle 或错误）
    transfer_iroh_start_rx: Option<
        crossbeam_channel::Receiver<
            std::result::Result<(String, crate::transfer::IrohTransferHandle), String>,
        >,
    >,

    // 自更新检查状态
    /// 更新检查结果接收端
    update_check_rx: Option<crossbeam_channel::Receiver<Result<crate::updater::UpdateStatus, String>>>,
    /// 更新检查结果缓存
    update_status: Option<Result<crate::updater::UpdateStatus, String>>,
    /// 上次检查更新的时间
    last_update_check: Option<Instant>,
    /// 下载进度接收端
    update_download_rx: Option<crossbeam_channel::Receiver<crate::updater::DownloadProgress>>,
    /// 下载进度：已下载字节 / 总字节
    update_download_progress: Option<(u64, u64)>,
    /// 下载完成后的文件路径
    update_download_path: Option<PathBuf>,
    /// 下载失败信息
    update_download_error: Option<String>,

    // ===== 链接分享模块状态 =====
    /// 分享服务是否运行中
    share_server_running: bool,
    /// 分享服务是否启动中
    share_server_starting: bool,
    /// 分享服务停止信号发送端
    share_server_stop: Option<crate::share::ShareStopTx>,
    /// 分享服务监听端口
    share_server_port: u16,
    /// 分享管理器
    share_manager: Option<crate::share::ShareManager>,
    /// 下载统计管理器
    share_stats: Option<crate::share::store::StatsManager>,
    /// 下载统计缓存（UI 层缓存，避免每帧加锁）
    share_stats_cache: Option<crate::share::store::ShareStats>,
    /// 本机 IP 地址列表（供生成链接）
    share_local_ips: Vec<String>,
    /// 选中的 IP 索引
    share_selected_ip: usize,
    /// 分享列表缓存（UI 层缓存，避免每帧加锁）
    share_list_cache: Vec<crate::share::ShareRecord>,
    /// 分享列表搜索关键字
    share_list_search: String,
    /// 分享列表筛选（0=全部, 1=文件, 2=目录, 3=上传）
    share_list_filter: u8,
    /// 批量选中的 token 集合
    share_selected_tokens: std::collections::HashSet<String>,
    /// 正在编辑的分享 token（None 表示未在编辑）
    share_editing_token: Option<String>,
    /// 编辑表单：备注
    share_edit_label: String,
    /// 编辑表单：启用状态
    share_edit_enabled: bool,
    /// 编辑表单：新密码（留空且未勾选清除则不修改）
    share_edit_password: String,
    /// 编辑表单：是否清除密码
    share_edit_clear_pwd: bool,
    /// 编辑表单：是否修改密码（勾选后应用密码字段/清除）
    share_edit_change_pwd: bool,
    /// 编辑表单：过期预设
    share_edit_expire: crate::share::store::ShareExpirePreset,
    /// 编辑表单：是否修改过期时间
    share_edit_change_expire: bool,
    /// 编辑表单：下载次数上限（字符串，空=不限）
    share_edit_max_dl: String,
    /// 编辑表单：是否修改下载上限
    share_edit_change_max_dl: bool,
    /// 编辑表单：重新指向的新路径（留空=不修改）
    share_edit_new_path: String,
    /// 编辑表单：被编辑记录的类型 0=文件 1=目录 2=上传
    share_edit_kind: u8,
    /// 编辑表单：状态消息
    share_edit_message: String,
    /// 创建分享表单：路径
    share_form_path: String,
    /// 创建分享表单：路径对应的大小缓存（U2：避免每帧同步扫描大目录卡 UI）
    share_form_size_cache: Option<(String, (u64, u64))>,
    /// 创建分享表单：类型（0=文件下载 1=目录下载 2=上传收件箱）
    share_form_kind: u8,
    /// 创建分享表单：过期预设
    share_form_expire: crate::share::ShareExpirePreset,
    /// 创建分享表单：最大下载次数（空=不限）
    share_form_max_downloads: String,
    /// 创建分享表单：备注标签
    share_form_label: String,
    /// 创建分享表单：访问密码（空=无密码）
    share_form_password: String,
    /// 创建分享表单：自定义短链接（空=随机生成）
    share_form_custom_token: String,
    /// 创建分享表单：端口（启动服务时用）
    share_form_port: String,
    /// 最近生成的链接 token（用于突出展示）
    share_last_token: Option<String>,
    /// 操作消息（创建/删除等反馈）
    share_message: String,
    /// 启动结果接收端
    share_start_rx: Option<crossbeam_channel::Receiver<std::result::Result<(u16, crate::share::ShareStopTx), String>>>,

    // ===== 屏幕投屏模块状态 =====
    /// 当前投屏模式（Idle / Sender / Receiver）
    screen_mode: crate::screen_share::ScreenShareMode,
    /// 投屏事件接收端（后台线程 → 主线程）
    screen_event_rx: Option<crossbeam_channel::Receiver<crate::screen_share::ScreenShareEvent>>,
    /// 投屏句柄（drop 即停止后台线程）
    screen_handle: Option<crate::screen_share::ScreenShareHandle>,
    /// mDNS 发现句柄（发送方注册 / 接收方浏览）
    screen_discovery: Option<crate::screen_share::ScreenDiscoveryHandle>,
    /// 发现的投屏发送方列表（接收方模式）
    screen_senders: Vec<crate::screen_share::ScreenSenderDevice>,
    /// 设备列表更新接收端（发现线程 → 主线程）
    screen_device_rx: Option<crossbeam_channel::Receiver<Vec<crate::screen_share::ScreenSenderDevice>>>,
    /// 选中的发送方索引（接收方模式）
    screen_selected_sender: Option<usize>,
    /// 发送方控制句柄（用于广播聊天消息）
    screen_sender_control: Option<crate::screen_share::sender::SenderControl>,
    /// 接收方共享状态（用于读取视频帧和发送聊天）
    screen_receiver_state: Option<crate::screen_share::receiver::ReceiverState>,
    /// 已连接的观众列表（发送方模式）
    screen_viewers: Vec<crate::screen_share::ViewerInfo>,
    /// 聊天消息历史
    screen_chat_messages: Vec<crate::screen_share::ChatMessage>,
    /// 聊天输入框内容
    screen_chat_input: String,
    /// 投屏统计
    screen_stats: crate::screen_share::ScreenStats,
    /// 投屏错误消息（最近一条，显示后清空）
    screen_error: Option<String>,
    /// macOS 权限缺失标志（屏幕录制或麦克风）
    screen_permission_denied: bool,
    /// 权限缺失类型：None 表示未缺失，Some(kind) 表示缺失的具体权限
    screen_permission_kind: Option<crate::screen_share::PermissionKind>,
    /// 发送方是否已成功发起投屏（信令服务+mDNS 注册完成）
    screen_started: bool,
    /// 发送方配置：目标帧率
    screen_fps: u32,
    /// 发送方配置：VP8 目标码率 (bps)
    screen_bitrate: u32,
    /// 发送方配置：显示器索引
    screen_display_idx: usize,
    /// 可用显示器列表
    screen_displays: Vec<(usize, String)>,
    /// 视频纹理句柄（egui 渲染用，接收方模式）
    screen_texture: Option<egui::TextureHandle>,
    /// 发送方信令端口（用于显示）
    screen_signal_port: u16,
    /// 已连接的发送方设备名（接收方模式）
    screen_connected_sender: Option<String>,
}

/// 接收服务后台启动成功后回传的资源
struct ServerStartResult {
    port: u16,
    handle: crate::transfer::ServerHandle,
    discovery: crate::transfer::DiscoveryHandle,
    device_rx: crossbeam_channel::Receiver<Vec<crate::transfer::DiscoveredDevice>>,
}

/// 加载系统 CJK 字体 + 符号字体并注入 egui，解决中文与 Unicode 符号显示为方框（tofu）的问题。
///
/// egui 默认字体仅含拉丁字形，不含中文与大部分 Unicode 符号。这里按平台尝试加载：
/// 1. 系统中文字体（PingFang/微软雅黑/Noto CJK 等）- 解决中文
/// 2. 系统符号字体（Apple Symbols/Segoe UI Symbol/DejaVu 等）- 解决 ⇆ ⇄ ◷ ▣ ⚙ ≡ ● ✕ ↑ 等符号
///
/// 将其作为 Proportional 与 Monospace 字体族的回退项追加到列表末尾：
/// 拉丁字符仍用默认字体渲染，中文/符号自动回退到对应字体。
fn setup_cjk_fonts(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();
    let mut loaded_any = false;

    // 1. 加载 CJK 字体
    if let Some(font_data) = load_system_cjk_font() {
        fonts.font_data.insert("cjk".to_owned(), font_data);
        fonts
            .families
            .entry(egui::FontFamily::Proportional)
            .or_default()
            .push("cjk".to_owned());
        fonts
            .families
            .entry(egui::FontFamily::Monospace)
            .or_default()
            .push("cjk".to_owned());
        loaded_any = true;
        tracing::info!("已加载系统中文字体，中文渲染已启用");
    } else {
        tracing::warn!("未找到可用的系统中文字体，中文可能显示为方框");
    }

    // 2. 加载符号字体（覆盖 ⇆ ⇄ ◷ ▣ ⚙ ≡ ● ✕ ↑ 等单色 Unicode 符号）
    if let Some(font_data) = load_system_symbol_font() {
        fonts.font_data.insert("symbols".to_owned(), font_data);
        fonts
            .families
            .entry(egui::FontFamily::Proportional)
            .or_default()
            .push("symbols".to_owned());
        fonts
            .families
            .entry(egui::FontFamily::Monospace)
            .or_default()
            .push("symbols".to_owned());
        loaded_any = true;
        tracing::info!("已加载系统符号字体，Unicode 符号渲染已启用");
    } else {
        tracing::warn!("未找到可用的系统符号字体，部分符号可能显示为方框");
    }

    if loaded_any {
        ctx.set_fonts(fonts);
    }
}

/// 按平台尝试加载系统自带的符号字体，返回第一个成功读取的字体数据。
/// 覆盖 ⇆ ⇄ ◷ ▣ ⚙ ≡ ● ✕ ↑ ▸ 等单色 Unicode 符号（不含彩色 emoji）。
fn load_system_symbol_font() -> Option<egui::FontData> {
    let candidates: &[&str] = &[
        // macOS：Apple Symbols.ttf（覆盖箭头/几何/数学/杂项符号）
        "/System/Library/Fonts/Apple Symbols.ttf",
        "/System/Library/Fonts/Helvetica.ttc",
        // Windows：Segoe UI Symbol / Segoe MDL2 Assets
        "C:\\Windows\\Fonts\\seguisym.ttf",
        "C:\\Windows\\Fonts\\segmdl2.ttf",
        // Linux：DejaVu Sans / Noto Sans Symbols / Symbola
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/noto/NotoSansSymbols.ttf",
        "/usr/share/fonts/truetype/noto/NotoSansSymbols.ttf",
        "/usr/share/fonts/Symbola.ttf",
        "/usr/share/fonts/truetype/symbola/Symbola.ttf",
    ];

    for path in candidates {
        match std::fs::read(path) {
            Ok(data) => {
                tracing::info!("加载符号字体: {}", path);
                return Some(egui::FontData::from_owned(data));
            }
            Err(_) => continue,
        }
    }
    None
}

/// 按平台尝试加载系统自带的中文字体，返回第一个成功读取的字体数据。
fn load_system_cjk_font() -> Option<egui::FontData> {
    // 候选字体路径，按平台与优先级排列
    let candidates: &[&str] = &[
        // macOS：PingFang / Heiti / Hiragino / Arial Unicode
        "/System/Library/Fonts/PingFang.ttc",
        "/System/Library/Fonts/STHeiti Light.ttc",
        "/System/Library/Fonts/Hiragino Sans GB.ttc",
        "/Library/Fonts/Arial Unicode.ttf",
        "/System/Library/Fonts/Supplemental/Arial Unicode.ttf",
        // Windows：微软雅黑 / 黑体 / 宋体
        "C:\\Windows\\Fonts\\msyh.ttc",
        "C:\\Windows\\Fonts\\msyhbd.ttc",
        "C:\\Windows\\Fonts\\simhei.ttf",
        "C:\\Windows\\Fonts\\simsun.ttc",
        // Linux：Noto CJK / 文泉驿
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/wqy-zenhei/wqy-zenhei.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
    ];

    for path in candidates {
        match std::fs::read(path) {
            Ok(data) => {
                tracing::info!("加载中文字体: {}", path);
                return Some(egui::FontData::from_owned(data));
            }
            Err(_) => continue,
        }
    }
    None
}

impl AutosyncApp {
    /// 创建应用实例：加载配置，初始化各页面状态
    pub fn new(cc: &eframe::CreationContext) -> Self {
        // 注入中文字体，避免界面乱码
        setup_cjk_fonts(&cc.egui_ctx);
        // 应用统一深色主题 + 间距样式（字体加载之后，避免覆盖字体定义）
        theme::apply(&cc.egui_ctx);

        let (config, config_missing) = match Config::load() {
            Ok(c) => (c, false),
            Err(_) => (Config::default(), true),
        };
        let sync_targets = config.targets.iter().map(|t| (t.clone(), true)).collect();
        let space_scan_root = config.source.clone();
        let share_form_port = config.share_server_port.to_string();
        Self {
            form_source: config.source.clone(),
            form_targets: config.targets.join("\n"),
            form_mode: config.mode.clone(),
            form_exclude_names: config.exclude_names.join("\n"),
            form_exclude: config.exclude.join("\n"),
            form_delete_orphans: config.delete_orphans,
            form_sync_variant: config.sync_variant.clone(),
            form_versioning: config.versioning,
            form_versioning_dir: config.versioning_dir.clone().unwrap_or_default(),
            form_versioning_keep: config.versioning_keep,
            form_parallel_workers: config.parallel_workers,
            form_verify_hash: config.verify_hash,
            form_detect_renames: config.detect_renames,
            form_scheduled_sync_enabled: config.scheduled_sync_enabled,
            form_scheduled_sync_interval_min: config.scheduled_sync_interval_min,
            form_share_save_dir: config.share_save_dir.clone(),
            form_share_max_upload_mb: (config.share_max_upload_size / (1024 * 1024)).to_string(),
            volumes: list_volumes(),
            config,
            config_missing,
            current_tab: Tab::Overview,
            last_volume_refresh: Instant::now(),
            watching: false,
            watcher: None,
            mount_rx: None,
            sync_targets,
            sync_mode: SyncMode::Copy,
            sync_running: false,
            sync_progress_rx: None,
            sync_result_rx: None,
            sync_cancel: None,
            pending_disk_check: None,
            disk_check_rx: None,
            disk_check_estimating: false,
            sync_stats: None,
            last_sync_time: None,
            sync_current: String::new(),
            sync_counts: (0, 0, 0),
            sync_total: 0,
            sync_processed: 0,
            sync_log: Vec::new(),
            sync_start_time: None,
            sync_start_processed: 0,
            sync_speed: 0.0,
            sync_eta_secs: None,
            sync_history: Vec::new(),
            scheduled_sync_state: ScheduledSyncState::Idle,
            last_scheduled_sync: None,
            form_message: String::new(),
            log_filter: "INFO".to_string(),
            log_search: String::new(),
            log_buffer: Vec::new(),
            auto_scroll: true,
            space_scan_root,
            space_quick_stats_cache: None,
            space_scan_kind: SpaceScanKind::Folders,
            space_scan_running: false,
            space_scan_progress_rx: None,
            space_scan_result_rx: None,
            space_scan_cancel: None,
            space_scan_current: String::new(),
            space_scan_files_scanned: 0,
            space_scan_bytes_scanned: 0,
            space_folders: Vec::new(),
            space_selected_folder_idx: None,
            space_folder_selected: Vec::new(),
            space_large_files: Vec::new(),
            space_file_selected: Vec::new(),
            space_move_target: String::new(),
            space_action_message: String::new(),
            space_pending_delete: None,
            space_pending_delete_dirs: None,
            space_move_running: false,
            space_move_progress_rx: None,
            space_move_result_rx: None,
            space_move_cancel: None,
            space_move_current: String::new(),
            space_move_processed: 0,
            space_move_total: 0,
            space_move_stats: None,
            transfer_device_name: format!(
                "AutoSync-{:04x}",
                (std::process::id() & 0xFFFF) as u16
            ),
            transfer_save_dir: dirs::download_dir()
                .or_else(dirs::home_dir)
                .map(|d| d.join("AutoSync_Received").display().to_string())
                .unwrap_or_default(),
            transfer_server_running: false,
            transfer_server_starting: false,
            transfer_server_stop: None,
            transfer_server_port: 0,
            transfer_auth_token: String::new(),
            transfer_devices: Vec::new(),
            transfer_discovery: None,
            transfer_device_rx: None,
            transfer_selected_device: None,
            transfer_selected_files: Vec::new(),
            transfer_size_cache: None,
            transfer_sending: false,
            transfer_progress_rx: None,
            transfer_result_rx: None,
            transfer_cancel: None,
            transfer_current: String::new(),
            transfer_processed_bytes: 0,
            transfer_total_bytes: 0,
            transfer_counts: (0, 0, 0),
            transfer_stats: None,
            transfer_log: Vec::new(),
            transfer_receive_stats: None,
            transfer_receive_progress_rx: None,
            transfer_receive_result_rx: None,
            transfer_receive_current: String::new(),
            transfer_receive_counts: (0, 0, 0),
            transfer_receive_processed_bytes: 0,
            transfer_receive_total_bytes: 0,
            transfer_server_progress_tx: None,
            transfer_server_result_tx: None,
            transfer_server_cancel: None,
            transfer_server_start_rx: None,
            transfer_mode: crate::transfer::ConnectionMode::Local,
            transfer_iroh_handle: None,
            transfer_iroh_endpoint_id: String::new(),
            transfer_iroh_target_id: String::new(),
            transfer_iroh_target_name: String::new(),
            transfer_netbird_target_ip: String::new(),
            transfer_netbird_target_name: String::new(),
            transfer_netbird_target_port: "0".to_string(),
            transfer_netbird_target_token: String::new(),
            transfer_iroh_start_rx: None,
            update_check_rx: None,
            update_status: None,
            last_update_check: None,
            update_download_rx: None,
            update_download_progress: None,
            update_download_path: None,
            update_download_error: None,
            share_server_running: false,
            share_server_starting: false,
            share_server_stop: None,
            share_server_port: 0,
            share_manager: None,
            share_stats: None,
            share_stats_cache: None,
            share_local_ips: crate::share::store::list_local_ipv4_addresses(),
            share_selected_ip: 0,
            share_list_cache: Vec::new(),
            share_list_search: String::new(),
            share_list_filter: 0,
            share_selected_tokens: std::collections::HashSet::new(),
            share_editing_token: None,
            share_edit_label: String::new(),
            share_edit_enabled: true,
            share_edit_password: String::new(),
            share_edit_clear_pwd: false,
            share_edit_change_pwd: false,
            share_edit_expire: crate::share::store::ShareExpirePreset::Never,
            share_edit_change_expire: false,
            share_edit_max_dl: String::new(),
            share_edit_change_max_dl: false,
            share_edit_new_path: String::new(),
            share_edit_kind: 0,
            share_edit_message: String::new(),
            share_form_path: String::new(),
            share_form_size_cache: None,
            share_form_kind: 0,
            share_form_expire: crate::share::ShareExpirePreset::Never,
            share_form_max_downloads: String::new(),
            share_form_label: String::new(),
            share_form_password: String::new(),
            share_form_custom_token: String::new(),
            share_form_port,
            share_last_token: None,
            share_message: String::new(),
            share_start_rx: None,
            screen_mode: crate::screen_share::ScreenShareMode::Idle,
            screen_event_rx: None,
            screen_handle: None,
            screen_discovery: None,
            screen_senders: Vec::new(),
            screen_device_rx: None,
            screen_selected_sender: None,
            screen_sender_control: None,
            screen_receiver_state: None,
            screen_viewers: Vec::new(),
            screen_chat_messages: Vec::new(),
            screen_chat_input: String::new(),
            screen_stats: crate::screen_share::ScreenStats::default(),
            screen_error: None,
            screen_permission_denied: false,
            screen_permission_kind: None,
            screen_started: false,
            screen_fps: 30,
            screen_bitrate: 4_000_000,
            screen_display_idx: 0,
            screen_displays: crate::screen_share::capture::list_displays(),
            screen_texture: None,
            screen_signal_port: 0,
            screen_connected_sender: None,
        }
    }

    /// 拉取日志通道中的新条目，追加到缓冲（最多保留 1000 条）
    fn poll_logs(&mut self) {
        let rx = logger::log_receiver();
        while let Ok(entry) = rx.try_recv() {
            self.log_buffer.push(entry);
        }
        if self.log_buffer.len() > 1000 {
            let excess = self.log_buffer.len() - 1000;
            self.log_buffer.drain(0..excess);
        }
    }

    /// 定时刷新卷列表（每 3 秒一次）
    fn maybe_refresh_volumes(&mut self) {
        if self.last_volume_refresh.elapsed() >= Duration::from_secs(3) {
            self.volumes = list_volumes();
            self.last_volume_refresh = Instant::now();
        }
    }

    /// 处理 watcher 回调发回的挂载事件，匹配配置目标时触发同步。
    /// 先从通道收集所有挂载事件，避免在借用接收端时再可变借用 self。
    fn handle_mount_events(&mut self) {
        let names: Vec<String> = match &self.mount_rx {
            Some(rx) => {
                let mut v = Vec::new();
                while let Ok(name) = rx.try_recv() {
                    v.push(name);
                }
                v
            }
            None => return,
        };
        for name in names {
            let matched = self.config.targets.iter().find(|t| {
                t == &&name || self.config.resolve_target(t) == self.config.resolve_target(&name)
            });
            match matched {
                Some(t) => {
                    logger::push_log(
                        "INFO",
                        &format!("检测到卷挂载: {}，触发自动同步", name),
                    );
                    self.start_sync(vec![t.clone()]);
                }
                None => {
                    logger::push_log(
                        "INFO",
                        &format!("检测到卷挂载: {}（不在同步目标中）", name),
                    );
                }
            }
        }
    }

    /// 每帧拉取同步进度与最终结果
    fn poll_sync_progress(&mut self) {
        if let Some(rx) = &self.sync_progress_rx {
            while let Ok(p) = rx.try_recv() {
                self.sync_current = p.current_file;
                self.sync_counts = (p.copied, p.skipped, p.failed);
                self.sync_total = p.total;
                self.sync_processed = p.processed;
            }
        }
        // 计算同步速度和 ETA
        if self.sync_running {
            if self.sync_start_time.is_none() {
                self.sync_start_time = Some(Instant::now());
                self.sync_start_processed = self.sync_processed;
            }
            if let Some(start) = self.sync_start_time {
                let elapsed = start.elapsed().as_secs_f64();
                if elapsed > 0.5 {
                    let processed = self.sync_processed.saturating_sub(self.sync_start_processed) as f64;
                    self.sync_speed = processed / elapsed;
                    let remaining = self.sync_total.saturating_sub(self.sync_processed);
                    if self.sync_speed > 0.0 {
                        self.sync_eta_secs = Some((remaining as f64 / self.sync_speed) as u64);
                    } else {
                        self.sync_eta_secs = None;
                    }
                }
            }
        }
        if let Some(rx) = &self.sync_result_rx {
            if let Ok(stats) = rx.try_recv() {
                self.sync_running = false;
                self.sync_counts = (stats.copied, stats.skipped, stats.failed);
                self.sync_log = stats
                    .failures
                    .iter()
                    .map(|(p, e)| format!("{} - {}", p.display(), e))
                    .collect();
                if self.sync_log.len() > MAX_FAILURES {
                    self.sync_log.truncate(MAX_FAILURES);
                }
                let sync_time = chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
                self.last_sync_time = Some(sync_time.clone());
                let mode_label = if self.sync_mode == SyncMode::Move { "移动" } else { "复制" };
                let summary = if stats.cancelled {
                    format!(
                        "{} 已取消（用户终止）: 复制 {} 跳过 {} 失败 {}",
                        mode_label, stats.copied, stats.skipped, stats.failed
                    )
                } else {
                    format!(
                        "{} 完成: 复制 {} 跳过 {} 失败 {}",
                        mode_label, stats.copied, stats.skipped, stats.failed
                    )
                };
                let level = if stats.cancelled { "WARN" } else { "INFO" };
                logger::push_log(level, &summary);
                // 保存到同步历史
                let entry = SyncHistoryEntry {
                    time: sync_time,
                    copied: stats.copied,
                    skipped: stats.skipped,
                    failed: stats.failed,
                    copied_bytes: stats.copied_bytes,
                    cancelled: stats.cancelled,
                    targets: self.sync_targets.iter().filter(|(_, c)| *c).map(|(n, _)| n.clone()).collect(),
                };
                self.sync_history.push(entry);
                if self.sync_history.len() > 20 {
                    self.sync_history.remove(0);
                }
                self.sync_stats = Some(stats);
                self.sync_progress_rx = None;
                self.sync_result_rx = None;
                self.sync_cancel = None;
                self.sync_start_time = None;
                self.sync_speed = 0.0;
                self.sync_eta_secs = None;
            }
        }
    }

    /// 清除同步历史记录
    fn clear_sync_history(&mut self) {
        self.sync_history.clear();
        logger::push_log("INFO", "已清除同步历史记录");
    }

    /// 清除上次同步/预览结果
    fn clear_sync_results(&mut self) {
        self.sync_stats = None;
        self.sync_log.clear();
        self.last_sync_time = None;
    }

    /// 启动同步请求：先做磁盘空间检查，空间不足时弹框让用户确认。
    /// 实际启动后台同步线程的逻辑下移到 `confirm_sync_after_disk_check`。
    fn start_sync(&mut self, targets: Vec<String>) {
        if self.sync_running {
            logger::push_log("WARN", "已有同步任务进行中，忽略新请求");
            return;
        }
        if self.disk_check_estimating {
            logger::push_log("WARN", "磁盘空间估算进行中，忽略新请求");
            return;
        }
        // 过滤出可达目标
        let reachable: Vec<(String, PathBuf)> = targets
            .iter()
            .filter_map(|t| {
                let p = self.config.resolve_target(t);
                if p.exists() {
                    Some((t.clone(), p))
                } else {
                    logger::push_log("WARN", &format!("目标不可达，跳过: {}", t));
                    None
                }
            })
            .collect();
        if reachable.is_empty() {
            logger::push_log("WARN", "没有可达的同步目标");
            return;
        }
        let source = PathBuf::from(&self.config.source);
        if !source.exists() {
            logger::push_log(
                "ERROR",
                &format!("源目录不存在: {}", source.display()),
            );
            return;
        }

        // 磁盘空间检查：对每个目标估算待同步字节数 + 查询可用空间。
        // 估算会遍历整个源树（WalkDir + 元数据），开销与文件数成正比，
        // 放到后台线程执行，避免阻塞 GUI 线程造成界面卡顿/无响应。
        let config = self.config.clone();
        let reachable_for_thread = reachable.clone();
        let (dc_tx, dc_rx) = crossbeam_channel::bounded::<DiskCheckResult>(1);
        self.disk_check_rx = Some(dc_rx);
        self.disk_check_estimating = true;
        logger::push_log("INFO", "正在后台估算磁盘空间…");
        thread::spawn(move || {
            let mut insufficient: Vec<(String, PathBuf, u64, u64)> = Vec::new();
            let mut all_skippable = true; // 是否所有目标都空间充足或无法估算
            for (name, target_path) in &reachable_for_thread {
                // 用一个临时 cancel 句柄让估算可中断
                let cancel = SyncCancel::new();
                let required = estimate_pending_bytes(&source, target_path, &config, &cancel);
                match available_disk_space(target_path) {
                    Ok(available) => {
                        if required > available {
                            insufficient.push((
                                name.clone(),
                                target_path.clone(),
                                required,
                                available,
                            ));
                            all_skippable = false;
                        } else if required > 0 {
                            logger::push_log(
                                "INFO",
                                &format!(
                                    "目标 {}：需要 {}，可用 {}（充足）",
                                    name,
                                    format_bytes(required),
                                    format_bytes(available)
                                ),
                            );
                        }
                    }
                    Err(e) => {
                        logger::push_log(
                            "WARN",
                            &format!("目标 {} 无法查询可用空间（{}），跳过空间检查", name, e),
                        );
                    }
                }
            }
            let _ = all_skippable; // 当前未使用，保留以便未来按需扩展
            let _ = dc_tx.send((reachable_for_thread, insufficient));
        });
    }

    /// 轮询后台磁盘空间估算结果：接收后触发空间不足确认框或直接启动同步。
    fn poll_disk_check(&mut self) {
        if !self.disk_check_estimating {
            return;
        }
        let rx = match &self.disk_check_rx {
            Some(rx) => rx,
            None => return,
        };
        if let Ok((reachable, insufficient)) = rx.try_recv() {
            self.disk_check_estimating = false;
            self.disk_check_rx = None;
            if !insufficient.is_empty() {
                // 空间不足：保存待确认列表，UI 渲染时弹框让用户选择
                self.pending_disk_check = Some(insufficient);
                logger::push_log("WARN", "部分目标磁盘空间不足，等待用户确认");
                return;
            }
            // 空间充足或无法估算，直接启动同步
            self.launch_sync_thread(reachable, false);
        }
    }

    /// 用户在磁盘空间不足确认框中点击「仍然继续」后调用
    fn confirm_sync_after_disk_check(&mut self) {
        let reachable: Vec<(String, PathBuf)> = match self.pending_disk_check.take() {
            Some(items) => items
                .into_iter()
                .map(|(name, path, _req, _avail)| (name, path))
                .collect(),
            None => return,
        };
        logger::push_log("WARN", "用户选择忽略空间不足警告，继续同步");
        self.launch_sync_thread(reachable, false);
    }

    /// 启动 dry-run 预览：不写入/删除任何文件，仅列出将执行的操作。
    /// 跳过磁盘空间检查（预览不占用空间）。
    fn start_preview(&mut self, targets: Vec<String>) {
        if self.sync_running {
            logger::push_log("WARN", "已有同步任务进行中，忽略预览请求");
            return;
        }
        let reachable: Vec<(String, PathBuf)> = targets
            .iter()
            .filter_map(|t| {
                let p = self.config.resolve_target(t);
                if p.exists() {
                    Some((t.clone(), p))
                } else {
                    logger::push_log("WARN", &format!("目标不可达，跳过: {}", t));
                    None
                }
            })
            .collect();
        if reachable.is_empty() {
            logger::push_log("WARN", "没有可达的同步目标");
            return;
        }
        logger::push_log("INFO", "开始预览（dry-run，不写入任何文件）");
        self.launch_sync_thread(reachable, true);
    }

    /// 用户在磁盘空间不足确认框中点击「取消」后调用
    fn cancel_pending_disk_check(&mut self) {
        if self.pending_disk_check.take().is_some() {
            logger::push_log("INFO", "用户取消了同步（空间不足）");
        }
    }

    /// 实际启动后台同步线程：创建 channel + cancel 句柄 + 工作线程
    /// `dry_run=true` 时进入预览模式，不写入/删除任何文件
    fn launch_sync_thread(&mut self, reachable: Vec<(String, PathBuf)>, dry_run: bool) {
        if self.sync_running {
            logger::push_log("WARN", "已有同步任务进行中，忽略新请求");
            return;
        }
        if reachable.is_empty() {
            logger::push_log("WARN", "没有可达的同步目标");
            return;
        }
        let source = PathBuf::from(&self.config.source);

        // 使用有界通道(64)提供背压：配合 sync_one 的 try_send 节流，
        // 通道满时丢弃进度帧，绝不积压导致 OOM。
        let (ptx, prx) = crossbeam_channel::bounded::<SyncProgress>(64);
        let (rtx, rrx) = crossbeam_channel::bounded::<SyncStats>(8);
        // 创建取消句柄，clone 一份传给线程，主线程保留原句柄用于触发取消
        let cancel = SyncCancel::new();
        let cancel_for_thread = cancel.clone();
        self.sync_progress_rx = Some(prx);
        self.sync_result_rx = Some(rrx);
        self.sync_cancel = Some(cancel);
        self.sync_running = true;
        self.sync_counts = (0, 0, 0);
        self.sync_total = 0;
        self.sync_processed = 0;
        self.sync_current.clear();
        self.sync_log.clear();
        self.sync_stats = None;
        self.sync_start_time = None;
        self.sync_speed = 0.0;
        self.sync_eta_secs = None;

        let config = self.config.clone();
        let mode = self.sync_mode;
        thread::spawn(move || {
            let mut total = SyncStats { dry_run, ..Default::default() };
            // 取消后跳过剩余目标，避免在已取消情况下继续跑后续目标
            for (name, target_path) in reachable {
                if cancel_for_thread.is_cancelled() {
                    break;
                }
                logger::push_log("INFO", &format!("开始同步到目标: {}", name));
                match sync_one(
                    &source,
                    &target_path,
                    &config,
                    mode,
                    &cancel_for_thread,
                    Some(&ptx),
                    dry_run,
                ) {
                    Ok(s) => {
                        total.copied += s.copied;
                        total.skipped += s.skipped;
                        total.failed += s.failed;
                        total.copied_bytes += s.copied_bytes;
                        total.moved += s.moved;
                        total.removed_dirs += s.removed_dirs;
                        total.deleted_orphans += s.deleted_orphans;
                        total.hash_mismatches += s.hash_mismatches;
                        total.renamed += s.renamed;
                        total.failures.extend(s.failures);
                        total.truncated_failures += s.truncated_failures;
                        // 多目标累积后同样限制总数，溢出部分计入 truncated
                        if total.failures.len() > MAX_FAILURES {
                            let dropped = total.failures.len() - MAX_FAILURES;
                            total.failures.truncate(MAX_FAILURES);
                            total.truncated_failures += dropped as u64;
                        }
                        // dry-run 计划同样累积并限制
                        total.dry_run_plan.extend(s.dry_run_plan);
                        total.truncated_plan += s.truncated_plan;
                        if total.dry_run_plan.len() > MAX_DRY_RUN_PLAN {
                            let dropped = total.dry_run_plan.len() - MAX_DRY_RUN_PLAN;
                            total.dry_run_plan.truncate(MAX_DRY_RUN_PLAN);
                            total.truncated_plan += dropped as u64;
                        }
                        if s.cancelled {
                            total.cancelled = true;
                        }
                        let mode_label = if mode == SyncMode::Move { "移动" } else { "复制" };
                        logger::push_log(
                            "INFO",
                            &format!(
                                "目标 {} 完成 ({}): 复制 {} 移动 {} 跳过 {} 失败 {}",
                                name, mode_label, s.copied, s.moved, s.skipped, s.failed
                            ),
                        );
                        // 单个目标被取消后不再继续后续目标
                        if s.cancelled {
                            break;
                        }
                    }
                    Err(e) => {
                        let msg = format!("同步目标 {} 失败: {}", name, e);
                        logger::push_log("ERROR", &msg);
                        // 走截断 helper，与 Ok 分支的失败记录共用上限，保持对称
                        push_failure_bounded(
                            &mut total.failures,
                            &mut total.truncated_failures,
                            target_path,
                            msg,
                        );
                    }
                }
            }
            let _ = rtx.send(total);
        });
    }

    /// 终止当前正在进行的同步。立即设置取消标志，线程会在当前文件完成后退出。
    /// 幂等：sync_running=false 时调用是安全的。
    fn cancel_sync(&mut self) {
        if !self.sync_running {
            return;
        }
        if let Some(cancel) = &self.sync_cancel {
            cancel.cancel();
            logger::push_log("WARN", "用户已请求终止同步，将在当前文件完成后停止");
        }
    }

    /// 启动空间清理扫描：根据 kind 决定扫描文件夹还是大文件
    fn start_space_scan(&mut self, kind: SpaceScanKind) {
        if self.space_scan_running {
            self.space_action_message = "已有扫描进行中".to_string();
            return;
        }
        let root = match kind {
            SpaceScanKind::Folders => PathBuf::from(&self.space_scan_root),
            SpaceScanKind::Files => {
                // 钻取：使用选中的文件夹路径
                match self
                    .space_selected_folder_idx
                    .and_then(|i| self.space_folders.get(i).map(|f| f.path.clone()))
                {
                    Some(p) => p,
                    None => {
                        self.space_action_message = "未选中文件夹".to_string();
                        return;
                    }
                }
            }
        };
        if !root.exists() {
            self.space_action_message = format!("路径不存在: {}", root.display());
            return;
        }
        let (ptx, prx) = crossbeam_channel::bounded::<space_scanner::ScanProgress>(64);
        let (rtx, rrx) = crossbeam_channel::bounded::<SpaceScanResult>(8);
        let cancel = SyncCancel::new();
        let cancel_for_thread = cancel.clone();
        self.space_scan_progress_rx = Some(prx);
        self.space_scan_result_rx = Some(rrx);
        self.space_scan_cancel = Some(cancel);
        self.space_scan_running = true;
        self.space_scan_kind = kind;
        self.space_scan_current.clear();
        self.space_scan_files_scanned = 0;
        self.space_scan_bytes_scanned = 0;
        self.space_action_message.clear();

        let top_n_folders = 20usize;
        let top_n_files = 50usize;
        std::thread::spawn(move || {
            let result = match kind {
                SpaceScanKind::Folders => {
                    let cancel = SyncCancel::new(); // 占位，实际用 cancel_for_thread
                    let _ = cancel; // 避免未使用警告
                    let r = space_scanner::scan_largest_folders(
                        &root,
                        top_n_folders,
                        &cancel_for_thread,
                        Some(&ptx),
                    );
                    r.map(SpaceScanResult::Folders)
                }
                SpaceScanKind::Files => {
                    let r = space_scanner::scan_largest_files(
                        &root,
                        top_n_files,
                        &cancel_for_thread,
                        Some(&ptx),
                    );
                    r.map(SpaceScanResult::Files)
                }
            };
            // 失败时返回空结果，避免 channel 阻塞
            let result = result.unwrap_or_else(|e| {
                crate::logger::push_log("ERROR", &format!("空间扫描失败: {e}"));
                match kind {
                    SpaceScanKind::Folders => SpaceScanResult::Folders(Vec::new()),
                    SpaceScanKind::Files => SpaceScanResult::Files(Vec::new()),
                }
            });
            let _ = rtx.send(result);
        });
    }

    /// 每帧拉取空间扫描进度与结果
    fn poll_space_scan_progress(&mut self) {
        if let Some(rx) = &self.space_scan_progress_rx {
            while let Ok(p) = rx.try_recv() {
                self.space_scan_current = p.current_path;
                self.space_scan_files_scanned = p.files_scanned;
                self.space_scan_bytes_scanned = p.bytes_scanned;
            }
        }
        if let Some(rx) = &self.space_scan_result_rx {
            if let Ok(result) = rx.try_recv() {
                self.space_scan_running = false;
                match result {
                    SpaceScanResult::Folders(folders) => {
                        self.space_folders = folders;
                        self.space_selected_folder_idx = None;
                        self.space_folder_selected = vec![false; self.space_folders.len()];
                        self.space_large_files.clear();
                        self.space_file_selected.clear();
                    }
                    SpaceScanResult::Files(files) => {
                        self.space_large_files = files;
                        self.space_file_selected = vec![false; self.space_large_files.len()];
                    }
                }
                self.space_scan_progress_rx = None;
                self.space_scan_result_rx = None;
                self.space_scan_cancel = None;
            }
        }
    }

    /// 取消空间扫描
    fn cancel_space_scan(&mut self) {
        if let Some(cancel) = &self.space_scan_cancel {
            cancel.cancel();
            self.space_action_message = "正在停止扫描…".to_string();
        }
    }

    /// 钻取某文件夹：设置选中索引并启动大文件扫描
    fn drill_into_folder(&mut self, idx: usize) {
        if idx >= self.space_folders.len() {
            return;
        }
        self.space_selected_folder_idx = Some(idx);
        self.start_space_scan(SpaceScanKind::Files);
    }

    /// 启动移动：将勾选的大文件移动到目标卷的 AutoSync_Moved 子目录
    fn start_space_move(&mut self) {
        if self.space_move_running {
            self.space_action_message = "已有移动任务进行中".to_string();
            return;
        }
        // 收集勾选的文件
        let selected: Vec<PathBuf> = self
            .space_file_selected
            .iter()
            .enumerate()
            .filter_map(|(i, &sel)| {
                if sel {
                    self.space_large_files.get(i).map(|f| f.path.clone())
                } else {
                    None
                }
            })
            .collect();
        if selected.is_empty() {
            self.space_action_message = "未勾选任何文件".to_string();
            return;
        }
        if self.space_move_target.is_empty() {
            self.space_action_message = "未选择目标卷".to_string();
            return;
        }
        // 解析目标卷路径，在卷根下创建 AutoSync_Moved 子目录
        let dest_root = self.config.resolve_target(&self.space_move_target);
        if !dest_root.exists() {
            self.space_action_message = format!("目标卷不可达: {}", self.space_move_target);
            return;
        }
        let dest_dir = dest_root.join("AutoSync_Moved");

        let (ptx, prx) = crossbeam_channel::bounded::<space_scanner::ScanProgress>(64);
        let (rtx, rrx) = crossbeam_channel::bounded::<space_scanner::MoveStats>(8);
        let cancel = SyncCancel::new();
        let cancel_for_thread = cancel.clone();
        self.space_move_progress_rx = Some(prx);
        self.space_move_result_rx = Some(rrx);
        self.space_move_cancel = Some(cancel);
        self.space_move_running = true;
        self.space_move_current.clear();
        self.space_move_processed = 0;
        self.space_move_total = selected.len() as u64;
        self.space_move_stats = None;
        self.space_action_message.clear();

        std::thread::spawn(move || {
            let stats = space_scanner::move_files(&selected, &dest_dir, &cancel_for_thread, Some(&ptx));
            let _ = rtx.send(stats);
        });
    }

    /// 每帧拉取移动进度与结果
    fn poll_space_move_progress(&mut self) {
        if let Some(rx) = &self.space_move_progress_rx {
            while let Ok(p) = rx.try_recv() {
                self.space_move_current = p.current_path;
                self.space_move_processed = p.files_scanned;
            }
        }
        if let Some(rx) = &self.space_move_result_rx {
            if let Ok(stats) = rx.try_recv() {
                self.space_move_running = false;
                let msg = if stats.cancelled {
                    format!("移动已取消: 成功 {} 失败 {}", stats.moved, stats.failed)
                } else {
                    format!("移动完成: 成功 {} 失败 {}", stats.moved, stats.failed)
                };
                self.space_action_message = msg;
                self.space_move_stats = Some(stats);
                self.space_move_progress_rx = None;
                self.space_move_result_rx = None;
                self.space_move_cancel = None;
                // 移动后清除勾选（已移动的文件已不在原位）
                self.space_file_selected = vec![false; self.space_large_files.len()];
            }
        }
    }

    /// 取消移动
    fn cancel_space_move(&mut self) {
        if let Some(cancel) = &self.space_move_cancel {
            cancel.cancel();
        }
    }

    /// 确认删除：执行 delete_files
    fn confirm_space_delete(&mut self) {
        let files: Vec<PathBuf> = match self.space_pending_delete.take() {
            Some(items) => items.into_iter().map(|(p, _)| p).collect(),
            None => return,
        };
        let stats = space_scanner::delete_files(&files);
        self.space_action_message =
            format!("删除完成: 成功 {} 失败 {}", stats.deleted, stats.failed);
        // 清除勾选
        self.space_file_selected = vec![false; self.space_large_files.len()];
    }

    /// 取消删除
    fn cancel_space_delete(&mut self) {
        self.space_pending_delete = None;
    }

    /// 确认删除文件夹：执行 delete_folders（remove_dir_all）
    fn confirm_space_delete_dirs(&mut self) {
        let dirs: Vec<PathBuf> = match self.space_pending_delete_dirs.take() {
            Some(items) => items.into_iter().map(|(p, _)| p).collect(),
            None => return,
        };
        let stats = space_scanner::delete_folders(&dirs);
        self.space_action_message =
            format!("文件夹删除完成: 成功 {} 失败 {}", stats.deleted, stats.failed);
        // 从扫描结果中移除已删除的文件夹，并重置勾选
        let deleted_set: std::collections::HashSet<PathBuf> = dirs.into_iter().collect();
        self.space_folders.retain(|f| !deleted_set.contains(&f.path));
        self.space_folder_selected = vec![false; self.space_folders.len()];
        // 若当前选中文件夹已被删除，清除选中态
        if let Some(idx) = self.space_selected_folder_idx {
            if idx >= self.space_folders.len() {
                self.space_selected_folder_idx = None;
            }
        }
    }

    /// 取消删除文件夹
    fn cancel_space_delete_dirs(&mut self) {
        self.space_pending_delete_dirs = None;
    }

    /// 开启或关闭卷监听。watcher 的 on_mount 回调通过 channel 通知主线程。
    fn set_watching(&mut self, watch: bool) {
        if watch == self.watching {
            return;
        }
        if watch {
            // 有界通道(64) + try_send：与 progress/log 通道一致，避免 watcher 异常时事件积压
            let (tx, rx) = crossbeam_channel::bounded::<String>(64);
            match VolumeWatcher::start(move |name| {
                let _ = tx.try_send(name);
            }) {
                Ok(w) => {
                    self.watcher = Some(w);
                    self.mount_rx = Some(rx);
                    self.watching = true;
                    logger::push_log("INFO", "已开启卷监听");
                }
                Err(e) => {
                    logger::push_log("ERROR", &format!("启动监听失败: {}", e));
                    self.watching = false;
                }
            }
        } else {
            // drop watcher 会触发 stop + join
            self.watcher = None;
            self.mount_rx = None;
            self.watching = false;
            logger::push_log("INFO", "已关闭卷监听");
        }
    }

    /// 同步 sync_targets 与 config.targets，保留已有勾选状态
    fn reconcile_sync_targets(&mut self) {
        let current: Vec<String> = self.sync_targets.iter().map(|(n, _)| n.clone()).collect();
        if current == self.config.targets {
            return;
        }
        let old: HashMap<String, bool> = self.sync_targets.iter().cloned().collect();
        self.sync_targets = self
            .config
            .targets
            .iter()
            .map(|t| (t.clone(), *old.get(t).unwrap_or(&true)))
            .collect();
    }

    // ===== 局域网传输方法 =====

    /// 启动接收服务（根据当前连接模式分发）
    fn start_transfer_server(&mut self) {
        if self.transfer_server_running || self.transfer_server_starting {
            return;
        }
        // 根据连接模式选择启动逻辑
        match self.transfer_mode {
            crate::transfer::ConnectionMode::Local => {
                // 局域网 mDNS + TCP 直连
                self.start_local_transfer_server();
            }
            crate::transfer::ConnectionMode::Iroh => {
                self.start_iroh_transfer_server();
            }
            crate::transfer::ConnectionMode::NetBird => {
                // NetBird 模式下接收服务复用局域网 TCP server（监听 0.0.0.0）
                // 因为 NetBird 隧道对应用层透明，TCP 连接通过 overlay IP 路由
                self.start_local_transfer_server();
            }
        }
    }

    /// 启动局域网 TCP 接收服务 + mDNS 发现（后台线程执行网络初始化，不阻塞主线程）
    fn start_local_transfer_server(&mut self) {
        let save_dir = PathBuf::from(&self.transfer_save_dir);
        let device_name = self.transfer_device_name.clone();
        self.transfer_auth_token = crate::transfer::generate_access_token();
        let auth_token = self.transfer_auth_token.clone();
        // 接收服务的 progress/result channel：主线程持有 rx，服务线程持有 tx
        let (progress_tx, progress_rx) =
            crossbeam_channel::bounded::<crate::transfer::TransferProgress>(64);
        let (result_tx, result_rx) =
            crossbeam_channel::bounded::<crate::transfer::TransferStats>(8);
        let cancel = SyncCancel::new();
        // 启动结果 channel：后台线程 → 主线程
        let (start_tx, start_rx) =
            crossbeam_channel::bounded::<std::result::Result<ServerStartResult, String>>(1);

        self.transfer_server_starting = true;
        self.transfer_iroh_start_rx = None;
        self.transfer_server_start_rx = Some(start_rx);
        self.transfer_server_progress_tx = Some(progress_tx.clone());
        self.transfer_server_result_tx = Some(result_tx.clone());
        self.transfer_receive_progress_rx = Some(progress_rx);
        self.transfer_receive_result_rx = Some(result_rx);
        self.transfer_server_cancel = Some(cancel.clone());
        self.transfer_devices.clear();

        // 在后台线程执行所有阻塞的网络操作（TCP bind + mDNS register/browse），
        // 避免主线程被 ServiceDaemon::new() / register() / browse() 阻塞导致 UI 卡死。
        std::thread::Builder::new()
            .name("transfer-server-start".to_string())
            .spawn(move || {
                let result = (|| -> std::result::Result<ServerStartResult, String> {
                    // 1. 启动 TCP 接收服务
                    let (port, handle) = crate::transfer::start_server(
                        save_dir,
                        progress_tx,
                        result_tx,
                        cancel,
                        auth_token.clone(),
                    ).map_err(|e| format!("启动 TCP 服务失败: {e}"))?;

                    // 2. 启动 mDNS 发现（注册本机服务 + 浏览其他设备）
                    let (dev_tx, dev_rx) = crossbeam_channel::bounded::<
                        Vec<crate::transfer::DiscoveredDevice>
                    >(16);
                    let disc = crate::transfer::discovery::start(
                        &device_name, port, &auth_token, dev_tx,
                    ).map_err(|e| format!("启动 mDNS 发现失败: {e}"))?;

                    Ok(ServerStartResult { port, handle, discovery: disc, device_rx: dev_rx })
                })();

                // 无论成功失败，把结果发回主线程（send 失败说明主线程已关闭，忽略）
                let _ = start_tx.send(result);
            })
            .ok();

        logger::push_log("INFO", "正在启动接收服务...");
    }

    /// 启动 iroh P2P 接收服务
    fn start_iroh_transfer_server(&mut self) {
        let save_dir = PathBuf::from(&self.transfer_save_dir);
        let device_name = self.transfer_device_name.clone();
        let (progress_tx, progress_rx) =
            crossbeam_channel::bounded::<crate::transfer::TransferProgress>(64);
        let (result_tx, result_rx) =
            crossbeam_channel::bounded::<crate::transfer::TransferStats>(8);
        let cancel = SyncCancel::new();
        // iroh 启动结果 channel：后台线程 -> 主线程（返回 endpoint_id + handle 或错误）
        let (start_tx, start_rx) = crossbeam_channel::bounded::<
            std::result::Result<(String, crate::transfer::IrohTransferHandle), String>,
        >(1);

        self.transfer_server_starting = true;
        self.transfer_server_start_rx = None; // iroh 模式不用 ServerStartResult
        self.transfer_iroh_start_rx = Some(start_rx);
        self.transfer_server_progress_tx = Some(progress_tx.clone());
        self.transfer_server_result_tx = Some(result_tx.clone());
        self.transfer_receive_progress_rx = Some(progress_rx);
        self.transfer_receive_result_rx = Some(result_rx);
        self.transfer_server_cancel = Some(cancel.clone());

        std::thread::Builder::new()
            .name("iroh-server-start".to_string())
            .spawn(move || {
                let result = crate::transfer::start_iroh_server(
                    device_name,
                    save_dir,
                    progress_tx,
                    result_tx,
                    cancel,
                );
                match result {
                    Ok(r) => {
                        let _ = start_tx.send(Ok((r.endpoint_id, r.handle)));
                    }
                    Err(e) => {
                        let _ = start_tx.send(Err(e.to_string()));
                    }
                }
            })
            .ok();

        logger::push_log("INFO", "正在启动 iroh P2P 接收服务...");
    }

    /// 停止接收服务（根据连接模式清理对应资源）
    fn stop_transfer_server(&mut self) {
        // 先发送取消信号，让正在进行的传输保存续传进度
        if let Some(cancel) = &self.transfer_server_cancel {
            cancel.cancel();
        }
        // 清理所有模式的 handle（无论当前是什么模式）
        if let Some(mut h) = self.transfer_server_stop.take() {
            h.stop();
        }
        if let Some(mut h) = self.transfer_iroh_handle.take() {
            h.stop();
        }
        self.transfer_discovery = None;
        self.transfer_iroh_endpoint_id.clear();

        // 公共清理
        self.transfer_server_cancel = None;
        self.transfer_server_progress_tx = None;
        self.transfer_server_result_tx = None;
        self.transfer_receive_progress_rx = None;
        self.transfer_receive_result_rx = None;
        self.transfer_server_start_rx = None;
        self.transfer_iroh_start_rx = None;
        self.transfer_device_rx = None;
        self.transfer_server_running = false;
        self.transfer_server_starting = false;
        self.transfer_server_port = 0;
        self.transfer_auth_token.clear();
        self.transfer_devices.clear();
        self.transfer_selected_device = None;
        logger::push_log("INFO", "接收服务已停止");
    }

    /// 启动发送（根据当前连接模式分发）
    fn start_send(&mut self) {
        if self.transfer_sending {
            return;
        }
        match self.transfer_mode {
            crate::transfer::ConnectionMode::Local => {
                self.start_local_send();
            }
            crate::transfer::ConnectionMode::Iroh => {
                self.start_iroh_send();
            }
            crate::transfer::ConnectionMode::NetBird => {
                self.start_netbird_send();
            }
        }
    }

    /// 局域网发送：连接选中的目标设备，发送选中的文件
    fn start_local_send(&mut self) {
        let target = match self.transfer_selected_device.and_then(|i| self.transfer_devices.get(i).cloned()) {
            Some(t) => t,
            None => {
                logger::push_log("WARN", "未选中目标设备");
                return;
            }
        };
        if self.transfer_selected_files.is_empty() {
            logger::push_log("WARN", "未选择待发送文件");
            return;
        }
        let (progress_tx, progress_rx) =
            crossbeam_channel::bounded::<crate::transfer::TransferProgress>(64);
        let (result_tx, result_rx) =
            crossbeam_channel::bounded::<crate::transfer::TransferStats>(8);
        let cancel = SyncCancel::new();
        let files = self.transfer_selected_files.clone();

        self.transfer_sending = true;
        self.transfer_current.clear();
        self.transfer_processed_bytes = 0;
        self.transfer_total_bytes = 0;
        self.transfer_counts = (0, 0, files.len() as u64);
        self.transfer_log.clear();
        self.transfer_stats = None;
        self.transfer_progress_rx = Some(progress_rx);
        self.transfer_result_rx = Some(result_rx);
        self.transfer_cancel = Some(cancel.clone());

        crate::transfer::start_send(
            target,
            files,
            progress_tx,
            result_tx,
            cancel,
            self.transfer_device_name.clone(),
        );
        logger::push_log("INFO", "开始发送文件");
    }

    /// iroh P2P 发送：连接对端 EndpointId，发送选中的文件
    fn start_iroh_send(&mut self) {
        let target_id = self.transfer_iroh_target_id.trim().to_string();
        let target_name = if self.transfer_iroh_target_name.trim().is_empty() {
            "iroh-device".to_string()
        } else {
            self.transfer_iroh_target_name.trim().to_string()
        };
        if target_id.is_empty() {
            logger::push_log("WARN", "未输入对端 EndpointId");
            return;
        }
        if self.transfer_selected_files.is_empty() {
            logger::push_log("WARN", "未选择待发送文件");
            return;
        }
        let (progress_tx, progress_rx) =
            crossbeam_channel::bounded::<crate::transfer::TransferProgress>(64);
        let (result_tx, result_rx) =
            crossbeam_channel::bounded::<crate::transfer::TransferStats>(8);
        let cancel = SyncCancel::new();
        let files = self.transfer_selected_files.clone();

        self.transfer_sending = true;
        self.transfer_current.clear();
        self.transfer_processed_bytes = 0;
        self.transfer_total_bytes = 0;
        self.transfer_counts = (0, 0, files.len() as u64);
        self.transfer_log.clear();
        self.transfer_stats = None;
        self.transfer_progress_rx = Some(progress_rx);
        self.transfer_result_rx = Some(result_rx);
        self.transfer_cancel = Some(cancel.clone());

        crate::transfer::start_iroh_send(
            target_id,
            target_name,
            files,
            progress_tx,
            result_tx,
            cancel,
            self.transfer_device_name.clone(),
        );
        logger::push_log("INFO", "开始通过 iroh 发送文件");
    }

    /// NetBird 发送：连接对端 overlay IP，发送选中的文件
    fn start_netbird_send(&mut self) {
        let ip = self.transfer_netbird_target_ip.trim().to_string();
        let name = if self.transfer_netbird_target_name.trim().is_empty() {
            "netbird-device".to_string()
        } else {
            self.transfer_netbird_target_name.trim().to_string()
        };
        let port: u16 = self.transfer_netbird_target_port.trim().parse().unwrap_or(0);
        let auth_token = self.transfer_netbird_target_token.trim().to_string();
        if ip.is_empty() || port == 0 {
            logger::push_log("WARN", "未输入有效的对端 IP 或端口");
            return;
        }
        if auth_token.is_empty() {
            logger::push_log("WARN", "未输入对端接收口令");
            return;
        }
        if self.transfer_selected_files.is_empty() {
            logger::push_log("WARN", "未选择待发送文件");
            return;
        }
        let target = crate::transfer::NetbirdDevice {
            name,
            overlay_ip: ip,
            port,
            auth_token,
        };
        let (progress_tx, progress_rx) =
            crossbeam_channel::bounded::<crate::transfer::TransferProgress>(64);
        let (result_tx, result_rx) =
            crossbeam_channel::bounded::<crate::transfer::TransferStats>(8);
        let cancel = SyncCancel::new();
        let files = self.transfer_selected_files.clone();

        self.transfer_sending = true;
        self.transfer_current.clear();
        self.transfer_processed_bytes = 0;
        self.transfer_total_bytes = 0;
        self.transfer_counts = (0, 0, files.len() as u64);
        self.transfer_log.clear();
        self.transfer_stats = None;
        self.transfer_progress_rx = Some(progress_rx);
        self.transfer_result_rx = Some(result_rx);
        self.transfer_cancel = Some(cancel.clone());

        crate::transfer::start_netbird_send(
            target,
            files,
            progress_tx,
            result_tx,
            cancel,
            self.transfer_device_name.clone(),
        );
        logger::push_log("INFO", "开始通过 NetBird 发送文件");
    }

    /// 取消发送
    fn cancel_send(&mut self) {
        if let Some(cancel) = &self.transfer_cancel {
            cancel.cancel();
            logger::push_log("WARN", "用户已请求取消发送");
        }
    }

    /// 清除传输结果统计
    fn clear_transfer_results(&mut self) {
        self.transfer_stats = None;
        self.transfer_receive_stats = None;
        self.transfer_receive_counts = (0, 0, 0);
        self.transfer_log.clear();
    }

    /// 每帧轮询传输相关通道：启动结果 / 设备列表 / 发送进度 / 发送结果 / 接收进度 / 接收结果。
    /// 每个通道限制拉取次数，避免 channel 积压时主线程 busy loop。
    fn poll_transfer_progress(&mut self) {
        // 后台启动结果（TCP server + mDNS 初始化完成/失败）
        if let Some(rx) = &self.transfer_server_start_rx {
            match rx.try_recv() {
                Ok(Ok(result)) => {
                    self.transfer_server_starting = false;
                    self.transfer_server_running = true;
                    self.transfer_server_port = result.port;
                    self.transfer_server_stop = Some(result.handle);
                    self.transfer_discovery = Some(result.discovery);
                    self.transfer_device_rx = Some(result.device_rx);
                    self.transfer_server_start_rx = None;
                    logger::push_log(
                        "INFO",
                        &format!("接收服务已启动，端口 {}", result.port),
                    );
                }
                Ok(Err(e)) => {
                    self.transfer_server_starting = false;
                    self.transfer_server_start_rx = None;
                    self.transfer_server_progress_tx = None;
                    self.transfer_server_result_tx = None;
                    self.transfer_receive_progress_rx = None;
                    self.transfer_receive_result_rx = None;
                    self.transfer_server_cancel = None;
                    logger::push_log("ERROR", &e);
                }
                Err(_) => {} // 还在启动中
            }
        }

        // iroh 接收服务启动结果（endpoint_id + handle 或错误）
        if let Some(rx) = &self.transfer_iroh_start_rx {
            match rx.try_recv() {
                Ok(Ok((endpoint_id, handle))) => {
                    self.transfer_server_starting = false;
                    self.transfer_server_running = true;
                    self.transfer_iroh_endpoint_id = endpoint_id.clone();
                    self.transfer_iroh_handle = Some(handle);
                    self.transfer_iroh_start_rx = None;
                    logger::push_log(
                        "INFO",
                        &format!("iroh 接收服务已启动，EndpointId: {}", endpoint_id),
                    );
                }
                Ok(Err(e)) => {
                    self.transfer_server_starting = false;
                    self.transfer_iroh_start_rx = None;
                    self.transfer_server_progress_tx = None;
                    self.transfer_server_result_tx = None;
                    self.transfer_receive_progress_rx = None;
                    self.transfer_receive_result_rx = None;
                    self.transfer_server_cancel = None;
                    logger::push_log("ERROR", &e);
                }
                Err(_) => {} // 还在启动中
            }
        }

        // 设备列表更新（限制每帧最多拉取 4 次，防止 busy loop）
        if let Some(rx) = &self.transfer_device_rx {
            for _ in 0..4 {
                match rx.try_recv() {
                    Ok(devs) => {
                        self.transfer_devices = devs;
                        // 若选中设备已失效，清除选中
                        if let Some(idx) = self.transfer_selected_device {
                            if idx >= self.transfer_devices.len() {
                                self.transfer_selected_device = None;
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
        }
        // 发送进度（限制每帧最多拉取 8 次，保留最新值）
        if let Some(rx) = &self.transfer_progress_rx {
            for _ in 0..8 {
                match rx.try_recv() {
                    Ok(p) => {
                        self.transfer_current = p.current_file;
                        self.transfer_processed_bytes = p.processed_bytes;
                        self.transfer_total_bytes = p.total_bytes;
                        self.transfer_counts.0 = p.files_done;
                        self.transfer_counts.2 = p.files_total;
                    }
                    Err(_) => break,
                }
            }
        }
        // 发送结果
        if let Some(rx) = &self.transfer_result_rx {
            if let Ok(stats) = rx.try_recv() {
                self.transfer_sending = false;
                self.transfer_counts.0 = stats.files_sent;
                self.transfer_counts.1 = stats.files_failed;
                self.transfer_counts.2 = stats.files_sent + stats.files_failed;
                self.transfer_log = stats
                    .failures
                    .iter()
                    .map(|(p, e)| format!("{} - {}", p.display(), e))
                    .collect();
                if self.transfer_log.len() > MAX_FAILURES {
                    self.transfer_log.truncate(MAX_FAILURES);
                }
                let level = if stats.cancelled { "WARN" } else { "INFO" };
                let msg = if stats.cancelled {
                    format!(
                        "发送已取消: 成功 {} 失败 {}",
                        stats.files_sent, stats.files_failed
                    )
                } else {
                    format!(
                        "发送完成: 成功 {} 失败 {}",
                        stats.files_sent, stats.files_failed
                    )
                };
                logger::push_log(level, &msg);
                self.transfer_stats = Some(stats);
                self.transfer_progress_rx = None;
                self.transfer_result_rx = None;
                self.transfer_cancel = None;
            }
        }
        // 接收进度（限制每帧最多拉取 8 次，保留最新值）
        if let Some(rx) = &self.transfer_receive_progress_rx {
            for _ in 0..8 {
                match rx.try_recv() {
                    Ok(p) => {
                        self.transfer_receive_current = p.current_file;
                        self.transfer_receive_processed_bytes = p.processed_bytes;
                        self.transfer_receive_total_bytes = p.total_bytes;
                    }
                    Err(_) => break,
                }
            }
        }
        // 接收结果（每个连接结束发送一次，限制每帧最多拉取 4 次）
        if let Some(rx) = &self.transfer_receive_result_rx {
            for _ in 0..4 {
                match rx.try_recv() {
                    Ok(stats) => {
                        self.transfer_receive_counts.0 += stats.files_received;
                        self.transfer_receive_counts.1 += stats.files_failed;
                        self.transfer_receive_counts.2 += stats.files_received + stats.files_failed;
                        // 接收完成，清空当前文件进度
                        self.transfer_receive_current.clear();
                        self.transfer_receive_processed_bytes = 0;
                        self.transfer_receive_total_bytes = 0;
                        let level = if stats.cancelled { "WARN" } else { "INFO" };
                        let msg = format!(
                            "接收来自 {}: 成功 {} 失败 {}",
                            stats.peer_device, stats.files_received, stats.files_failed
                        );
                        logger::push_log(level, &msg);
                        self.transfer_receive_stats = Some(stats);
                    }
                    Err(_) => break,
                }
            }
        }
    }

    /// 轮询更新检查结果
    fn poll_update_check(&mut self) {
        if let Some(rx) = &self.update_check_rx {
            if let Ok(result) = rx.try_recv() {
                self.update_status = Some(result);
                self.update_check_rx = None;
            }
        }
        // 轮询下载进度
        if let Some(rx) = &self.update_download_rx {
            loop {
                match rx.try_recv() {
                    Ok(crate::updater::DownloadProgress::Downloading { downloaded, total }) => {
                        self.update_download_progress = Some((downloaded, total));
                    }
                    Ok(crate::updater::DownloadProgress::Completed(path)) => {
                        self.update_download_progress = None;
                        self.update_download_path = Some(path);
                        self.update_download_rx = None;
                        logger::push_log("INFO", "更新安装包下载完成");
                        break;
                    }
                    Ok(crate::updater::DownloadProgress::Failed(e)) => {
                        self.update_download_progress = None;
                        self.update_download_error = Some(e);
                        self.update_download_rx = None;
                        break;
                    }
                    Err(_) => break,
                }
            }
        }
    }

    /// 触发一次后台更新检查（24 小时内不重复检查）
    fn check_for_update(&mut self) {
        let should_check = match self.last_update_check {
            None => true,
            Some(t) => t.elapsed() > Duration::from_secs(86400),
        };
        if !should_check || self.update_check_rx.is_some() {
            return;
        }
        self.last_update_check = Some(Instant::now());
        self.update_check_rx = Some(crate::updater::spawn_update_check());
    }

    // ===== 链接分享模块方法 =====

    /// 启动分享 HTTP 服务
    fn start_share_server(&mut self) {
        if self.share_server_running || self.share_server_starting {
            return;
        }
        // 初始化分享管理器（若未初始化）
        if self.share_manager.is_none() {
            let store_path = crate::share::store::default_store_path();
            match crate::share::ShareManager::load(store_path) {
                Ok(mgr) => self.share_manager = Some(mgr),
                Err(e) => {
                    self.share_message = format!("加载分享记录失败: {e}");
                    logger::push_log("ERROR", &self.share_message.clone());
                    return;
                }
            }
        }

        let manager = self.share_manager.clone().unwrap();
        // 初始化统计管理器
        if self.share_stats.is_none() {
            let stats_path = crate::share::store::default_store_path()
                .with_file_name("share_stats.json");
            self.share_stats = Some(crate::share::store::StatsManager::load(stats_path));
        }
        // 刷新统计缓存
        if let Some(stats_mgr) = &self.share_stats {
            self.share_stats_cache = Some(stats_mgr.get_stats());
        }
        let stats = self.share_stats.clone().unwrap();
        let port: u16 = self.share_form_port.parse().unwrap_or(0);
        // 单文件上限用配置；单次请求总上限 = 单文件上限 × 4（允许批量上传，但防 OOM）
        let max_upload = self.config.share_max_upload_size;
        let max_total = max_upload.saturating_mul(4);

        let (start_tx, start_rx) =
            crossbeam_channel::bounded::<std::result::Result<(u16, crate::share::ShareStopTx), String>>(1);
        self.share_start_rx = Some(start_rx);
        self.share_server_starting = true;

        std::thread::Builder::new()
            .name("share-server-start".to_string())
            .spawn(move || {
                let result = crate::share::start_share_server(manager, stats, port, max_upload, max_total);
                let _ = start_tx.send(result.map_err(|e| e.to_string()));
            })
            .ok();

        logger::push_log("INFO", "正在启动链接分享服务...");
    }

    /// 停止分享 HTTP 服务
    fn stop_share_server(&mut self) {
        if let Some(tx) = self.share_server_stop.take() {
            let _ = tx.send(());
        }
        self.share_server_running = false;
        self.share_server_starting = false;
        self.share_server_port = 0;
        self.share_start_rx = None;
        logger::push_log("INFO", "链接分享服务已停止");
    }

    /// 轮询分享服务启动结果
    fn poll_share_progress(&mut self) {
        if let Some(rx) = &self.share_start_rx {
            match rx.try_recv() {
                Ok(Ok((port, stop_tx))) => {
                    self.share_server_starting = false;
                    self.share_server_running = true;
                    self.share_server_port = port;
                    self.share_server_stop = Some(stop_tx);
                    logger::push_log("INFO", &format!("链接分享服务已启动，端口 {}", port));
                    self.refresh_share_list();
                }
                Ok(Err(e)) => {
                    self.share_server_starting = false;
                    self.share_message = format!("启动失败: {e}");
                    logger::push_log("ERROR", &e);
                    self.share_start_rx = None;
                }
                Err(_) => {}
            }
        }
    }

    /// 刷新分享列表缓存（从 ShareManager 拉取）
    fn refresh_share_list(&mut self) {
        if let Some(mgr) = &self.share_manager {
            self.share_list_cache = mgr.list();
        }
        // 同时刷新统计缓存
        if let Some(stats_mgr) = &self.share_stats {
            self.share_stats_cache = Some(stats_mgr.get_stats());
        }
    }

    /// 创建分享
    fn create_share(&mut self) {
        let mgr = match self.share_manager.clone() {
            Some(m) => m,
            None => {
                self.share_message = "分享服务未启动".to_string();
                return;
            }
        };

        let path = std::path::PathBuf::from(&self.share_form_path);
        if path.as_os_str().is_empty() {
            self.share_message = "请先选择文件或目录".to_string();
            return;
        }
        if !path.exists() {
            self.share_message = format!("路径不存在: {}", path.display());
            return;
        }

        let kind = match self.share_form_kind {
            0 => {
                // 文件下载
                if !path.is_file() {
                    self.share_message = "请选择文件（非目录）".to_string();
                    return;
                }
                let size = path.metadata().map(|m| m.len()).unwrap_or(0);
                crate::share::ShareKind::File {
                    path: path.clone(),
                    size,
                    hash: crate::sync_engine::compute_xxh3(&path)
                        .map(|h| format!("xxh3:{h:x}"))
                        .unwrap_or_default(),
                }
            }
            1 => {
                // 目录下载
                if !path.is_dir() {
                    self.share_message = "请选择目录（非文件）".to_string();
                    return;
                }
                let (file_count, total_size) = count_dir(&path);
                crate::share::ShareKind::Dir {
                    path: path.clone(),
                    file_count,
                    total_size,
                }
            }
            2 => {
                // 上传收件箱
                if !path.is_dir() {
                    self.share_message = "请选择目录作为上传收件箱".to_string();
                    return;
                }
                crate::share::ShareKind::Upload {
                    dir: path.clone(),
                    allow_overwrite: false,
                }
            }
            _ => {
                // 防御：异常的 share_form_kind 值（配置损坏等），不 panic
                self.share_message = "无效的分享类型".to_string();
                return;
            }
        };

        let max_downloads = if self.share_form_max_downloads.is_empty() {
            None
        } else {
            self.share_form_max_downloads.parse::<u64>().ok()
        };

        let password = if self.share_form_password.trim().is_empty() {
            None
        } else {
            Some(self.share_form_password.trim().to_string())
        };

        match mgr.create_share(
            kind,
            self.share_form_expire.to_datetime(),
            max_downloads,
            self.share_form_label.clone(),
            password,
            if self.share_form_custom_token.trim().is_empty() {
                None
            } else {
                Some(self.share_form_custom_token.trim())
            },
        ) {
            Ok(record) => {
                self.share_last_token = Some(record.token.clone());
                self.share_message = format!("分享已创建: {}", record.token);
                self.refresh_share_list();
                logger::push_log("INFO", &format!("创建分享: {}", record.token));
            }
            Err(e) => {
                self.share_message = format!("创建失败: {e}");
                logger::push_log("ERROR", &self.share_message.clone());
            }
        }
    }

    /// 删除分享
    fn delete_share(&mut self, token: String) {
        if let Some(mgr) = &self.share_manager {
            match mgr.delete(&token) {
                Ok(true) => {
                    self.share_message = format!("已删除: {}", token);
                    self.refresh_share_list();
                }
                Ok(false) => self.share_message = format!("不存在: {}", token),
                Err(e) => self.share_message = format!("删除失败: {e}"),
            }
        }
    }

    /// 切换分享启用状态
    fn toggle_share_enabled(&mut self, token: String, enabled: bool) {
        if let Some(mgr) = &self.share_manager {
            if let Err(e) = mgr.set_enabled(&token, enabled) {
                self.share_message = format!("切换失败: {e}");
            }
            self.refresh_share_list();
        }
    }

    /// 清除所有分享
    fn clear_all_shares(&mut self) {
        if let Some(mgr) = &self.share_manager {
            match mgr.clear_all() {
                Ok(n) => {
                    self.share_message = format!("已清除 {} 个分享", n);
                    self.share_last_token = None;
                    self.refresh_share_list();
                    logger::push_log("INFO", &format!("已清除所有分享记录 ({} 个)", n));
                }
                Err(e) => {
                    self.share_message = format!("清除失败: {e}");
                    logger::push_log("ERROR", &e.to_string());
                }
            }
        }
    }

    /// 打开编辑对话框，加载指定分享的当前属性到编辑表单
    fn open_edit_share(&mut self, token: String) {
        if let Some(record) = self
            .share_list_cache
            .iter()
            .find(|r| r.token == token)
            .cloned()
        {
            self.share_editing_token = Some(token);
            self.share_edit_label = record.label.clone();
            self.share_edit_enabled = record.enabled;
            self.share_edit_password.clear();
            self.share_edit_clear_pwd = false;
            self.share_edit_change_pwd = false;
            self.share_edit_expire = crate::share::store::ShareExpirePreset::Never;
            self.share_edit_change_expire = false;
            self.share_edit_max_dl = match record.max_downloads {
                Some(n) => n.to_string(),
                None => String::new(),
            };
            self.share_edit_change_max_dl = false;
            self.share_edit_new_path.clear();
            self.share_edit_kind = match record.kind {
                crate::share::ShareKind::File { .. } => 0,
                crate::share::ShareKind::Dir { .. } => 1,
                crate::share::ShareKind::Upload { .. } => 2,
            };
            self.share_edit_message.clear();
        }
    }

    /// 应用编辑表单的修改到分享记录
    fn apply_edit_share(&mut self) {
        let token = match self.share_editing_token.clone() {
            Some(t) => t,
            None => return,
        };
        let mgr = match self.share_manager.clone() {
            Some(m) => m,
            None => {
                self.share_edit_message = "分享服务未启动".to_string();
                return;
            }
        };

        let mut edit = crate::share::store::ShareEdit {
            label: Some(self.share_edit_label.clone()),
            enabled: Some(self.share_edit_enabled),
            ..Default::default()
        };

        if self.share_edit_change_pwd {
            if self.share_edit_clear_pwd {
                edit.password = Some(None);
            } else if !self.share_edit_password.trim().is_empty() {
                edit.password = Some(Some(self.share_edit_password.trim().to_string()));
            }
        }
        if self.share_edit_change_expire {
            edit.expires_at = Some(self.share_edit_expire.to_datetime());
        }
        if self.share_edit_change_max_dl {
            let v = if self.share_edit_max_dl.trim().is_empty() {
                None
            } else {
                self.share_edit_max_dl.trim().parse::<u64>().ok()
            };
            edit.max_downloads = Some(v);
        }
        if !self.share_edit_new_path.trim().is_empty() {
            let p = std::path::PathBuf::from(self.share_edit_new_path.trim());
            if !p.exists() {
                self.share_edit_message = format!("路径不存在: {}", p.display());
                return;
            }
            edit.new_path = Some(p);
        }

        match mgr.edit_share(&token, edit) {
            Ok(()) => {
                self.share_message = format!("已更新分享: {token}");
                self.share_editing_token = None;
                self.refresh_share_list();
                logger::push_log("INFO", &format!("更新分享: {token}"));
            }
            Err(e) => {
                self.share_edit_message = format!("更新失败: {e}");
                logger::push_log("ERROR", &self.share_edit_message.clone());
            }
        }
    }

    /// 重新选择分享指向的目标路径（文件/目录）
    fn pick_edit_path(&mut self) {
        let picked = match self.share_edit_kind {
            0 => rfd::FileDialog::new().pick_file(),
            1 | 2 => rfd::FileDialog::new().pick_folder(),
            _ => None,
        };
        if let Some(p) = picked {
            self.share_edit_new_path = p.display().to_string();
        }
    }

    /// 批量删除选中的分享
    fn batch_delete_shares(&mut self) {
        if self.share_selected_tokens.is_empty() {
            self.share_message = "请先选择要删除的分享".to_string();
            return;
        }
        if let Some(mgr) = &self.share_manager {
            let tokens: Vec<String> = self.share_selected_tokens.iter().cloned().collect();
            let n = mgr.batch_delete(&tokens);
            self.share_message = format!("已删除 {} 个分享", n);
            self.share_selected_tokens.clear();
            self.refresh_share_list();
            logger::push_log("INFO", &format!("批量删除 {} 个分享", n));
        }
    }

    /// 批量禁用选中的分享
    fn batch_disable_shares(&mut self) {
        if self.share_selected_tokens.is_empty() {
            self.share_message = "请先选择要禁用的分享".to_string();
            return;
        }
        if let Some(mgr) = &self.share_manager {
            let tokens: Vec<String> = self.share_selected_tokens.iter().cloned().collect();
            let n = mgr.batch_set_enabled(&tokens, false);
            self.share_message = format!("已禁用 {} 个分享", n);
            self.refresh_share_list();
            logger::push_log("INFO", &format!("批量禁用 {} 个分享", n));
        }
    }

    /// 批量启用选中的分享
    fn batch_enable_shares(&mut self) {
        if self.share_selected_tokens.is_empty() {
            self.share_message = "请先选择要启用的分享".to_string();
            return;
        }
        if let Some(mgr) = &self.share_manager {
            let tokens: Vec<String> = self.share_selected_tokens.iter().cloned().collect();
            let n = mgr.batch_set_enabled(&tokens, true);
            self.share_message = format!("已启用 {} 个分享", n);
            self.refresh_share_list();
            logger::push_log("INFO", &format!("批量启用 {} 个分享", n));
        }
    }

    /// 切换全选/取消全选
    fn toggle_select_all(&mut self) {
        if self.share_selected_tokens.len() == self.share_list_cache.len() {
            self.share_selected_tokens.clear();
        } else {
            self.share_selected_tokens = self.share_list_cache.iter().map(|r| r.token.clone()).collect();
        }
    }

    /// 生成完整 URL
    fn share_url(&self, token: &str, prefix: &str) -> String {
        let host = self
            .share_local_ips
            .get(self.share_selected_ip)
            .cloned()
            .unwrap_or_else(|| "127.0.0.1".to_string());
        format!("http://{}:{}/{}/{}", host, self.share_server_port, prefix, token)
    }

    /// 开始下载更新安装包
    fn start_update_download(&mut self, asset: crate::updater::DownloadAsset) {
        self.update_download_progress = Some((0, asset.size));
        self.update_download_path = None;
        self.update_download_error = None;
        self.update_download_rx = Some(crate::updater::spawn_download(asset));
    }

    /// 检查定时同步：如果启用且间隔已到，自动触发同步
    fn check_scheduled_sync(&mut self) {
        if !self.config.scheduled_sync_enabled || self.sync_running {
            return;
        }
        let interval = Duration::from_secs(self.config.scheduled_sync_interval_min * 60);
        let should_run = match self.last_scheduled_sync {
            None => true,
            Some(t) => t.elapsed() >= interval,
        };
        if should_run {
            let targets: Vec<String> = self.config.targets.clone();
            if !targets.is_empty() {
                logger::push_log("INFO", "定时同步触发");
                self.start_sync(targets);
                self.last_scheduled_sync = Some(Instant::now());
            }
        }
    }

    /// 拉取屏幕投屏事件（后台线程 → 主线程）
    ///
    /// 处理所有未决事件：
    /// - SendersUpdated：更新发现的发送方列表
    /// - ViewerConnected / ViewerDisconnected：更新观众列表
    /// - ConnectedToSender / Disconnected：更新连接状态
    /// - FrameReady：标记有新帧可拉取（实际拉取在渲染时进行）
    /// - ChatReceived：追加聊天消息（上限 MAX_CHAT_MESSAGES）
    /// - Stats：更新统计信息
    /// - Error：记录错误消息
    /// - PermissionDenied：标记权限缺失
    fn poll_screen_share_events(&mut self) {
        // 拉取设备列表更新（mDNS 发现线程）
        if let Some(rx) = &self.screen_device_rx {
            while let Ok(devices) = rx.try_recv() {
                self.screen_senders = devices;
            }
        }

        // 拉取投屏事件
        let events: Vec<crate::screen_share::ScreenShareEvent> = match &self.screen_event_rx {
            Some(rx) => {
                let mut v = Vec::new();
                while let Ok(ev) = rx.try_recv() {
                    v.push(ev);
                }
                v
            }
            None => return,
        };

        for ev in events {
            use crate::screen_share::ScreenShareEvent;
            match ev {
                ScreenShareEvent::SendersUpdated(list) => {
                    self.screen_senders = list;
                }
                ScreenShareEvent::ViewerConnected {
                    peer_id,
                    device_name,
                } => {
                    // 防御性上限：虽然发送方已限制 MAX_VIEWERS，
                    // 但重复事件或回调异常可能导致列表膨胀
                    if self.screen_viewers.len()
                        < crate::screen_share::MAX_VIEWERS
                    {
                        self.screen_viewers.push(crate::screen_share::ViewerInfo {
                            peer_id,
                            device_name,
                        });
                    }
                }
                ScreenShareEvent::ViewerDisconnected { peer_id } => {
                    self.screen_viewers.retain(|v| v.peer_id != peer_id);
                }
                ScreenShareEvent::ConnectedToSender { device_name } => {
                    self.screen_connected_sender = Some(device_name);
                }
                ScreenShareEvent::Disconnected => {
                    // 若从未连接成功就断开，说明连接被发送方立即拒绝，
                    // 显示错误提示而非静默回到 Idle（避免"闪退"体验）
                    if self.screen_connected_sender.is_none()
                        && self.screen_mode
                            == crate::screen_share::ScreenShareMode::Receiver
                    {
                        self.screen_error = Some(
                            "连接被发送方断开，请确认发送方投屏已正常启动".to_string(),
                        );
                    }
                    self.screen_connected_sender = None;
                    // 接收方模式下若 mDNS 浏览仍在运行，仅断开连接返回列表，
                    // 而非完全停止（返回 Idle），让用户可重新选择发送方。
                    if self.screen_mode
                        == crate::screen_share::ScreenShareMode::Receiver
                        && self.screen_discovery.is_some()
                    {
                        self.disconnect_screen_receiver();
                    } else {
                        self.stop_screen_share();
                    }
                }
                ScreenShareEvent::FrameReady { .. } => {
                    // 帧拉取在渲染时进行（screen_share_page::render）
                }
                ScreenShareEvent::ChatReceived(msg) => {
                    self.screen_chat_messages.push(msg);
                    if self.screen_chat_messages.len()
                        > crate::screen_share::MAX_CHAT_MESSAGES
                    {
                        let excess =
                            self.screen_chat_messages.len() - crate::screen_share::MAX_CHAT_MESSAGES;
                        self.screen_chat_messages.drain(0..excess);
                    }
                }
                ScreenShareEvent::Stats {
                    fps,
                    bitrate_kbps,
                    viewers,
                } => {
                    self.screen_stats = crate::screen_share::ScreenStats {
                        fps,
                        bitrate_kbps,
                        viewers,
                    };
                }
                ScreenShareEvent::Error(msg) => {
                    logger::push_log("ERROR", &format!("投屏错误: {msg}"));
                    self.screen_error = Some(msg);
                    // 统一清理投屏连接状态。
                    // 接收方模式下若 mDNS 浏览仍在运行，仅断开连接返回列表，
                    // 让用户可重新选择发送方；否则完全停止。
                    if self.screen_mode
                        == crate::screen_share::ScreenShareMode::Receiver
                        && self.screen_discovery.is_some()
                    {
                        self.disconnect_screen_receiver();
                    } else {
                        self.stop_screen_share();
                    }
                }
                ScreenShareEvent::PermissionDenied(kind) => {
                    self.screen_permission_denied = true;
                    self.screen_permission_kind = Some(kind);
                    let kind_name = match kind {
                        crate::screen_share::PermissionKind::ScreenRecording => "屏幕录制",
                        crate::screen_share::PermissionKind::Microphone => "麦克风",
                    };
                    logger::push_log(
                        "WARN",
                        &format!("macOS {}权限缺失，请在系统设置中授权", kind_name),
                    );
                    // 屏幕录制权限缺失：捕获线程已退出，必须停止投屏。
                    // 麦克风权限缺失：仅音频采集线程退出，屏幕捕获正常，不停止投屏。
                    if kind == crate::screen_share::PermissionKind::ScreenRecording {
                        self.stop_screen_share();
                    }
                }
            }
        }
    }

    /// 停止屏幕投屏：清理后台线程与相关状态
    fn stop_screen_share(&mut self) {
        if self.screen_handle.is_some() {
            logger::push_log("INFO", "停止屏幕投屏");
        }
        // drop 句柄会触发 oneshot 停止信号 + join
        self.screen_handle.take();
        self.screen_sender_control.take();
        self.screen_receiver_state.take();
        self.screen_discovery.take();
        self.screen_event_rx = None;
        self.screen_device_rx = None;
        self.screen_mode = crate::screen_share::ScreenShareMode::Idle;
        self.screen_viewers.clear();
        self.screen_connected_sender = None;
        self.screen_signal_port = 0;
        self.screen_started = false;
        self.screen_stats = crate::screen_share::ScreenStats::default();
        self.screen_texture = None;
        // 权限缺失标志保留：stop 由权限事件触发时，UI 仍需显示权限横幅引导用户授权
        // 保留聊天历史以便用户回顾
    }

    /// 断开接收方 WebRTC 连接，但保持 mDNS 浏览继续运行。
    ///
    /// 用于接收方已连接后点击"返回列表"：
    /// 仅清理 PeerConnection / runtime / 视频纹理，
    /// 保留 discovery 句柄与设备列表通道，用户可重新选择发送方连接。
    fn disconnect_screen_receiver(&mut self) {
        if self.screen_handle.is_some() {
            logger::push_log("INFO", "断开投屏接收方连接，返回发送方列表");
        }
        // 仅清理连接相关句柄，保留 discovery 浏览
        self.screen_handle.take();
        self.screen_receiver_state.take();
        self.screen_event_rx = None;
        self.screen_connected_sender = None;
        self.screen_stats = crate::screen_share::ScreenStats::default();
        self.screen_texture = None;
        // screen_mode 保持 Receiver，screen_discovery 与 screen_device_rx 保留
        // screen_senders 保留当前已发现的列表
    }

    /// 启动投屏发送方
    ///
    /// 创建事件通道与取消标志，调用 sender::start_sender 启动后台线程，
    /// 然后通过 discovery::register_sender 在 mDNS 上广播服务。
    fn start_screen_sender(&mut self) {
        let device_name = self.transfer_device_name.clone();
        let fps = self.screen_fps;
        let bitrate = self.screen_bitrate;
        let display_idx = self.screen_display_idx;

        // 事件通道：后台线程 → 主线程
        let (event_tx, event_rx) = crossbeam_channel::bounded::<crate::screen_share::ScreenShareEvent>(256);
        // 设备列表通道：mDNS 发现线程 → 主线程（发送方也注册，便于感知其他发送方）
        let (dev_tx, dev_rx) = crossbeam_channel::bounded::<Vec<crate::screen_share::ScreenSenderDevice>>(16);

        let cancel = SyncCancel::new();

        // 启动发送方后台线程
        match crate::screen_share::sender::start_sender(
            device_name.clone(),
            fps,
            bitrate,
            display_idx,
            cancel,
            event_tx,
        ) {
            Ok((port, handle, control)) => {
                self.screen_signal_port = port;

                // 注册 mDNS 服务（让接收方能发现本机）
                match crate::screen_share::discovery::register_sender(&device_name, port, dev_tx) {
                    Ok(discovery) => {
                        self.screen_discovery = Some(discovery);
                    }
                    Err(e) => {
                        logger::push_log("WARN", &format!("mDNS 注册失败（投屏仍可工作但无法自动发现）: {e}"));
                    }
                }

                self.screen_handle = Some(handle);
                self.screen_sender_control = Some(control);
                self.screen_event_rx = Some(event_rx);
                self.screen_device_rx = Some(dev_rx);
                self.screen_mode = crate::screen_share::ScreenShareMode::Sender;
                self.screen_viewers.clear();
                self.screen_error = None;
                self.screen_permission_denied = false;
                self.screen_permission_kind = None;
                self.screen_started = true;
                logger::push_log("INFO", &format!("投屏发送方已启动，信令端口 {port}"));
            }
            Err(e) => {
                // 区分权限缺失与其它错误：权限缺失走专门的权限横幅（带"重新检测"按钮）
                if matches!(
                    e,
                    crate::screen_share::error::ScreenShareError::PermissionDenied
                ) {
                    self.screen_permission_denied = true;
                    self.screen_permission_kind =
                        Some(crate::screen_share::PermissionKind::ScreenRecording);
                    logger::push_log(
                        "WARN",
                        "macOS 屏幕录制权限缺失，请在系统设置中授权",
                    );
                } else {
                    self.screen_error = Some(format!("启动投屏失败: {e}"));
                    logger::push_log("ERROR", &format!("启动投屏发送方失败: {e}"));
                }
            }
        }
    }

    /// 启动 mDNS 浏览（接收方模式，用于发现投屏发送方）
    fn start_screen_browse(&mut self) {
        let (dev_tx, dev_rx) = crossbeam_channel::bounded::<Vec<crate::screen_share::ScreenSenderDevice>>(16);
        match crate::screen_share::discovery::browse_senders(dev_tx) {
            Ok(discovery) => {
                self.screen_discovery = Some(discovery);
                self.screen_device_rx = Some(dev_rx);
                self.screen_senders.clear();
                self.screen_selected_sender = None;
                // 仅在浏览启动成功时进入 Receiver 模式
                self.screen_mode = crate::screen_share::ScreenShareMode::Receiver;
                logger::push_log("INFO", "开始浏览投屏发送方");
            }
            Err(e) => {
                self.screen_error = Some(format!("启动 mDNS 浏览失败: {e}"));
                logger::push_log("ERROR", &format!("启动 mDNS 浏览失败: {e}"));
                // 浏览失败时保持 Idle，不进入 Receiver 模式
            }
        }
    }

    /// 刷新投屏发送方列表：停止并重新启动 mDNS 浏览
    fn refresh_screen_browse(&mut self) {
        // 停止现有浏览
        self.screen_discovery.take();
        self.screen_device_rx = None;
        self.screen_senders.clear();
        self.screen_selected_sender = None;
        // 重新启动浏览
        self.start_screen_browse();
    }

    /// 启动投屏接收方：连接到选中的发送方
    fn start_screen_receiver(&mut self) {
        let sender_device = match self
            .screen_senders
            .get(self.screen_selected_sender.unwrap_or(usize::MAX))
        {
            Some(d) => d.clone(),
            None => {
                self.screen_error = Some("请先选择一个投屏发送方".to_string());
                return;
            }
        };

        let local_device_name = self.transfer_device_name.clone();
        let (event_tx, event_rx) = crossbeam_channel::bounded::<crate::screen_share::ScreenShareEvent>(256);
        let cancel = SyncCancel::new();

        match crate::screen_share::receiver::start_receiver(
            sender_device,
            local_device_name,
            cancel,
            event_tx,
        ) {
            Ok((handle, state)) => {
                self.screen_handle = Some(handle);
                self.screen_receiver_state = Some(state);
                self.screen_event_rx = Some(event_rx);
                self.screen_mode = crate::screen_share::ScreenShareMode::Receiver;
                self.screen_error = None;
                self.screen_permission_denied = false;
                self.screen_permission_kind = None;
                logger::push_log("INFO", "投屏接收方已启动");
            }
            Err(e) => {
                self.screen_error = Some(format!("连接投屏发送方失败: {e}"));
                logger::push_log("ERROR", &format!("启动投屏接收方失败: {e}"));
            }
        }
    }

    /// 发送聊天消息（发送方/接收方共用）
    ///
    /// 根据当前模式调用对应的发送 API。消息同时追加到本地聊天历史。
    fn send_screen_chat(&mut self) {
        let text = self.screen_chat_input.trim().to_string();
        if text.is_empty() {
            return;
        }
        let from = self.transfer_device_name.clone();
        let msg = crate::screen_share::ChatMessage::new(text, from);

        let sent_ok = match self.screen_mode {
            crate::screen_share::ScreenShareMode::Sender => {
                if let Some(ctrl) = &self.screen_sender_control {
                    match crate::screen_share::sender::send_chat(ctrl, msg) {
                        Ok(()) => true, // 成功：等 ChatReceived 回传，不本地 push
                        Err(e) => {
                            logger::push_log("WARN", &format!("发送聊天消息失败: {e}"));
                            false
                        }
                    }
                } else {
                    // 防御性检查：发送方控制句柄不存在（可能已断开）
                    logger::push_log("WARN", "发送方未连接，无法发送聊天消息");
                    false
                }
            }
            crate::screen_share::ScreenShareMode::Receiver => {
                if let Some(state) = &self.screen_receiver_state {
                    match crate::screen_share::receiver::send_chat(state, &msg) {
                        Ok(()) => {
                            // 接收方无回传机制，本地 push
                            self.screen_chat_messages.push(msg);
                            if self.screen_chat_messages.len()
                                > crate::screen_share::MAX_CHAT_MESSAGES
                            {
                                let excess = self.screen_chat_messages.len()
                                    - crate::screen_share::MAX_CHAT_MESSAGES;
                                self.screen_chat_messages.drain(0..excess);
                            }
                            true
                        }
                        Err(e) => {
                            logger::push_log("WARN", &format!("发送聊天消息失败: {e}"));
                            false
                        }
                    }
                } else {
                    // 防御性检查：接收方状态不存在，避免 runtime_handle 失效导致 spawn panic
                    logger::push_log("WARN", "接收方未连接，无法发送聊天消息");
                    false
                }
            }
            crate::screen_share::ScreenShareMode::Idle => {
                // Idle 模式下无法发送消息，返回 false 保留输入内容
                logger::push_log("WARN", "未处于投屏模式，无法发送聊天消息");
                false
            }
        };

        // 仅发送成功时清空输入框，失败时保留输入内容供用户重试
        if sent_ok {
            self.screen_chat_input.clear();
        }
    }
}

/// 递归统计目录下文件数和总大小
fn count_dir(path: &std::path::Path) -> (u64, u64) {
    let mut file_count = 0u64;
    let mut total_size = 0u64;
    for entry in walkdir::WalkDir::new(path).into_iter().filter_map(|e| e.ok()) {
        if entry.file_type().is_file() {
            file_count += 1;
            if let Ok(meta) = entry.metadata() {
                total_size += meta.len();
            }
        }
    }
    (file_count, total_size)
}

/// 启动 GUI 主窗口
pub fn run_gui() -> anyhow::Result<()> {
    let viewport = egui::ViewportBuilder::default()
        .with_inner_size(egui::vec2(1200.0, 800.0))
        .with_min_inner_size(egui::vec2(900.0, 640.0));
    let options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };
    eframe::run_native(
        "AutoSync",
        options,
        Box::new(|cc| Box::new(AutosyncApp::new(cc))),
    )
    .map_err(|e| anyhow::anyhow!("GUI 启动失败: {e}"))?;
    Ok(())
}

impl eframe::App for AutosyncApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        // 拉取日志、刷新卷、处理挂载事件、处理同步进度
        self.poll_logs();
        self.maybe_refresh_volumes();
        self.handle_mount_events();
        self.poll_sync_progress();
        self.poll_disk_check();
        self.poll_space_scan_progress();
        self.poll_space_move_progress();
        self.poll_transfer_progress();
        self.poll_update_check();
        self.poll_share_progress();
        self.poll_screen_share_events();
        self.check_scheduled_sync();

        // 键盘快捷键：Ctrl+1~8 切换页面
        let shortcuts = [
            (egui::Key::Num1, Tab::Overview),
            (egui::Key::Num2, Tab::Config),
            (egui::Key::Num3, Tab::Sync),
            (egui::Key::Num4, Tab::Transfer),
            (egui::Key::Num5, Tab::Share),
            (egui::Key::Num6, Tab::SpaceCleaner),
            (egui::Key::Num7, Tab::Logs),
            (egui::Key::Num8, Tab::ScreenShare),
        ];
        for (key, tab) in shortcuts {
            if ctx.input(|i| i.key_pressed(key)) && ctx.input(|i| i.modifiers.ctrl) {
                self.current_tab = tab;
            }
        }

        // 左侧栏：品牌区 + 导航 + 底部状态
        let sidebar_frame = egui::Frame {
            inner_margin: egui::Margin::symmetric(12.0, 16.0),
            fill: theme::SURFACE_SIDEBAR,
            stroke: egui::Stroke::new(1.0, theme::BORDER_SUBTLE),
            ..Default::default()
        };
        egui::SidePanel::left("sidebar")
            .resizable(false)
            .exact_width(180.0)
            .frame(sidebar_frame)
            .show(ctx, |ui| {
                // 品牌区：圆形 icon + 应用名 + 副标题
                ui.add_space(theme::SP_XS);
                ui.horizontal(|ui| {
                    let (rect, _) =
                        ui.allocate_exact_size(egui::vec2(36.0, 36.0), egui::Sense::hover());
                    let rounding = egui::Rounding::same(9.0);
                    ui.painter().rect_filled(rect, rounding, theme::PRIMARY);
                    let icon_galley = ui.painter().layout_no_wrap(
                        "⟳".to_string(),
                        egui::FontId::proportional(20.0),
                        egui::Color32::WHITE,
                    );
                    let icon_pos = egui::pos2(
                        rect.center().x - icon_galley.size().x / 2.0,
                        rect.center().y - icon_galley.size().y / 2.0,
                    );
                    ui.painter()
                        .add(egui::Shape::galley(icon_pos, icon_galley, egui::Color32::WHITE));
                    ui.add_space(theme::SP_SM);
                    ui.vertical(|ui| {
                        ui.label(
                            egui::RichText::new("AutoSync")
                                .strong()
                                .size(15.0)
                                .color(theme::TEXT_PRIMARY),
                        );
                        ui.colored_label(
                            theme::TEXT_MUTED,
                            egui::RichText::new("文件同步工具").size(10.0),
                        );
                    });
                });
                ui.add_space(theme::SP_LG);

                // 导航：垂直 Tab 按钮（icon + 文字 + 活动徽标）
                let tabs = [
                    (Tab::Overview, "▣", "概览", None),
                    (Tab::Config, "⚙", "配置", None),
                    (Tab::Sync, "⇄", "手动同步", if self.sync_running { Some(theme::PRIMARY) } else { None }),
                    (Tab::Transfer, "⇆", "网络传输", if self.transfer_sending || self.transfer_server_running { Some(theme::SUCCESS) } else { None }),
                    (Tab::Share, "◈", "链接分享", if self.share_server_running { Some(theme::SUCCESS) } else { None }),
                    (Tab::ScreenShare, "⤓", "屏幕投屏", if self.screen_mode != crate::screen_share::ScreenShareMode::Idle { Some(theme::PRIMARY) } else { None }),
                    (Tab::SpaceCleaner, "◷", "空间清理", if self.space_scan_running || self.space_move_running { Some(theme::WARN) } else { None }),
                    (Tab::Logs, "≡", "日志", if !self.log_buffer.is_empty() { Some(theme::ACCENT) } else { None }),
                ];
                for (tab, icon, label, badge_color) in tabs {
                    let clicked = ui_helpers::sidebar_tab_button_with_badge(
                        ui, self.current_tab == tab, icon, label, badge_color,
                    );
                    if clicked {
                        self.current_tab = tab;
                    }
                    ui.add_space(theme::SP_XS);
                }

                // 底部状态区：监听 / 同步进行中 / 定时同步
                ui.with_layout(egui::Layout::bottom_up(egui::Align::LEFT), |ui| {
                    if self.sync_running {
                        ui_helpers::status_pill(ui, "同步中", theme::PRIMARY);
                        ui.add_space(theme::SP_XS);
                    }
                    if self.config.scheduled_sync_enabled {
                        ui_helpers::status_pill(ui, "定时同步", theme::ACCENT);
                        ui.add_space(theme::SP_XS);
                    }
                    if self.watching {
                        ui_helpers::status_pill(ui, "监听中", theme::SUCCESS);
                        ui.add_space(theme::SP_XS);
                    }
                    if self.space_scan_running || self.space_move_running {
                        ui_helpers::status_pill(ui, "扫描中", theme::WARN);
                        ui.add_space(theme::SP_XS);
                    }
                    if self.transfer_sending {
                        ui_helpers::status_pill(ui, "发送中", theme::PRIMARY);
                        ui.add_space(theme::SP_XS);
                    }
                    if self.transfer_server_starting {
                        ui_helpers::status_pill(ui, "启动中...", theme::WARN);
                        ui.add_space(theme::SP_XS);
                    }
                    if self.transfer_server_running {
                        ui_helpers::status_pill(ui, "接收服务", theme::SUCCESS);
                        ui.add_space(theme::SP_XS);
                    }
                    if self.screen_mode == crate::screen_share::ScreenShareMode::Sender {
                        ui_helpers::status_pill(ui, "投屏中", theme::PRIMARY);
                        ui.add_space(theme::SP_XS);
                    } else if self.screen_mode == crate::screen_share::ScreenShareMode::Receiver {
                        ui_helpers::status_pill(ui, "接收投屏", theme::ACCENT);
                        ui.add_space(theme::SP_XS);
                    }
                    ui.separator();
                    ui.colored_label(
                        theme::TEXT_MUTED,
                        egui::RichText::new(format!("v{}", env!("CARGO_PKG_VERSION"))).size(10.0),
                    );
                });
            });

        // 内容区：根据当前 Tab 渲染对应页面，外层加 padding 让卡片不贴边。
        // 包一层垂直 ScrollArea：当页面内容超出窗口高度时自动出现滚动条，
        // auto_shrink([false,false]) 确保内容横向撑满、不收缩。
        egui::CentralPanel::default()
            .frame(egui::Frame {
                inner_margin: egui::Margin::symmetric(20.0, 16.0),
                fill: theme::SURFACE_BASE,
                ..Default::default()
            })
            .show(ctx, |ui| {
                egui::ScrollArea::vertical()
                    .auto_shrink([false, false])
                    .show(ui, |ui| match self.current_tab {
                        Tab::Overview => overview_page::render(ui, self),
                        Tab::Config => config_page::render(ui, self),
                        Tab::Sync => sync_page::render(ui, self),
                        Tab::Logs => logs_page::render(ui, self),
                        Tab::SpaceCleaner => space_cleaner_page::render(ui, self),
                        Tab::Transfer => transfer_page::render(ui, self),
                        Tab::Share => share_page::render(ui, self),
                        Tab::ScreenShare => screen_share_page::render(ui, self),
                    });
            });

        // 有后台任务时缩短重绘间隔，否则低频刷新卷列表。
        // 传输态（接收服务/发送中）用 250ms，避免 mDNS 高频事件导致主线程 busy loop；
        // 其他后台任务用 100ms 保证进度条流畅。
        let repaint_after = if self.transfer_sending || self.transfer_server_running || self.transfer_server_starting {
            Duration::from_millis(250)
        } else if self.sync_running
            || self.watching
            || self.space_scan_running
            || self.space_move_running
            || self.screen_mode != crate::screen_share::ScreenShareMode::Idle
        {
            Duration::from_millis(100)
        } else {
            Duration::from_secs(3)
        };
        ctx.request_repaint_after(repaint_after);
    }
}

/// 退出清理：确保后台服务器线程与投屏线程在应用关闭时优雅停止，
/// 避免端口占用与线程泄漏（R2）。
///
/// eframe 的 App trait 没有退出钩子，窗口关闭时直接 drop AutosyncApp。
/// 若不显式停止，ShareStopTx(oneshot::Sender) drop 不 send -> 分享 HTTP
/// 服务器线程永久阻塞在 stop_rx.await；传输服务器同理。
impl Drop for AutosyncApp {
    fn drop(&mut self) {
        // 停止投屏（drop ScreenShareHandle 触发 cancel + join）
        self.screen_handle.take();
        self.screen_sender_control.take();
        self.screen_receiver_state.take();
        self.screen_discovery.take();

        // 停止文件同步 / 空间扫描 / 移动任务（cancel 让后台线程尽快退出）
        if let Some(c) = &self.sync_cancel {
            c.cancel();
        }
        if let Some(c) = &self.space_scan_cancel {
            c.cancel();
        }
        if let Some(c) = &self.space_move_cancel {
            c.cancel();
        }
        if let Some(c) = &self.transfer_cancel {
            c.cancel();
        }

        // 停止分享 HTTP 服务器
        if let Some(tx) = self.share_server_stop.take() {
            let _ = tx.send(());
        }

        // 停止文件传输服务器
        if let Some(cancel) = &self.transfer_server_cancel {
            cancel.cancel();
        }
        if let Some(mut h) = self.transfer_server_stop.take() {
            h.stop();
        }
        if let Some(mut h) = self.transfer_iroh_handle.take() {
            h.stop();
        }

        logger::push_log("INFO", "AutoSync 应用退出，后台服务已停止");
    }
}
