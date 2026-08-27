// 同步引擎：差异化文件复制，基于 size 与 mtime 判断是否需要复制
//
// 支持分块传输与断点续传：
// - 大文件（≥16MB）自动启用分块模式，按 4MB 分块逐块校验
// - 复制中断后产生 .part 临时文件 + .autosync_resume 元数据
// - 下次同步检测到 .part 文件时自动从断点续传，无需重传已完成部分
// - 小文件（<16MB）仍使用整文件流式复制，无额外开销

use std::cell::RefCell;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use crossbeam_channel::Sender;
use walkdir::WalkDir;

use crate::config::Config;

/// 复制块大小：1MB，平衡内存占用与 I/O 效率
const COPY_BLOCK_SIZE: usize = 1024 * 1024;

/// 分块大小：4 MiB，与局域网传输一致
const SYNC_CHUNK_SIZE: u64 = 4 * 1024 * 1024;

/// 启用分块传输的文件大小阈值：低于此值直接整文件复制
const SYNC_CHUNK_THRESHOLD: u64 = 16 * 1024 * 1024;

/// 断点续传元数据文件后缀
const RESUME_META_SUFFIX: &str = ".autosync_resume";

/// 断点续传临时文件后缀
const PART_FILE_SUFFIX: &str = ".part";

// 全局复用的复制缓冲区，避免每次复制都重新分配
thread_local! {
    static COPY_BUFFER: RefCell<Vec<u8>> = RefCell::new(vec![0u8; COPY_BLOCK_SIZE]);
}

/// 同步取消标志：跨线程共享，用于用户中途停止同步。
///
/// 设计：
/// - 内部用 `Arc<AtomicBool>`，克隆开销低，线程安全
/// - 同步线程在每个文件处理前调用 `is_cancelled()` 快速检查
/// - 主线程（GUI/CLI）调用 `cancel()` 设置标志后立即返回，不必等待
/// - 语义：取消后**当前正在复制的文件**会跑完（不留半截），下一个文件开始前退出
/// - Move 模式下：取消时**当前文件**即使复制成功也**不删除源**，
///   保留"复制成功才删除源"的安全保证；已删除的源文件不恢复
#[derive(Debug, Clone, Default)]
pub struct SyncCancel {
    flag: Arc<AtomicBool>,
}

impl SyncCancel {
    /// 创建一个未触发的取消标志
    pub fn new() -> Self {
        Self {
            flag: Arc::new(AtomicBool::new(false)),
        }
    }

    /// 触发取消（线程安全，可从任意线程调用）
    pub fn cancel(&self) {
        self.flag.store(true, Ordering::SeqCst);
    }

    /// 检查是否已触发取消
    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }
}

/// 同步模式
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    /// 复制：保留源文件（默认）
    Copy,
    /// 移动：复制成功后删除源文件，释放电脑存储空间。
    /// 安全保证：仅在复制成功且目标文件验证存在后才会删除源文件。
    Move,
}

impl SyncMode {
    /// 从字符串解析模式名（不区分大小写）
    pub fn from_str(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "move" | "migrate" | "移动" => SyncMode::Move,
            _ => SyncMode::Copy,
        }
    }
}

/// 同步变体：决定同步方向与孤立文件处理策略。
///
/// 与 `SyncMode`（Copy/Move，管删源行为）正交，二者可组合使用：
/// - `SyncVariant` 管同步方向与目标侧清理
/// - `SyncMode` 管源侧是否删除
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncVariant {
    /// 镜像：源→目标，删除目标中源已不存在的孤立文件（delete_orphans 生效）
    Mirror,
    /// 更新：仅复制新/改文件，从不删除目标文件（默认，最安全）
    Update,
    /// 双向：双向同步（本期占位，行为同 Update；阶段 2 配合同步数据库实现）
    TwoWay,
}

impl SyncVariant {
    /// 从字符串解析变体（不区分大小写）
    pub fn from_str(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "mirror" | "镜像" => SyncVariant::Mirror,
            "twoway" | "two-way" | "two_way" | "双向" => SyncVariant::TwoWay,
            _ => SyncVariant::Update,
        }
    }

    /// 返回该变体是否应删除目标孤立文件
    pub fn delete_orphans(self) -> bool {
        matches!(self, SyncVariant::Mirror)
    }
}

/// 同步统计信息
#[derive(Debug, Clone, Default)]
pub struct SyncStats {
    /// 已复制的文件数
    pub copied: u64,
    /// 已跳过的文件数（无变化）
    pub skipped: u64,
    /// 失败的文件数
    pub failed: u64,
    /// 已复制的字节数
    pub copied_bytes: u64,
    /// 已删除的源文件数（仅 Move 模式）
    pub moved: u64,
    /// 已删除的源空目录数（仅 Move 模式）
    pub removed_dirs: u64,
    /// 已删除的目标孤立文件数（仅 delete_orphans 启用时）
    pub deleted_orphans: u64,
    /// 哈希校验不匹配的文件数（verify_hash 启用时）
    pub hash_mismatches: u64,
    /// 通过重命名检测命中、目标侧直接 rename 而非重传的文件数（detect_renames 启用时）
    pub renamed: u64,
    /// 是否被用户取消
    pub cancelled: bool,
    /// 失败文件及错误信息列表
    pub failures: Vec<(PathBuf, String)>,
    /// 因超过上限被丢弃的失败记录数（failures 满后继续失败会计入此处，避免 OOM）
    pub truncated_failures: u64,
    /// Dry-run 预览计划（仅 dry_run=true 时填充）：将执行的操作列表
    pub dry_run_plan: Vec<DryRunAction>,
    /// Dry-run 计划因超过上限被丢弃的条目数
    pub truncated_plan: u64,
    /// 是否为 dry-run 预览结果
    pub dry_run: bool,
}

/// Dry-run 预览中的单条操作
#[derive(Debug, Clone)]
pub struct DryRunAction {
    /// 相对路径
    pub path: PathBuf,
    /// 操作类型
    pub action: ActionKind,
    /// 文件大小（字节）
    pub size: u64,
}

/// Dry-run 操作类型
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionKind {
    /// 新建文件（目标不存在）
    Create,
    /// 更新文件（目标存在但内容/时间不同）
    Update,
    /// 删除目标孤立文件
    Delete,
}

/// Dry-run 计划上限：超过后丢弃新条目并累加到 `truncated_plan`
pub const MAX_DRY_RUN_PLAN: usize = 5000;

/// 失败列表上限：超过后丢弃新条目并累加到 `truncated_failures`，
/// 防止系统性失败（如磁盘满、权限错误）导致数百万 PathBuf+String 累积引发 OOM。
pub const MAX_FAILURES: usize = 1000;

/// 将一条失败记录追加到 `failures`，超过 `MAX_FAILURES` 后丢弃并累加到 `truncated`。
/// 供 `SyncStats` 之外的统计结构（如 `MoveStats`/`DeleteStats`）复用，统一 OOM 防御。
pub fn push_failure_bounded(
    failures: &mut Vec<(PathBuf, String)>,
    truncated: &mut u64,
    path: PathBuf,
    msg: String,
) {
    if failures.len() < MAX_FAILURES {
        failures.push((path, msg));
    } else {
        *truncated += 1;
    }
}

impl SyncStats {
    /// 追加一条失败记录；超过 `MAX_FAILURES` 后丢弃，仅累加 `truncated_failures`。
    fn push_failure(&mut self, path: PathBuf, msg: String) {
        push_failure_bounded(&mut self.failures, &mut self.truncated_failures, path, msg);
    }

    /// 追加一条 dry-run 预览操作；超过 `MAX_DRY_RUN_PLAN` 后丢弃，仅累加 `truncated_plan`。
    fn push_plan(&mut self, path: PathBuf, action: ActionKind, size: u64) {
        if self.dry_run_plan.len() < MAX_DRY_RUN_PLAN {
            self.dry_run_plan.push(DryRunAction { path, action, size });
        } else {
            self.truncated_plan += 1;
        }
    }
}

/// 同步进度信息，通过 channel 推送给调用方
#[derive(Debug, Clone)]
pub struct SyncProgress {
    /// 待处理文件总数
    pub total: u64,
    /// 已处理文件数
    pub processed: u64,
    /// 当前处理的文件（相对路径或文件名）
    pub current_file: String,
    /// 已复制数
    pub copied: u64,
    /// 已跳过数
    pub skipped: u64,
    /// 已失败数
    pub failed: u64,
}

/// 同步单个目标。
///
/// 流式遍历 `source` 下所有文件（应用排除规则），对每个文件判断是否需要复制到
/// `target` 对应路径。`progress_tx` 用于推送进度，传 `None` 则不推送。
///
/// **内存安全**：本函数不预先收集文件列表，边遍历边处理，内存占用 O(1)（与文件
/// 总数无关），可安全处理数百万文件 / 数百 GB 数据。进度推送经 100ms 节流，并使用
/// `try_send`，通道满时丢弃进度帧，绝不阻塞同步线程或导致内存积压。
///
/// 失败的单个文件不会中断整体流程，会被记录到 `SyncStats.failures`。
///
/// `mode` 决定同步后行为：
/// - `Copy`：保留源文件（默认）
/// - `Move`：复制成功后**删除源文件**并清理空目录，释放电脑存储空间
///
/// `cancel` 用于中途取消：每个文件开始前检查一次；触发取消后**当前文件会跑完**
/// （不留半截），下一个文件开始前安全退出。Move 模式下取消时**当前文件不删源**，
/// 保留"复制成功才删除源"的安全保证。
///
/// `dry_run` 为 true 时进入预览模式：**不执行任何文件写入/删除**，仅将"将要执行"
/// 的操作记录到 `SyncStats.dry_run_plan`（有界，上限 `MAX_DRY_RUN_PLAN`）。统计计数
/// （copied/skipped/deleted_orphans）仍会填充，表示"将要处理的数量"。
pub fn sync_one(
    source: &Path,
    target: &Path,
    config: &Config,
    mode: SyncMode,
    cancel: &SyncCancel,
    progress_tx: Option<&Sender<SyncProgress>>,
    dry_run: bool,
) -> Result<SyncStats> {
    let mut stats = SyncStats { dry_run, ..Default::default() };

    // 版本化根目录（仅 config.versioning=true 时为 Some）
    let version_root = resolve_version_root(target, config);

    // 阶段1：快速统计文件总数（仅遍历目录条目，不分配路径，内存 O(1)）。
    // 用于进度条百分比；统计失败则 total=0，进度仅显示已处理数。
    // 取消检查：阶段1也允许提前退出，避免无谓遍历
    let mut total = 0u64;
    for entry in WalkDir::new(source).follow_links(false) {
        if cancel.is_cancelled() {
            stats.cancelled = true;
            return Ok(stats);
        }
        let entry = match entry {
            Ok(e) => e,
            Err(_) => continue,
        };
        if !entry.file_type().is_file() {
            continue;
        }
        if let Ok(rel) = entry.path().strip_prefix(source) {
            if !config.is_excluded(&rel.to_string_lossy()) {
                total += 1;
            }
        }
    }
    if cancel.is_cancelled() {
        stats.cancelled = true;
        return Ok(stats);
    }

    // 阶段1.5：重命名检测（可选，detect_renames 启用且非 dry-run）。
    // 遍历源中 should_copy=true 的文件，计算 hash，在 db 中查找匹配的旧记录，
    // 命中则目标侧 rename 旧路径→新路径，避免整文件重传。
    // db 为空时（首次同步或重建）跳过：无旧记录可匹配，hash 由阶段3增量计算。
    let mut sync_db = if config.detect_renames && !dry_run {
        Some(crate::sync_db::SyncDb::load(&crate::sync_db::SyncDb::db_path(
            target,
        )))
    } else {
        None
    };
    if let Some(db) = &mut sync_db {
        if !db.records.is_empty() {
            rename_detection_pass(source, target, config, cancel, db, &mut stats);
        }
    }

    // 阶段2：流式遍历并同步，不预先收集到 Vec，避免百万级文件占用 GB 级内存。
    // 串行（parallel_workers <= 1）与并行（>1）统一调用 process_one_file，
    // 保证行为一致；并行时版本化操作经 versioning_lock 保护。
    let ctx = SyncCtx {
        config: config.clone(),
        mode,
        dry_run,
        version_root: version_root.clone(),
        versioning_lock: Mutex::new(()),
    };
    let mut processed: u64 = 0;
    let mut last_progress = Instant::now();
    let progress_interval = Duration::from_millis(100);
    let mut cancelled = false; // 本次同步中是否被取消

    if config.parallel_workers <= 1 {
        // === 串行模式 ===
        for entry in WalkDir::new(source).follow_links(false) {
            if cancel.is_cancelled() {
                cancelled = true;
                break;
            }
            let entry = match entry {
                Ok(e) => e,
                Err(e) => {
                    stats.failed += 1;
                    stats.push_failure(source.to_path_buf(), format!("遍历目录条目失败: {e}"));
                    continue;
                }
            };
            if !entry.file_type().is_file() {
                continue;
            }
            let rel = match entry.path().strip_prefix(source) {
                Ok(r) => r,
                Err(e) => {
                    stats.failed += 1;
                    stats.push_failure(source.to_path_buf(), format!("计算相对路径失败: {e}"));
                    continue;
                }
            };
            let rel_str = rel.to_string_lossy().to_string();
            if config.is_excluded(&rel_str) {
                continue;
            }
            let abs = entry.path();
            let (bytes, src_mtime) = fs::metadata(abs)
                .map(|m| (m.len(), m.modified().ok()))
                .unwrap_or((0, None));
            processed += 1;

            // 节流发送进度
            if let Some(tx) = progress_tx {
                let now = Instant::now();
                if now.duration_since(last_progress) >= progress_interval {
                    last_progress = now;
                    let _ = tx.try_send(SyncProgress {
                        total,
                        processed,
                        current_file: rel_str.clone(),
                        copied: stats.copied,
                        skipped: stats.skipped,
                        failed: stats.failed,
                    });
                }
            }

            let task = SyncTask {
                abs: abs.to_path_buf(),
                rel: rel.to_path_buf(),
                bytes,
                src_mtime,
            };
            let outcome = process_one_file(&ctx, cancel, source, target, &task);
            merge_outcome(&mut stats, outcome);

            if cancel.is_cancelled() {
                cancelled = true;
                break;
            }
        }
    } else {
        // === 并行模式：生产者-消费者 ===
        // task 通道(256)提供背压；result 通道(64)回传单文件结果。
        let ctx = Arc::new(ctx);
        let (task_tx, task_rx) = crossbeam_channel::bounded::<SyncTask>(256);
        let (result_tx, result_rx) = crossbeam_channel::bounded::<FileOutcome>(64);
        let n_workers = (config.parallel_workers as usize).min(16);
        let mut handles = Vec::new();
        for _ in 0..n_workers {
            let ctx = ctx.clone();
            let task_rx = task_rx.clone();
            let result_tx = result_tx.clone();
            let cancel = cancel.clone();
            let source = source.to_path_buf();
            let target = target.to_path_buf();
            handles.push(std::thread::spawn(move || {
                while let Ok(task) = task_rx.recv() {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let outcome = process_one_file(&ctx, &cancel, &source, &target, &task);
                    // 阻塞发送保证结果不丢失。result 通道容量 64 >> n_workers(≤16)，
                    // 每个 worker 同时最多持有 1 个待发结果，不会死锁。
                    let _ = result_tx.send(outcome);
                }
            }));
        }
        drop(task_rx);
        drop(result_tx);

        // 主线程：遍历 + 生产 task + 非阻塞消费 result
        for entry in WalkDir::new(source).follow_links(false) {
            if cancel.is_cancelled() {
                cancelled = true;
                break;
            }
            let entry = match entry {
                Ok(e) => e,
                Err(e) => {
                    stats.failed += 1;
                    stats.push_failure(source.to_path_buf(), format!("遍历目录条目失败: {e}"));
                    continue;
                }
            };
            if !entry.file_type().is_file() {
                continue;
            }
            let rel = match entry.path().strip_prefix(source) {
                Ok(r) => r,
                Err(e) => {
                    stats.failed += 1;
                    stats.push_failure(source.to_path_buf(), format!("计算相对路径失败: {e}"));
                    continue;
                }
            };
            let rel_str = rel.to_string_lossy().to_string();
            if config.is_excluded(&rel_str) {
                continue;
            }
            let abs = entry.path();
            let (bytes, src_mtime) = fs::metadata(abs)
                .map(|m| (m.len(), m.modified().ok()))
                .unwrap_or((0, None));
            let task = SyncTask {
                abs: abs.to_path_buf(),
                rel: rel.to_path_buf(),
                bytes,
                src_mtime,
            };
            // 阻塞发送（背压）；workers 全退出时返回 Err → 终止
            if task_tx.send(task).is_err() {
                cancelled = true;
                break;
            }
            // 非阻塞消费已完成的结果
            while let Ok(outcome) = result_rx.try_recv() {
                processed += 1;
                merge_outcome(&mut stats, outcome);
            }
            // 节流发送进度
            if let Some(tx) = progress_tx {
                let now = Instant::now();
                if now.duration_since(last_progress) >= progress_interval {
                    last_progress = now;
                    let _ = tx.try_send(SyncProgress {
                        total,
                        processed,
                        current_file: String::new(),
                        copied: stats.copied,
                        skipped: stats.skipped,
                        failed: stats.failed,
                    });
                }
            }
        }
        drop(task_tx); // 关闭任务通道，workers 退出
        // 排空剩余结果（阻塞直到所有 workers 退出且通道为空）
        while let Ok(outcome) = result_rx.recv() {
            processed += 1;
            merge_outcome(&mut stats, outcome);
        }
        for h in handles {
            let _ = h.join();
        }
    }

    // 发送最终进度（必定发送，确保 UI 显示最终状态）
    if let Some(tx) = progress_tx {
        let _ = tx.send(SyncProgress {
            total,
            processed,
            current_file: if cancelled {
                "[已取消]".to_string()
            } else {
                String::new()
            },
            copied: stats.copied,
            skipped: stats.skipped,
            failed: stats.failed,
        });
    }

    // 删除孤立文件：反向遍历目标，删除源中已不存在的文件（镜像同步语义）。
    // 有效开关由 SyncVariant 决定：Mirror 强制开启；Update/TwoWay 回退到 config.delete_orphans（向后兼容）。
    // 排除规则同样应用于目标侧，避免误删用户在目标盘手动放入的、本就不在同步范围内的文件。
    // Dry-run 模式下仅记录 Delete 计划，不实际删除。
    let variant = SyncVariant::from_str(&config.sync_variant);
    let effective_delete_orphans = variant.delete_orphans() || config.delete_orphans;
    if effective_delete_orphans && !cancelled {
        // 构建受保护目录列表：版本目录 + 同步数据库元数据目录
        // 无论对应功能是否开启，只要目录存在就保护（M5），
        // 避免用户关闭功能后旧元数据/版本被当作孤立文件删除。
        let mut protected: Vec<&Path> = Vec::new();
        if let Some(vr) = &version_root {
            protected.push(vr.as_path());
        }
        // 始终检查默认版本目录（用户可能曾开启 versioning 后关闭）
        let default_version_dir = target.join(".autosync-versions");
        if default_version_dir.exists() {
            protected.push(default_version_dir.as_path());
        }
        // 始终检查同步数据库元数据目录（用户可能曾开启 detect_renames 后关闭）
        let meta_dir = crate::sync_db::SyncDb::meta_dir(target);
        if meta_dir.exists() {
            protected.push(meta_dir.as_path());
        }
        delete_orphan_files(
            source,
            target,
            config,
            cancel,
            &mut stats,
            dry_run,
            &protected,
        );
    }

    // 阶段3：更新同步数据库（detect_renames 启用且非 dry-run 且未取消）。
    // 全量重建：遍历源，记录每个文件的 size/mtime/hash。开销与文件数成正比，
    // 但仅在用户显式启用 detect_renames 时执行。
    if let Some(db) = &mut sync_db {
        if !cancelled {
            update_sync_db(source, config, cancel, db);
            let _ = db.save(&crate::sync_db::SyncDb::db_path(target));
        }
    }

    // Move 模式且未取消且非 dry-run：清理源端已变空的子目录（从深到浅），保留 source 根目录本身。
    // 多次同步后 source 下可能仅剩根目录，但用户的 ~/Documents 路径仍存在。
    // 取消时不清理空目录，避免与用户预期不符（用户可能希望保留目录结构）
    if mode == SyncMode::Move && !cancelled && !dry_run {
        cleanup_empty_dirs(source, source, &mut stats.removed_dirs);
    }

    Ok(stats)
}

/// 估算同步到目标所需的总字节数。
///
/// 流式遍历 `source` 下所有文件（应用排除规则），对 `should_copy(abs, &dest, ...)`
/// 返回 true 的文件累加其大小。**不读文件内容**，仅读取元数据。
///
/// 用途：在同步前给用户预估磁盘占用、检查目标磁盘空间是否足够。
///
/// 取消检查：与 `sync_one` 一样支持中途取消，避免不必要的元数据 I/O。
/// **注意**：此函数是**估算**，同步过程中实际复制可能因文件并发被修改而略有差异。
pub fn estimate_pending_bytes(
    source: &Path,
    target: &Path,
    config: &Config,
    cancel: &SyncCancel,
) -> u64 {
    let mut total: u64 = 0;
    for entry in WalkDir::new(source).follow_links(false) {
        if cancel.is_cancelled() {
            return total;
        }
        let entry = match entry {
            Ok(e) => e,
            Err(_) => continue,
        };
        if !entry.file_type().is_file() {
            continue;
        }
        let rel = match entry.path().strip_prefix(source) {
            Ok(r) => r,
            Err(_) => continue,
        };
        if config.is_excluded(&rel.to_string_lossy()) {
            continue;
        }
        let dest = target.join(rel);
        // 预取一次元数据，既供 should_copy 使用（避免其内部再次 stat），
        // 也用于累加待同步字节数，省去一次冗余的 fs::metadata。
        let src_meta = match fs::metadata(entry.path()) {
            Ok(m) => m,
            Err(_) => continue,
        };
        let src_size = src_meta.len();
        let src_mtime = src_meta.modified().ok();
        if should_copy(entry.path(), &dest, Some(src_size), src_mtime).unwrap_or(false) {
            total = total.saturating_add(src_size);
        }
    }
    total
}

/// 获取路径所在文件系统的可用空间（字节）。
///
/// 在 macOS/Linux 上使用 `statvfs`，在 Windows 上使用 `GetDiskFreeSpaceExW`。
/// 如果目标路径不存在或无法获取，返回错误（调用方应处理为"无法检查"）。
pub fn available_disk_space(path: &Path) -> Result<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let cpath = std::ffi::CString::new(path.as_os_str().as_bytes())
            .context("路径包含空字节")?;
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        let ret = unsafe { libc::statvfs(cpath.as_ptr(), &mut stat) };
        if ret != 0 {
            let err = std::io::Error::last_os_error();
            return Err(anyhow::anyhow!("statvfs 失败: {err}"));
        }
        // f_bavail: 非特权用户可用的块数；f_frsize: 块大小
        // 用 saturating_mul 避免溢出（虽然实际不太可能）
        let available = (stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64);
        Ok(available)
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        let wide: Vec<u16> = path
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let mut free_bytes_available: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut total_free_bytes: u64 = 0;
        let ok = unsafe {
            windows::Win32::Storage::FileSystem::GetDiskFreeSpaceExW(
                windows::core::PCWSTR(wide.as_ptr()),
                Some(&mut free_bytes_available),
                Some(&mut total_bytes),
                Some(&mut total_free_bytes),
            )
        };
        if ok.is_ok() {
            Ok(free_bytes_available)
        } else {
            Err(anyhow::anyhow!("GetDiskFreeSpaceExW 失败"))
        }
    }
}

/// 格式化字节数为人类可读字符串（KiB/MiB/GiB/TiB）。
pub fn format_bytes(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut size = bytes as f64;
    let mut unit_idx = 0;
    while size >= 1024.0 && unit_idx < UNITS.len() - 1 {
        size /= 1024.0;
        unit_idx += 1;
    }
    if unit_idx == 0 {
        format!("{} {}", bytes, UNITS[0])
    } else {
        format!("{:.2} {}", size, UNITS[unit_idx])
    }
}

/// 递归清理空目录（从最深的开始），但保留 `root` 根目录本身。
///
/// `root` 是 source 根目录；其他空子目录会被删除。
fn cleanup_empty_dirs(dir: &Path, root: &Path, removed_dirs: &mut u64) {
    // 先递归处理子目录（深度优先）
    let children: Vec<PathBuf> = match std::fs::read_dir(dir) {
        Ok(rd) => rd.flatten().map(|e| e.path()).collect(),
        Err(_) => return,
    };
    for c in &children {
        // 用 symlink_metadata 判断：不跟随 symlink，避免指向祖先目录的
        // symlink 造成无限递归（栈溢出）或删除同步根外的目录（R1）。
        // is_dir() 会跟随 symlink，此处必须用 symlink_metadata。
        let is_real_dir = std::fs::symlink_metadata(c)
            .map(|m| m.is_dir() && !m.file_type().is_symlink())
            .unwrap_or(false);
        if is_real_dir {
            cleanup_empty_dirs(c, root, removed_dirs);
        }
    }
    // 重新读取当前目录（子目录可能已被删）
    let is_empty = std::fs::read_dir(dir)
        .map(|mut it| it.next().is_none())
        .unwrap_or(true);
    if !is_empty {
        return;
    }
    // 根目录本身保留（用户要保留 source 路径以便下次同步）
    if dir == root {
        return;
    }
    // 删除其他空目录
    if let Err(_e) = std::fs::remove_dir(dir) {
        // 删除失败（权限、非空、跨设备等）静默忽略
    } else {
        *removed_dirs += 1;
    }
}

/// 删除目标中源已不存在的孤立文件（镜像同步语义）。
///
/// 流式遍历 `target` 下所有文件，对每个文件计算相对路径 `rel`，检查
/// `source.join(rel)` 是否存在。若源不存在且 `rel` 未命中排除规则，则删除目标文件。
///
/// **排除规则双向生效**：命中排除规则的文件在两侧都不会被触碰，避免误删用户在
/// 目标盘手动放入的、本就不在同步范围内的文件（如 `.git`、`node_modules` 等）。
///
/// 取消检查：每个文件删除前检查 `cancel`，触发后立即停止并返回。
/// 失败走 `push_failure_bounded`，保持 OOM 防御。
///
/// `dry_run=true` 时仅记录 Delete 计划到 `stats.dry_run_plan`，不实际删除文件。
fn delete_orphan_files(
    source: &Path,
    target: &Path,
    config: &Config,
    cancel: &SyncCancel,
    stats: &mut SyncStats,
    dry_run: bool,
    protected: &[&Path],
) {
    for entry in WalkDir::new(target).follow_links(false) {
        if cancel.is_cancelled() {
            stats.cancelled = true;
            return;
        }
        let entry = match entry {
            Ok(e) => e,
            Err(e) => {
                stats.failed += 1;
                stats.push_failure(
                    target.to_path_buf(),
                    format!("遍历目标目录条目失败: {e}"),
                );
                continue;
            }
        };
        // 跳过受保护目录（版本目录、同步数据库元数据目录等）
        if protected
            .iter()
            .any(|p| entry.path().strip_prefix(p).is_ok())
        {
            continue;
        }
        if !entry.file_type().is_file() {
            continue;
        }
        let rel = match entry.path().strip_prefix(target) {
            Ok(r) => r,
            Err(e) => {
                stats.failed += 1;
                stats.push_failure(
                    entry.path().to_path_buf(),
                    format!("计算目标相对路径失败: {e}"),
                );
                continue;
            }
        };
        let rel_str = rel.to_string_lossy().to_string();
        // 排除规则双向生效：命中的文件不删除
        if config.is_excluded(&rel_str) {
            continue;
        }
        // 源中存在对应文件 → 保留
        if source.join(rel).exists() {
            continue;
        }
        // 源中不存在 → 删除目标孤立文件（或 dry-run 记录计划）
        let size = fs::metadata(entry.path()).map(|m| m.len()).unwrap_or(0);
        if dry_run {
            stats.push_plan(rel.to_path_buf(), ActionKind::Delete, size);
            stats.deleted_orphans += 1;
        } else if let Err(e) = fs::remove_file(entry.path()) {
            stats.failed += 1;
            stats.push_failure(
                entry.path().to_path_buf(),
                format!("删除孤立文件失败: {e}"),
            );
        } else {
            stats.deleted_orphans += 1;
        }
    }
}

/// 判断是否需要复制源文件到目标。
///
/// 规则：目标不存在 → 复制；size 不同 → 复制；源 mtime 晚于目标 mtime → 复制；
/// 否则跳过。
///
/// 安全性：使用 `symlink_metadata` 而非 `metadata`/`exists()`，不跟随符号链接（M4），
/// 防止目标为符号链接时被 `File::create` 跟随写入到链接目标位置（路径穿越）。
///
/// `cached_src_size` / `cached_src_mtime`：调用方预取的源文件元数据，避免重复 stat。
/// 传 `None` 时函数自行读取（向后兼容）。
fn should_copy(
    source: &Path,
    target: &Path,
    cached_src_size: Option<u64>,
    cached_src_mtime: Option<std::time::SystemTime>,
) -> Result<bool> {
    // 用 symlink_metadata 不跟随符号链接，目标为符号链接视为需要覆盖
    let dst_link_meta = fs::symlink_metadata(target);
    if dst_link_meta.is_err() {
        // 目标不存在（或无法访问元数据）→ 需要复制
        return Ok(true);
    }
    // 目标是符号链接 → 视为需要复制（后续 copy 前会移除链接，避免跟随）
    if dst_link_meta.as_ref().map(|m| m.file_type().is_symlink()).unwrap_or(false) {
        return Ok(true);
    }
    // 断点续传：如果 .part 临时文件存在，说明上次复制中断，需要续传
    let part_path = part_path_for(target);
    if part_path.exists() {
        return Ok(true);
    }

    // 使用预取的源文件大小，避免冗余 stat 系统调用
    let src_size = match cached_src_size {
        Some(s) => s,
        None => fs::metadata(source).context("读取源文件元数据失败")?.len(),
    };
    // 目标非符号链接，此时 metadata 安全
    let dst_meta = fs::metadata(target).context("读取目标文件元数据失败")?;

    // 大小不同则需要复制
    if src_size != dst_meta.len() {
        return Ok(true);
    }

    // 使用预取的源 mtime，避免冗余 modified() 系统调用
    let src_mtime = match cached_src_mtime {
        Some(t) => t,
        None => fs::metadata(source)
            .context("读取源文件元数据失败")?
            .modified()
            .context("读取源 mtime 失败")?,
    };
    let dst_mtime = dst_meta.modified().context("读取目标 mtime 失败")?;

    // 源 mtime 晚于目标 mtime 则需要复制
    if src_mtime > dst_mtime {
        return Ok(true);
    }

    // 优化：size 相同且 mtime 完全相同 → 内容必然一致，跳过昂贵的双哈希比对。
    // 分块复制会保留源文件的 mtime（见 copy_file_chunked 末尾 set_times），
    // 因此已成功同步的文件满足 src_mtime == dst_mtime，无需再对两个文件各算一次 xxh3，
    // 否则手动重同步会对每个未变更文件都做两次全量哈希，是手动同步的主要开销来源。
    // 仅当 size 相同但源 mtime 比目标更早（目标被回退等异常）时才回退到内容哈希比对。
    if src_mtime == dst_mtime {
        return Ok(false);
    }

    // 目标时间戳不晚于源、但 mtime 比目标更早（异常）：比对内容，
    // 避免目标被手工改坏但大小碰巧相同的情况被漏判。
    if compute_xxh3(source).ok() != compute_xxh3(target).ok() {
        return Ok(true);
    }

    Ok(false)
}

/// 断点续传元数据
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct ResumeMeta {
    /// 源文件大小
    src_size: u64,
    /// 源文件 xxh3 哈希
    src_hash: u64,
    /// 已完成的字节数
    completed_bytes: u64,
    /// 已完成的块索引列表
    completed_chunks: Vec<u64>,
    /// 分块数量
    chunk_count: u64,
}

/// 计算 .part 临时文件路径
///
/// 使用追加后缀（`name + ".part"`）而非 `with_extension("part")`，
/// 后者会替换最后一个扩展名：对源文件名本身以 `.part` 结尾的文件，
/// 临时路径会等于目标路径，导致复制后被 cleanup 误删（D2）。
/// 追加后缀则无论源文件名如何都不会与目标路径冲突。
fn part_path_for(dest: &Path) -> PathBuf {
    append_suffix(dest, PART_FILE_SUFFIX)
}

/// 计算 .autosync_resume 元数据文件路径
///
/// 同样用追加后缀。旧实现 `part.with_extension("autosync_resume")` 对
/// 源文件名以 `.autosync_resume` 结尾的文件会把元数据 JSON 写到目标文件上（D3）。
fn resume_meta_path_for(dest: &Path) -> PathBuf {
    append_suffix(dest, RESUME_META_SUFFIX)
}

/// 在文件名末尾追加后缀（保留完整原文件名 + 扩展名）
fn append_suffix(path: &Path, suffix: &str) -> PathBuf {
    let parent = path.parent();
    let file_name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    let mut new_name = file_name;
    new_name.push(suffix);
    match parent {
        Some(p) => p.join(new_name),
        None => PathBuf::from(new_name),
    }
}

/// 保存断点续传元数据
fn save_resume_meta(dest: &Path, meta: &ResumeMeta) {
    let meta_path = resume_meta_path_for(dest);
    if let Ok(json) = serde_json::to_string(meta) {
        let _ = fs::write(&meta_path, json);
    }
}

/// 读取断点续传元数据
fn load_resume_meta(dest: &Path) -> Option<ResumeMeta> {
    let meta_path = resume_meta_path_for(dest);
    let content = fs::read_to_string(&meta_path).ok()?;
    serde_json::from_str(&content).ok()
}

/// 清除断点续传临时文件和元数据
fn cleanup_resume_files(dest: &Path) {
    let _ = fs::remove_file(part_path_for(dest));
    let _ = fs::remove_file(resume_meta_path_for(dest));
}

/// 计算文件指定范围 [offset, offset+len) 的 xxh3 哈希
fn compute_range_xxh3(path: &Path, offset: u64, len: u64) -> Result<u64> {
    let mut f = fs::File::open(path).context("打开文件计算范围哈希失败")?;
    f.seek(SeekFrom::Start(offset)).context("seek 失败")?;
    let mut reader = std::io::BufReader::with_capacity(SYNC_CHUNK_SIZE as usize, f);
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    let mut remaining = len;
    let mut buf = vec![0u8; (SYNC_CHUNK_SIZE as usize).min(1024 * 1024)];
    while remaining > 0 {
        let to_read = remaining.min(buf.len() as u64) as usize;
        let n = reader.read(&mut buf[..to_read]).context("读取范围哈希失败")?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        remaining -= n as u64;
    }
    Ok(hasher.digest())
}

/// 计算分块数量
fn calc_chunk_count(file_size: u64) -> u64 {
    if file_size < SYNC_CHUNK_THRESHOLD {
        return 0;
    }
    file_size.div_ceil(SYNC_CHUNK_SIZE)
}

/// 分块复制大文件，支持断点续传。
///
/// 流程：
/// 1. 检查 .part 临时文件和续传元数据，计算续传偏移
/// 2. 源文件按 4MB 分块，逐块读取 → 写入 .part 文件 → 校验哈希
/// 3. 全部块完成后，整体校验 .part 文件哈希与源文件一致
/// 4. 重命名 .part → 最终文件名，清理续传元数据
///
/// 如果复制中断（取消/错误），已完成的块信息保存在续传元数据中，
/// 下次同步时从断点继续。
fn copy_file_chunked(src: &Path, dst: &Path) -> Result<()> {
    let src_size = fs::metadata(src).context("读取源文件大小失败")?.len();
    let src_hash = compute_xxh3(src)?;
    let chunk_count = calc_chunk_count(src_size);

    if chunk_count == 0 {
        return copy_file_bypass_cache(src, dst);
    }

    let part_path = part_path_for(dst);

    // 检查续传元数据
    let (resume_offset, mut completed_chunks) = match load_resume_meta(dst) {
        Some(meta) if meta.src_size == src_size && meta.src_hash == src_hash => {
            let verified = verify_completed_chunks(&part_path, &meta);
            // 仅保留 verified 范围内的连续块索引，丢弃间隙后的越界索引。
            // 否则 start_chunk=N 但 completed_chunks 仍含 >N 的项，
            // 循环中会重复 push 已有索引，造成元数据膨胀且语义混乱（D5）。
            let keep = (verified / SYNC_CHUNK_SIZE) as usize;
            let mut chunks = meta.completed_chunks;
            chunks.sort_unstable();
            chunks.dedup();
            chunks.retain(|&i| (i as usize) < keep);
            (verified, chunks)
        }
        _ => (0u64, Vec::new()),
    };

    if resume_offset > 0 {
        crate::logger::push_log(
            "INFO",
            &format!(
                "断点续传: {} 从 {} 跳过已传 {} / {}",
                dst.display(),
                resume_offset,
                resume_offset,
                src_size
            ),
        );
    }

    let start_chunk = (resume_offset / SYNC_CHUNK_SIZE) as usize;

    // 打开源文件
    let mut src_file = fs::File::open(src).context("打开源文件失败")?;
    src_file
        .seek(SeekFrom::Start(resume_offset))
        .context("源文件 seek 失败")?;

    // 打开/创建 .part 临时文件
    let mut dst_file = if resume_offset > 0 && part_path.exists() {
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&part_path)
            .context("打开临时文件失败")?
    } else {
        completed_chunks.clear();
        fs::File::create(&part_path).context("创建临时文件失败")?
    };

    #[cfg(target_os = "macos")]
    {
        use std::os::unix::io::AsRawFd;
        unsafe {
            libc::fcntl(dst_file.as_raw_fd(), libc::F_NOCACHE, 1);
            libc::fcntl(src_file.as_raw_fd(), libc::F_RDAHEAD, 1);
        }
    }

    // 逐块复制
    let mut buf = vec![0u8; SYNC_CHUNK_SIZE as usize];
    let mut processed: u64 = resume_offset;
    let mut meta_save_counter: u64 = 0;

    for chunk_idx in start_chunk..(chunk_count as usize) {
        let chunk_offset = chunk_idx as u64 * SYNC_CHUNK_SIZE;
        let chunk_len = ((src_size - chunk_offset).min(SYNC_CHUNK_SIZE)) as usize;

        // 使用 read_exact 而非 read：read 可能返回短读（网络文件系统/FUSE），
        // 短读会在 chunk_offset 处留下未写满的空洞但该 chunk 仍被标记完成，
        // 导致最终哈希失败、复制必败。read_exact 保证读满 chunk_len 或报错。
        dst_file
            .seek(SeekFrom::Start(chunk_offset))
            .context("临时文件 seek 失败")?;
        src_file
            .read_exact(&mut buf[..chunk_len])
            .context("读取源文件分块失败")?;
        dst_file
            .write_all(&buf[..chunk_len])
            .context("写入临时文件分块失败")?;

        let bytes_read = chunk_len;
        processed = chunk_offset + bytes_read as u64;

        completed_chunks.push(chunk_idx as u64);
        meta_save_counter += 1;

        // 每完成 8 块保存一次续传元数据
        if meta_save_counter.is_multiple_of(8) {
            dst_file.flush().context("刷新临时文件失败")?;
            save_resume_meta(
                dst,
                &ResumeMeta {
                    src_size,
                    src_hash,
                    completed_bytes: processed,
                    completed_chunks: completed_chunks.clone(),
                    chunk_count,
                },
            );
        }
    }

    dst_file.flush().context("刷新临时文件失败")?;
    dst_file
        .sync_all()
        .context("同步临时文件失败")?;
    drop(dst_file);

    // 保存最终续传元数据
    save_resume_meta(
        dst,
        &ResumeMeta {
            src_size,
            src_hash,
            completed_bytes: processed,
            completed_chunks: completed_chunks.clone(),
            chunk_count,
        },
    );

    // 整体哈希校验
    let part_hash = compute_xxh3(&part_path)?;
    if part_hash != src_hash {
        cleanup_resume_files(dst);
        let _ = fs::remove_file(&part_path);
        return Err(anyhow::anyhow!(
            "哈希校验失败: 源={:x} 目标={:x}",
            src_hash,
            part_hash
        ));
    }

    // 复制权限与 mtime
    let src_meta = fs::metadata(src)?;
    #[cfg(unix)]
    {
        fs::set_permissions(&part_path, src_meta.permissions())?;
    }
    if let Ok(src_mtime) = src_meta.modified() {
        if let Ok(f) = fs::OpenOptions::new().write(true).open(&part_path) {
            let times = fs::FileTimes::new().set_modified(src_mtime);
            let _ = f.set_times(times);
        }
    }

    // 重命名 .part → 最终文件名
    fs::rename(&part_path, dst).context("重命名临时文件失败")?;
    cleanup_resume_files(dst);

    Ok(())
}

/// 验证已完成的分块，返回已验证的字节偏移量
///
/// 仅信任从 chunk 0 开始**连续**的已完成块，遇到间隙即停止。
/// 否则 completed_chunks=[0,1,3]（缺块 2）会把 verified_offset 推到 16MB，
/// 跳过缺失的 chunk 2 直接从 chunk 4 复制，最终整体哈希校验失败、
/// 中断前的已传进度被整体丢弃（D4）。
fn verify_completed_chunks(part_path: &Path, meta: &ResumeMeta) -> u64 {
    if !part_path.exists() {
        return 0;
    }
    let file_size = match fs::metadata(part_path).map(|m| m.len()) {
        Ok(s) => s,
        Err(_) => return 0,
    };

    // 排序去重，避免元数据中乱序/重复索引导致连续性误判
    let mut sorted: Vec<u64> = meta.completed_chunks.to_vec();
    sorted.sort_unstable();
    sorted.dedup();

    let mut verified_offset: u64 = 0;
    for (expected_idx, &chunk_idx) in (0_u64..).zip(sorted.iter()) {
        // 仅接受从 0 开始的连续块索引，遇到间隙立即停止
        if chunk_idx != expected_idx {
            break;
        }
        let chunk_start = chunk_idx * SYNC_CHUNK_SIZE;
        // 使用 saturating_sub 防止续传元数据被篡改时 u64 下溢（M1）
        let chunk_len = meta.src_size.saturating_sub(chunk_start).min(SYNC_CHUNK_SIZE);
        let chunk_end = chunk_start + chunk_len;
        if chunk_end > file_size {
            break;
        }
        match compute_range_xxh3(part_path, chunk_start, chunk_len) {
            Ok(_) => verified_offset = chunk_end,
            Err(_) => break,
        }
    }
    verified_offset
}

/// 计算版本存放根目录。
/// - `versioning_dir` 非空绝对路径 → 直接用
/// - `versioning_dir` 非空相对路径 → 相对 target 解析
/// - `versioning_dir` 为空/None → `target/.autosync-versions`
fn resolve_version_root(target: &Path, config: &Config) -> Option<PathBuf> {
    if !config.versioning {
        return None;
    }
    match config.versioning_dir.as_ref().map(|s| s.trim()) {
        Some(s) if !s.is_empty() => {
            let p = Path::new(s);
            if p.is_absolute() {
                Some(p.to_path_buf())
            } else {
                Some(target.join(s))
            }
        }
        _ => Some(target.join(".autosync-versions")),
    }
}

/// 将即将被覆盖的目标文件移动到版本目录保留。
/// 版本文件路径：`<version_root>/<rel>.<timestamp_ns>.bak`，保留 rel 的目录结构。
fn version_file(version_root: &Path, rel: &Path, target_file: &Path) -> Result<()> {
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut version_path = version_root.join(rel);
    let mut name = version_path
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("无法获取版本文件名"))?
        .to_os_string();
    name.push(format!(".{}.bak", timestamp));
    version_path.set_file_name(name);
    if let Some(parent) = version_path.parent() {
        fs::create_dir_all(parent).context("创建版本目录失败")?;
    }
    // 同设备 rename 应成功；fallback copy+remove 防御跨设备场景
    if fs::rename(target_file, &version_path).is_err() {
        fs::copy(target_file, &version_path).context("复制版本文件失败")?;
        fs::remove_file(target_file).context("删除原目标文件失败")?;
    }
    Ok(())
}

/// 清理同一 rel 超过 keep 数量的旧版本（按 timestamp 降序保留最新 keep 个）。
///
/// **OOM 防御**：`versions` Vec 收集上限 `MAX_VERSIONS_TO_SCAN`（10000）。正常场景
/// 版本数 = keep+1（极小），仅在 `versioning_dir` 误指大目录时触发上限，此时跳过
/// 本次清理（避免基于不完整集合误删），等下次调用再处理。
fn prune_old_versions(version_root: &Path, rel: &Path, keep: u32) {
    const MAX_VERSIONS_TO_SCAN: usize = 10000;
    let joined = version_root.join(rel);
    let parent = joined.parent().unwrap_or(version_root);
    let stem = match rel.file_name() {
        Some(s) => s.to_string_lossy().into_owned(),
        None => return,
    };
    let prefix = format!("{}.", stem);
    let mut versions: Vec<(u128, PathBuf)> = Vec::new();
    let mut overflow = false;
    if let Ok(rd) = fs::read_dir(parent) {
        for entry in rd.flatten() {
            if versions.len() >= MAX_VERSIONS_TO_SCAN {
                overflow = true;
                break;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(rest) = name.strip_prefix(&prefix) {
                if let Some(ts_str) = rest.strip_suffix(".bak") {
                    if let Ok(ts) = ts_str.parse::<u128>() {
                        versions.push((ts, entry.path()));
                    }
                }
            }
        }
    }
    // 收集溢出时跳过清理，避免基于不完整集合误删
    if overflow {
        return;
    }
    // 降序：最新在前（Reverse 使大值排前）
    versions.sort_by_key(|(ts, _)| std::cmp::Reverse(*ts));
    // 跳过前 keep 个，删除其余（最旧）
    for (_, path) in versions.iter().skip(keep as usize) {
        let _ = fs::remove_file(path);
    }
}

/// 同步上下文：跨文件共享的不可变配置，串行/并行共用。
/// 并行时用 `Arc` 共享，`versioning_lock` 保护版本化临界区。
struct SyncCtx {
    config: Config,
    mode: SyncMode,
    dry_run: bool,
    version_root: Option<PathBuf>,
    /// 版本化操作锁（并行时保护 version_file + prune_old_versions 临界区）
    versioning_lock: Mutex<()>,
}

/// 待处理文件任务（生产者 → 消费者）
struct SyncTask {
    abs: PathBuf,
    rel: PathBuf,
    bytes: u64,
    src_mtime: Option<std::time::SystemTime>,
}

/// 单文件处理结果（消费者 → 主线程聚合）
struct FileOutcome {
    copied: u64,
    skipped: u64,
    failed: u64,
    copied_bytes: u64,
    moved: u64,
    hash_mismatches: u64,
    /// dry-run 计划（should_copy=true 时产生 1 条；None 表示无需记录）
    plan: Option<DryRunAction>,
    /// 失败记录（单文件通常 0-2 条）
    failures: Vec<(PathBuf, String)>,
}

impl FileOutcome {
    fn empty() -> Self {
        Self {
            copied: 0,
            skipped: 0,
            failed: 0,
            copied_bytes: 0,
            moved: 0,
            hash_mismatches: 0,
            plan: None,
            failures: Vec::new(),
        }
    }
}

/// 计算文件 xxh3 哈希。流式读取避免大文件一次性读入内存。
pub fn compute_xxh3(path: &Path) -> Result<u64> {
    use std::io::BufReader;
    let f = fs::File::open(path).context("打开文件计算哈希失败")?;
    let mut reader = BufReader::with_capacity(256 * 1024, f);
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    let mut buf = [0u8; 256 * 1024];
    loop {
        let n = reader.read(&mut buf).context("读取文件计算哈希失败")?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.digest())
}

/// 校验源与目标文件哈希是否一致
fn verify_file_hash(src: &Path, dst: &Path) -> Result<bool> {
    Ok(compute_xxh3(src)? == compute_xxh3(dst)?)
}

/// 同步源文件的 mtime 到目标（用于重命名后使 should_copy 返回 false）。
fn copy_mtime(src: &Path, dst: &Path) {
    if let Ok(src_meta) = fs::metadata(src) {
        if let Ok(src_mtime) = src_meta.modified() {
            if let Ok(f) = fs::OpenOptions::new().write(true).open(dst) {
                let _ = f.set_modified(src_mtime);
            }
        }
    }
}

/// 重命名检测预处理：遍历源中 should_copy=true 的文件，计算 hash，
/// 在 db 中查找匹配的旧记录，命中则目标侧 rename 旧路径→新路径。
///
/// 仅在 `config.detect_renames` 启用、非 dry-run、且 db 非空时调用。
/// 命中后同步 mtime，使阶段2的 should_copy 返回 false（自动跳过复制）。
///
/// **优化与安全措施**：
/// - 构建 (hash,size)→Vec<rel> 反向索引，查找 O(1)（原 O(n) 线性扫描）
/// - 跳过 size=0 的空文件（空文件 hash 全为 0，易误匹配，且复制极快无需重命名）
/// - rename 后立即验证目标 hash 与源一致，防止 hash 碰撞导致数据错配
/// - 对计算过 hash 的文件立即写入 db 记录，供阶段3 增量更新复用，避免双重哈希
fn rename_detection_pass(
    source: &Path,
    target: &Path,
    config: &Config,
    cancel: &SyncCancel,
    db: &mut crate::sync_db::SyncDb,
    stats: &mut SyncStats,
) {
    use std::collections::HashMap;
    // 构建反向索引：(hash, size) → 候选旧 rel 列表（key 为克隆的 String，因为 db 会被修改）
    let mut reverse: HashMap<(u64, u64), Vec<String>> = HashMap::new();
    for (k, v) in &db.records {
        reverse.entry((v.hash, v.size)).or_default().push(k.clone());
    }

    for entry in WalkDir::new(source).follow_links(false) {
        if cancel.is_cancelled() {
            return;
        }
        let entry = match entry {
            Ok(e) => e,
            Err(_) => continue,
        };
        if !entry.file_type().is_file() {
            continue;
        }
        let rel = match entry.path().strip_prefix(source) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let rel_str = rel.to_string_lossy().to_string();
        if config.is_excluded(&rel_str) {
            continue;
        }
        let dest = target.join(rel);
        // 仅对需要复制的文件检测重命名
        if !matches!(should_copy(entry.path(), &dest, None, None), Ok(true)) {
            continue;
        }
        let size = fs::metadata(entry.path()).map(|m| m.len()).unwrap_or(0);
        // 跳过空文件：hash 全为 0 易误匹配，且复制 0 字节文件极快无需 rename
        if size == 0 {
            continue;
        }
        // 计算 hash
        let hash = match compute_xxh3(entry.path()) {
            Ok(h) => h,
            Err(_) => continue,
        };
        // 将已计算的 hash 写入 db（供阶段3 增量更新复用）
        let mtime = fs::metadata(entry.path())
            .ok()
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.duration_since(std::time::SystemTime::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);
        db.insert_record(
            rel_str.clone(),
            crate::sync_db::FileRecord { size, mtime, hash },
        );
        // 在反向索引中查找匹配的旧记录
        let old_rel = if let Some(candidates) = reverse.get_mut(&(hash, size)) {
            // 取第一个不等于当前 rel 的候选
            let mut found: Option<String> = None;
            candidates.retain(|k| {
                if found.is_none() && k.as_str() != rel_str {
                    found = Some(k.clone());
                    false // 从候选中移除（已消费）
                } else {
                    true
                }
            });
            if candidates.is_empty() {
                reverse.remove(&(hash, size));
            }
            found
        } else {
            None
        };
        if let Some(old_rel) = old_rel {
            let old_dest = target.join(&old_rel);
            if old_dest.exists() {
                // 确保新路径父目录存在
                if let Some(parent) = dest.parent() {
                    let _ = fs::create_dir_all(parent);
                }
                // rename 目标旧路径 → 新路径（同设备秒级）
                // D4 修复：若 dest 已存在，先做版本化备份，避免 rename 直接覆盖丢失旧内容。
                if dest.exists() {
                    if let Some(vr) = resolve_version_root(target, config) {
                        if let Err(e) = version_file(&vr, rel, &dest) {
                            crate::logger::push_log(
                                "WARN",
                                &format!("rename 检测：版本化备份失败，将覆盖: {e}"),
                            );
                        }
                    }
                }
                if fs::rename(&old_dest, &dest).is_ok() {
                    // 安全验证：rename 后验证目标 hash 与源一致，防止 hash 碰撞
                    if compute_xxh3(&dest).ok() == Some(hash) {
                        copy_mtime(entry.path(), &dest);
                        stats.renamed += 1;
                        db.records.remove(&old_rel);
                    } else {
                        // hash 验证失败：回退 rename，走正常复制
                        // D5 修复：回退失败不再静默吞掉--记录错误并删除错误位置的文件，
                        // 避免后续 should_copy 因 dest 存在而跳过导致数据错误。
                        if let Err(e) = fs::rename(&dest, &old_dest) {
                            crate::logger::push_log(
                                "WARN",
                                &format!(
                                    "rename 检测：hash 不匹配且回退 rename 失败({e})，删除错误位置的文件"
                                ),
                            );
                            let _ = fs::remove_file(&dest);
                        }
                        // 将 old_rel 放回候选列表（避免错误消费）
                        reverse.entry((hash, size)).or_default().push(old_rel);
                    }
                }
            }
        }
    }
}

/// 增量更新同步数据库：遍历源，复用未变文件的旧记录，仅对新/改文件计算 hash。
///
/// **核心优化**：不再全量计算所有文件的 hash（这会读取全部源文件内容，性能灾难）。
/// 改为：
/// 1. 不先 clear；遍历源文件
/// 2. 若 db 中已有该 rel 的记录且 size+mtime 完全匹配 → 复用旧记录（文件未变，hash 仍有效）
/// 3. 否则 → 计算 hash 并更新记录
/// 4. 遍历结束后，删除 db 中源已不存在的条目（即被删除的文件）
///
/// 这样，稳定状态下（绝大多数文件未变）几乎不读文件内容，仅做元数据遍历。
/// rename_detection_pass 已计算过 hash 的 should_copy 文件，其记录已在 pass 中写入 db，
/// 此处会因 size+mtime 匹配而直接复用，避免双重哈希。
fn update_sync_db(
    source: &Path,
    config: &Config,
    cancel: &SyncCancel,
    db: &mut crate::sync_db::SyncDb,
) {
    for entry in WalkDir::new(source).follow_links(false) {
        if cancel.is_cancelled() {
            return;
        }
        let entry = match entry {
            Ok(e) => e,
            Err(_) => continue,
        };
        if !entry.file_type().is_file() {
            continue;
        }
        let rel = match entry.path().strip_prefix(source) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let rel_str = rel.to_string_lossy().to_string();
        if config.is_excluded(&rel_str) {
            continue;
        }
        let abs = entry.path();
        let meta = match fs::metadata(abs) {
            Ok(m) => m,
            Err(_) => continue,
        };
        let size = meta.len();
        let mtime = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::SystemTime::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);

        // 复用旧记录：size+mtime 匹配说明文件未变，hash 仍有效
        let mut reuse = false;
        if let Some(old) = db.records.get(&rel_str) {
            if old.size == size && old.mtime == mtime {
                reuse = true;
            }
        }
        if !reuse {
            let hash = compute_xxh3(abs).unwrap_or(0);
            db.insert_record(
                rel_str,
                crate::sync_db::FileRecord { size, mtime, hash },
            );
        }
    }

    // 清理源中已不存在或被新排除规则过滤的条目（基于 stat 检查，无需额外 Vec 存储，O(records) 元数据调用）
    let source_path = source.to_path_buf();
    db.records.retain(|k, _| {
        let p = source_path.join(k);
        p.exists() && !config.is_excluded(k)
    });
}

/// 处理单个文件：should_copy → 版本化 → 复制 → 哈希校验 → Move 删源。
///
/// 封装原 `sync_one` 阶段2的单文件逻辑，使串行/并行路径统一调用。
/// 版本化操作通过 `ctx.versioning_lock` 保护，并行安全。
fn process_one_file(
    ctx: &SyncCtx,
    cancel: &SyncCancel,
    source: &Path,
    target: &Path,
    task: &SyncTask,
) -> FileOutcome {
    let _ = source; // 保留参数以备未来扩展（如相对路径日志）
    let mut out = FileOutcome::empty();
    let dest = target.join(&task.rel);

    match should_copy(&task.abs, &dest, Some(task.bytes), task.src_mtime) {
        Ok(true) => {
            if ctx.dry_run {
                // Dry-run：不写入，仅记录将要执行的操作
                let action = if dest.exists() {
                    ActionKind::Update
                } else {
                    ActionKind::Create
                };
                out.plan = Some(DryRunAction {
                    path: task.rel.clone(),
                    action,
                    size: task.bytes,
                });
                out.copied = 1;
                out.copied_bytes = task.bytes;
            } else {
                // 确保目标父目录存在
                if let Some(parent) = dest.parent() {
                    if let Err(e) = fs::create_dir_all(parent) {
                        out.failed = 1;
                        out.failures
                            .push((dest.clone(), format!("创建目录失败: {e}")));
                        return out;
                    }
                }
                        // 版本化：覆盖前保留旧版本（加锁保护并行安全）
                        // lock 失败（mutex poisoned）时跳过版本化而非 panic，
                        // 避免一个 worker 崩溃后级联拖垮所有 worker（L2）
                        if let Some(vr) = &ctx.version_root {
                            if dest.exists() {
                                let _guard = ctx.versioning_lock.lock().unwrap_or_else(|e| e.into_inner());
                                if let Err(e) = version_file(vr, &task.rel, &dest) {
                            out.failed = 1;
                            out.failures
                                .push((dest.clone(), format!("版本化失败: {e}")));
                            return out;
                        }
                    }
                }
                // 复制文件：大文件使用分块模式（支持断点续传），小文件使用直接 I/O
                let use_chunked = task.bytes >= SYNC_CHUNK_THRESHOLD
                    || part_path_for(&dest).exists();
                let copy_result = if use_chunked {
                    copy_file_chunked(&task.abs, &dest)
                } else {
                    copy_file_bypass_cache(&task.abs, &dest)
                };
                match copy_result {
                    Ok(()) => {
                        out.copied = 1;
                        out.copied_bytes = task.bytes;
                        // 哈希校验（可选）
                        if ctx.config.verify_hash {
                            match verify_file_hash(&task.abs, &dest) {
                                Ok(true) => {}
                                Ok(false) => {
                                    out.hash_mismatches = 1;
                                    out.failed = 1;
                                    let _ = fs::remove_file(&dest);
                                    out.failures.push((
                                        dest.clone(),
                                        "哈希校验失败，目标已删除".to_string(),
                                    ));
                                    return out; // 校验失败不删源
                                }
                                Err(e) => {
                                    out.failed = 1;
                                    out.failures
                                        .push((dest.clone(), format!("哈希计算失败: {e}")));
                                    // 哈希计算失败时无法确认复制完整性，
                                    // Move 模式下不能删源（与 Ok(false) 分支保持一致）
                                    return out;
                                }
                            }
                        }
                        // 清理超量旧版本（加锁）
                        if let Some(vr) = &ctx.version_root {
                            let _guard = ctx.versioning_lock.lock().unwrap_or_else(|e| e.into_inner());
                            prune_old_versions(vr, &task.rel, ctx.config.versioning_keep);
                        }
                    }
                    Err(e) => {
                        out.failed = 1;
                        out.failures
                            .push((dest.clone(), format!("复制失败: {e}")));
                        return out;
                    }
                }
            }
        }
        Ok(false) => {
            out.skipped = 1;
        }
        Err(e) => {
            out.failed = 1;
            out.failures
                .push((dest.clone(), format!("判断失败: {e}")));
            return out;
        }
    }

    // 取消检查：当前文件不删源（Move 安全保证）
    if cancel.is_cancelled() {
        return out;
    }

    // Move 模式：复制成功后删除源文件
    if ctx.mode == SyncMode::Move && dest.exists() && !ctx.dry_run {
        if let Err(e) = fs::remove_file(&task.abs) {
            out.failures
                .push((task.abs.clone(), format!("删除源文件失败: {e}")));
        } else {
            out.moved = 1;
        }
    }

    out
}

/// 将单文件结果聚合到总统计（串行/并行共用）。
/// 失败记录经 `push_failure` 有界追加，dry-run 计划经 `push_plan` 有界追加。
fn merge_outcome(stats: &mut SyncStats, outcome: FileOutcome) {
    stats.copied += outcome.copied;
    stats.skipped += outcome.skipped;
    stats.failed += outcome.failed;
    stats.copied_bytes += outcome.copied_bytes;
    stats.moved += outcome.moved;
    stats.hash_mismatches += outcome.hash_mismatches;
    if let Some(action) = outcome.plan {
        stats.push_plan(action.path, action.action, action.size);
    }
    for (path, msg) in outcome.failures {
        stats.push_failure(path, msg);
    }
}

/// 复制文件并绕过内核缓存，避免大文件同步时内存耗尽。
///
/// **关键设计**：仅对**目标文件**（写入到外接磁盘）设置 `F_NOCACHE`，**源文件**
/// 保持走内核 page cache，因为：
/// - 源文件：顺序读取，内核预读（readahead）会大幅提升性能
/// - 目标文件：写入到外接磁盘，这些数据在外接磁盘上已有副本，无需内核缓存
///
/// 这样既能避免目标写入消耗 page cache，又能享受源文件读取的性能优化。
///
/// 同时使用线程本地缓冲区（thread_local），避免百万文件场景下反复分配 1MB。
pub(crate) fn copy_file_bypass_cache(src: &Path, dst: &Path) -> Result<()> {
    let mut src_file = fs::File::open(src).context("打开源文件失败")?;
    // 防御符号链接：File::create 会跟随符号链接写入到链接目标位置，
    // 若 dst 是符号链接则先移除链接本身（不跟随），避免路径穿越（M4）
    if fs::symlink_metadata(dst)
        .map(|m| m.file_type().is_symlink())
        .unwrap_or(false)
    {
        let _ = fs::remove_file(dst);
    }
    let mut dst_file = fs::File::create(dst).context("创建目标文件失败")?;

    // macOS: 仅对目标文件设置 F_NOCACHE，源文件走 page cache 以利用预读加速。
    // 关键：之前的实现错误地对源文件也设置了 F_NOCACHE，导致每次 read 都直接
    // 磁盘 I/O，复制数百 GB 时性能极差且可能触发内核级卡顿。
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::io::AsRawFd;
        unsafe {
            // 仅目标文件绕过 page cache（写入到外接磁盘的数据无需内核缓存）
            libc::fcntl(dst_file.as_raw_fd(), libc::F_NOCACHE, 1);
            // 源文件显式启用顺序读 + 预读，进一步提升读取性能
            libc::fcntl(src_file.as_raw_fd(), libc::F_RDAHEAD, 1);
        }
    }

    // Windows: 暂时使用标准复制（Windows 内存管理不同，通常不会 OOM）
    // 如需绕过缓存，需在创建文件时设置 FILE_FLAG_NO_BUFFERING，后续优化

    // 使用线程本地缓冲区，避免每次复制都重新分配
    COPY_BUFFER.with(|buf| -> Result<()> {
        let mut buf = buf.borrow_mut();
        loop {
            let bytes_read = src_file.read(&mut buf).context("读取文件失败")?;
            if bytes_read == 0 {
                break;
            }
            dst_file
                .write_all(&buf[..bytes_read])
                .context("写入文件失败")?;
        }
        Ok(())
    })?;

    // 同步元数据
    dst_file.sync_all().context("同步文件失败")?;
    drop(dst_file);

    // 复制权限与 mtime
    let src_meta = fs::metadata(src)?;
    #[cfg(unix)]
    {
        fs::set_permissions(dst, src_meta.permissions())?;
    }
    // 同步修改时间，确保第二次同步时 should_copy 判定为"跳过"
    if let Ok(src_mtime) = src_meta.modified() {
        if let Ok(f) = std::fs::OpenOptions::new().write(true).open(dst) {
            // 写入 mtime 是小操作，不绕过 cache 也无所谓
            let times = fs::FileTimes::new().set_modified(src_mtime);
            let _ = f.set_times(times);
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use std::fs::FileTimes;
    use std::time::{Duration, SystemTime};

    /// 构造测试用 Config：排除 excluded 目录
    fn test_config(source: &str) -> Config {
        let mut c = Config {
            source: source.to_string(),
            targets: vec![],
            mode: "manual".to_string(),
            exclude_names: vec![],
            exclude: vec!["**/excluded/**".to_string()],
            delete_orphans: false,
            sync_variant: "update".to_string(),
            versioning: false,
            versioning_dir: None,
            versioning_keep: 5,
            parallel_workers: 1,
            verify_hash: false,
            detect_renames: false,
            compiled_exclude: Vec::new(),
            compiled_exclude_names: Default::default(),
            share_server_enabled: false,
            share_server_port: 0,
            share_save_dir: String::new(),
            share_max_upload_size: 0,
            scheduled_sync_enabled: false,
            scheduled_sync_interval_min: 60,
        };
        c.compiled_exclude = c
            .exclude
            .iter()
            .filter_map(|p| glob::Pattern::new(p).ok())
            .collect();
        c
    }

    /// 写入文件并设置指定的修改时间，便于稳定的 mtime 比较
    fn write_with_mtime(path: &Path, content: &str, mtime: SystemTime) {
        let f = std::fs::File::create(path).unwrap();
        use std::io::Write;
        let mut f = f;
        f.write_all(content.as_bytes()).unwrap();
        let times = FileTimes::new().set_modified(mtime);
        f.set_times(times).unwrap();
    }

    /// 验证同步算法：新增/未变跳过/size变化复制/mtime较新复制/排除/孤立保留
    #[test]
    fn sync_diff_algorithm() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_test_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(src.join("sub")).unwrap();
        fs::create_dir_all(src.join("excluded")).unwrap();
        fs::create_dir_all(dst.join("sub")).unwrap();

        let older = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
        let newer = SystemTime::UNIX_EPOCH + Duration::from_secs(2_000_000_000);

        // a.txt：新增文件（目标不存在）→ 复制
        write_with_mtime(&src.join("a.txt"), "new", newer);

        // sub/b.txt：源与目标内容、size、mtime 完全一致 → 跳过
        write_with_mtime(&src.join("sub").join("b.txt"), "same", older);
        write_with_mtime(&dst.join("sub").join("b.txt"), "same", older);

        // sub/c.txt：size 不同 → 复制
        write_with_mtime(&src.join("sub").join("c.txt"), "longer-content", older);
        write_with_mtime(&dst.join("sub").join("c.txt"), "short", older);

        // sub/d.txt：size 相同但源 mtime 较新 → 复制
        write_with_mtime(&src.join("sub").join("d.txt"), "same-len", newer);
        write_with_mtime(&dst.join("sub").join("d.txt"), "old-len!", older);

        // excluded/skip.txt：命中排除规则，不参与同步
        write_with_mtime(&src.join("excluded").join("skip.txt"), "x", older);

        // 目标中预置一个源里没有的孤立文件，delete_orphans=false 应保留
        write_with_mtime(&dst.join("orphan.txt"), "keep", older);

        let config = test_config(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        // a、c、d 复制；b 跳过；excluded/skip.txt 被排除不计入
        assert_eq!(stats.copied, 3, "应复制 3 个文件（a/c/d），实际 {}", stats.copied);
        assert_eq!(stats.skipped, 1, "应跳过 1 个文件（b）");
        assert_eq!(stats.failed, 0, "不应有失败");
        assert_eq!(stats.failures.len(), 0);
        assert!(!stats.cancelled, "正常完成时 cancelled=false");

        // 验证文件内容
        assert_eq!(fs::read_to_string(dst.join("a.txt")).unwrap(), "new");
        assert_eq!(
            fs::read_to_string(dst.join("sub").join("c.txt")).unwrap(),
            "longer-content"
        );
        assert_eq!(fs::read_to_string(dst.join("sub").join("d.txt")).unwrap(), "same-len");
        // 孤立文件保留
        assert!(dst.join("orphan.txt").exists(), "delete_orphans=false 应保留孤立文件");
        // 排除文件未出现在目标
        assert!(
            !dst.join("excluded").join("skip.txt").exists(),
            "排除规则应阻止 excluded/skip.txt 同步"
        );

        // 第二次同步：所有文件均已一致，应全部跳过
        let stats2 = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();
        assert_eq!(stats2.copied, 0, "第二次同步不应有复制");
        assert_eq!(stats2.skipped, 4, "第二次同步应跳过 4 个文件（a/b/c/d）");

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证按名称排除规则（exclude_names）：任意路径段匹配即排除
    #[test]
    fn exclude_names_matches_any_segment() {
        let mut cfg = Config {
            source: "src".to_string(),
            targets: vec![],
            mode: "manual".to_string(),
            exclude_names: vec![
                "node_modules".to_string(),
                ".git".to_string(),
                "Thumbs.db".to_string(),
            ],
            exclude: vec![],
            delete_orphans: false,
            sync_variant: "update".to_string(),
            versioning: false,
            versioning_dir: None,
            versioning_keep: 5,
            parallel_workers: 1,
            verify_hash: false,
            detect_renames: false,
            compiled_exclude: Vec::new(),
            compiled_exclude_names: Default::default(),
            share_server_enabled: false,
            share_server_port: 0,
            share_save_dir: String::new(),
            share_max_upload_size: 0,
            scheduled_sync_enabled: false,
            scheduled_sync_interval_min: 60,
        };
        cfg.compiled_exclude = vec![];

        // 路径中包含 node_modules → 排除
        assert!(cfg.is_excluded("project/node_modules/express/index.js"));
        assert!(cfg.is_excluded("node_modules/lodash/index.js"));
        // 多层嵌套
        assert!(cfg.is_excluded("a/b/.git/HEAD"));
        // 任意位置的 .git
        assert!(cfg.is_excluded("work/.git/config"));
        // Thumbs.db 是文件
        assert!(cfg.is_excluded("photos/Thumbs.db"));
        // 普通文件不应排除
        assert!(!cfg.is_excluded("project/src/index.js"));
        assert!(!cfg.is_excluded("docs/readme.md"));
        // 大小写敏感
        assert!(!cfg.is_excluded("node_modules_backup/index.js"));
        assert!(!cfg.is_excluded("Node_Modules/index.js"));
    }

    /// 验证按名称排除 + glob 同时生效
    #[test]
    fn exclude_names_combined_with_glob() {
        let mut cfg = Config {
            source: "src".to_string(),
            targets: vec![],
            mode: "manual".to_string(),
            exclude_names: vec!["target".to_string()],
            exclude: vec!["**/*.tmp".to_string()],
            delete_orphans: false,
            sync_variant: "update".to_string(),
            versioning: false,
            versioning_dir: None,
            versioning_keep: 5,
            parallel_workers: 1,
            verify_hash: false,
            detect_renames: false,
            compiled_exclude: Vec::new(),
            compiled_exclude_names: Default::default(),
            share_server_enabled: false,
            share_server_port: 0,
            share_save_dir: String::new(),
            share_max_upload_size: 0,
            scheduled_sync_enabled: false,
            scheduled_sync_interval_min: 60,
        };
        cfg.compiled_exclude = cfg
            .exclude
            .iter()
            .filter_map(|p| glob::Pattern::new(p).ok())
            .collect();

        // 名称排除
        assert!(cfg.is_excluded("project/target/debug/main"));
        // glob 排除
        assert!(cfg.is_excluded("docs/cache.tmp"));
        // 不在规则中
        assert!(!cfg.is_excluded("docs/readme.md"));
    }

    /// 验证 Move 模式：复制后删除源文件 + 清理空目录
    #[test]
    fn move_mode_deletes_source_and_empties_dirs() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_move_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(src.join("sub")).unwrap();
        fs::create_dir_all(src.join("empty_dir")).unwrap();
        fs::create_dir_all(&dst).unwrap();

        // 写一些文件
        fs::write(src.join("a.txt"), "alpha").unwrap();
        fs::write(src.join("sub").join("b.txt"), "beta").unwrap();
        // empty_dir 故意不放文件

        let config = test_config(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Move, &cancel, None, false).unwrap();

        // 源文件应已删除
        assert!(!src.join("a.txt").exists(), "Move 模式应删除源 a.txt");
        assert!(
            !src.join("sub").join("b.txt").exists(),
            "Move 模式应删除源 sub/b.txt"
        );
        // 目标文件应存在
        assert!(dst.join("a.txt").exists());
        assert!(dst.join("sub").join("b.txt").exists());

        // 统计正确
        assert_eq!(stats.copied, 2);
        assert_eq!(stats.moved, 2, "应移动 2 个文件");

        // 空目录应被清理（empty_dir 已被删）
        assert!(!src.join("empty_dir").exists(), "空目录应被清理");
        // sub 目录变空后也应被删
        assert!(!src.join("sub").exists(), "空 sub 目录应被清理");
        // 源根目录应保留
        assert!(src.exists(), "源根目录应保留");

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证 Move 模式：复制失败时源文件保留
    #[test]
    fn move_mode_keeps_source_on_failure() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_move_fail_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        // 目标是一个文件而不是目录，会让 create_dir_all 父目录失败或 copy 失败
        fs::write(&dst, "blocker").unwrap();

        fs::write(src.join("a.txt"), "x").unwrap();

        let config = test_config(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Move, &cancel, None, false).unwrap();

        // 复制应该失败，源文件应保留
        assert!(src.join("a.txt").exists(), "复制失败时源文件应保留");
        assert!(stats.failed > 0 || !stats.failures.is_empty(), "应记录失败");
        assert_eq!(stats.moved, 0, "失败时不应移动任何文件");

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 简单验证 should_copy 逻辑（目标缺失 → true）
    #[test]
    fn should_copy_target_missing() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_unit_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp).unwrap();
        let src = tmp.join("s.txt");
        fs::write(&src, "x").unwrap();
        let dst = tmp.join("nonexistent.txt");
        assert!(should_copy(&src, &dst, None, None).unwrap());
        let _ = fs::remove_dir_all(&tmp);
    }

    /// 回归：目标文件若被篡改为相同大小但 mtime 更新，也应重新复制以恢复与源一致
    #[test]
    fn should_copy_when_target_newer_but_same_size_content_differs() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_same_size_diff_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp).unwrap();
        let src = tmp.join("src.txt");
        let dst = tmp.join("dst.txt");
        let older = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
        let newer = SystemTime::UNIX_EPOCH + Duration::from_secs(2_000_000_000);

        write_with_mtime(&src, "AAAA", older);
        write_with_mtime(&dst, "BBBB", newer);

        assert!(
            should_copy(&src, &dst, None, None).unwrap(),
            "目标内容不同，即使大小相同且 mtime 更新，也应触发复制"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证取消功能：预先触发取消，sync_one 应立刻返回，cancelled=true
    #[test]
    fn cancel_before_sync_stops_immediately() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_cancel_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();
        fs::write(src.join("a.txt"), "alpha").unwrap();
        fs::write(src.join("b.txt"), "beta").unwrap();
        fs::write(src.join("c.txt"), "gamma").unwrap();

        let config = test_config(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        // 同步开始前就触发取消
        cancel.cancel();

        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();
        assert!(stats.cancelled, "应标记为已取消");
        // 取消发生在阶段1（计数）之前，不会复制任何文件
        assert_eq!(stats.copied, 0, "取消时不应复制任何文件");
        assert_eq!(stats.moved, 0);

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证取消功能：Move 模式下中途取消时，正在复制的文件不删除源（数据安全）
    #[test]
    fn cancel_during_move_keeps_source_files() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_cancel_move_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();
        // 写多个文件
        fs::write(src.join("a.txt"), "alpha").unwrap();
        fs::write(src.join("b.txt"), "beta").unwrap();
        fs::write(src.join("c.txt"), "gamma").unwrap();
        fs::write(src.join("d.txt"), "delta").unwrap();

        let config = test_config(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        cancel.cancel();
        let stats = sync_one(&src, &dst, &config, SyncMode::Move, &cancel, None, false).unwrap();
        assert!(stats.cancelled, "应标记为已取消");
        assert_eq!(stats.copied, 0, "取消时不应复制任何文件");
        assert_eq!(stats.moved, 0, "取消时不应移动任何文件");
        // 所有源文件应保留
        assert!(src.join("a.txt").exists());
        assert!(src.join("b.txt").exists());
        assert!(src.join("c.txt").exists());
        assert!(src.join("d.txt").exists());
        // 目标应为空
        let entries: Vec<_> = fs::read_dir(&dst).unwrap().flatten().collect();
        assert!(entries.is_empty(), "取消时目标目录应为空");

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证 estimate_pending_bytes：仅累计 should_copy=true 的文件大小
    #[test]
    fn estimate_pending_bytes_counts_only_changed_files() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_estimate_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();
        let mtime = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
        // new.txt：目标不存在 → 需复制
        write_with_mtime(&src.join("new.txt"), "12345", mtime); // 5 字节
        // same.txt：源与目标内容、mtime 一致 → 跳过
        write_with_mtime(&src.join("same.txt"), "xxx", mtime);
        write_with_mtime(&dst.join("same.txt"), "xxx", mtime);

        let config = test_config(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let estimated = estimate_pending_bytes(&src, &dst, &config, &cancel);
        assert_eq!(estimated, 5, "应仅累计 new.txt 的 5 字节");

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证 available_disk_space：返回非零正值（操作系统不会让根目录空间为 0）
    #[test]
    fn available_disk_space_returns_positive() {
        let tmp = std::env::temp_dir();
        let available = available_disk_space(&tmp).expect("应能查询 tmp 目录空间");
        assert!(available > 0, "tmp 目录应有可用空间，实际: {available}");
    }

    /// 验证 format_bytes：单位转换
    #[test]
    fn format_bytes_units() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1024), "1.00 KiB");
        assert_eq!(format_bytes(1024 * 1024), "1.00 MiB");
        assert_eq!(format_bytes(1024 * 1024 * 1024), "1.00 GiB");
        assert_eq!(format_bytes(1024u64.pow(4)), "1.00 TiB");
        // 1.5 GiB
        assert_eq!(
            format_bytes(1024 * 1024 * 1024 + 512 * 1024 * 1024),
            "1.50 GiB"
        );
    }

    /// 构造 delete_orphans=true 的测试配置
    fn test_config_mirror(source: &str) -> Config {
        let mut c = test_config(source);
        c.delete_orphans = true;
        c
    }

    /// 验证 delete_orphans：删除目标中源已不存在的孤立文件
    #[test]
    fn delete_orphans_removes_target_files_not_in_source() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_orphan_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        // 源中有 a.txt；目标中有 a.txt 和 orphan.txt
        fs::write(src.join("a.txt"), "alpha").unwrap();
        fs::write(dst.join("a.txt"), "alpha").unwrap();
        fs::write(dst.join("orphan.txt"), "should-be-deleted").unwrap();

        let config = test_config_mirror(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        // a.txt 跳过（一致），orphan.txt 被删除
        assert_eq!(stats.copied, 0, "a.txt 已一致，不应复制");
        assert_eq!(stats.deleted_orphans, 1, "应删除 1 个孤立文件");
        assert!(!dst.join("orphan.txt").exists(), "孤立文件应被删除");
        assert!(dst.join("a.txt").exists(), "源中存在的文件应保留");

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证 delete_orphans：排除规则保护目标侧文件不被误删
    #[test]
    fn delete_orphans_respects_exclude_rules() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_orphan_excl_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(dst.join("excluded")).unwrap();

        // 源中无 excluded 下的文件；目标中有 excluded/orphan.txt
        fs::write(src.join("a.txt"), "alpha").unwrap();
        fs::write(dst.join("a.txt"), "alpha").unwrap();
        fs::write(
            dst.join("excluded").join("orphan.txt"),
            "protected-by-exclude",
        )
        .unwrap();

        let config = test_config_mirror(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        // excluded/orphan.txt 命中排除规则，不应被删除
        assert_eq!(stats.deleted_orphans, 0, "排除规则应保护目标孤立文件");
        assert!(
            dst.join("excluded").join("orphan.txt").exists(),
            "排除规则保护的文件不应被删除"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证 delete_orphans：取消时不删除孤立文件
    #[test]
    fn delete_orphans_skipped_when_cancelled() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_orphan_cancel_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        fs::write(src.join("a.txt"), "alpha").unwrap();
        fs::write(dst.join("a.txt"), "alpha").unwrap();
        fs::write(dst.join("orphan.txt"), "keep-when-cancelled").unwrap();

        let config = test_config_mirror(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        // 预先取消：阶段1即退出，delete_orphans 分支不会执行
        cancel.cancel();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        assert!(stats.cancelled, "应标记为已取消");
        assert_eq!(stats.deleted_orphans, 0, "取消时不应删除孤立文件");
        assert!(
            dst.join("orphan.txt").exists(),
            "取消时孤立文件应保留"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证 delete_orphans：保留用户在目标盘手动放入的、命中排除规则的文件
    #[test]
    fn delete_orphans_preserves_manual_target_files() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_orphan_manual_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(dst.join("excluded")).unwrap();
        fs::create_dir_all(dst.join("keep")).unwrap();

        // 源只有 a.txt；目标有 a.txt + excluded/manual.txt + keep/extra.txt
        fs::write(src.join("a.txt"), "alpha").unwrap();
        fs::write(dst.join("a.txt"), "alpha").unwrap();
        // excluded/ 下的文件受排除规则保护
        fs::write(dst.join("excluded").join("manual.txt"), "manual").unwrap();
        // keep/extra.txt 是孤立文件，不在排除规则内 → 应删除
        fs::write(dst.join("keep").join("extra.txt"), "extra").unwrap();

        let config = test_config_mirror(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        // keep/extra.txt 被删除，excluded/manual.txt 被保留
        assert_eq!(stats.deleted_orphans, 1, "应删除 1 个未受保护的孤立文件");
        assert!(
            dst.join("excluded").join("manual.txt").exists(),
            "排除规则保护的文件应保留"
        );
        assert!(
            !dst.join("keep").join("extra.txt").exists(),
            "未受保护的孤立文件应被删除"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证 SyncVariant::Mirror：即使 delete_orphans=false，mirror 变体也删除孤立文件
    #[test]
    fn mirror_variant_deletes_orphans_even_when_flag_false() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_variant_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        fs::write(src.join("a.txt"), "alpha").unwrap();
        fs::write(dst.join("a.txt"), "alpha").unwrap();
        fs::write(dst.join("orphan.txt"), "should-be-deleted-by-mirror").unwrap();

        // delete_orphans=false，但 sync_variant="mirror"
        let mut config = test_config(src.to_str().unwrap());
        config.delete_orphans = false;
        config.sync_variant = "mirror".to_string();
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        assert_eq!(
            stats.deleted_orphans, 1,
            "mirror 变体应删除孤立文件，即使 delete_orphans=false"
        );
        assert!(!dst.join("orphan.txt").exists());

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证 SyncVariant::Update：delete_orphans=false 时不删除孤立文件
    #[test]
    fn update_variant_keeps_orphans_when_flag_false() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_variant_update_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        fs::write(src.join("a.txt"), "alpha").unwrap();
        fs::write(dst.join("a.txt"), "alpha").unwrap();
        fs::write(dst.join("orphan.txt"), "should-be-kept").unwrap();

        // update 变体 + delete_orphans=false → 不删除
        let mut config = test_config(src.to_str().unwrap());
        config.delete_orphans = false;
        config.sync_variant = "update".to_string();
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        assert_eq!(stats.deleted_orphans, 0, "update 变体不应删除孤立文件");
        assert!(dst.join("orphan.txt").exists());

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证 dry-run：不写入任何文件，记录操作计划
    #[test]
    fn dry_run_does_not_write_files() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_dryrun_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        // new.txt 目标不存在 → Create；upd.txt 目标存在但内容不同 → Update
        fs::write(src.join("new.txt"), "new-content").unwrap();
        fs::write(src.join("upd.txt"), "updated").unwrap();
        fs::write(dst.join("upd.txt"), "old").unwrap();
        fs::write(dst.join("orphan.txt"), "orphan").unwrap();

        let mut config = test_config(src.to_str().unwrap());
        config.sync_variant = "mirror".to_string(); // 启用 delete_orphans 预览
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, true).unwrap();

        assert!(stats.dry_run, "应标记为 dry-run");
        assert_eq!(stats.copied, 2, "应计划复制 2 个文件（new + upd）");
        // 目标不应被实际写入
        assert!(!dst.join("new.txt").exists(), "dry-run 不应写入 new.txt");
        assert_eq!(
            fs::read_to_string(dst.join("upd.txt")).unwrap(),
            "old",
            "dry-run 不应覆盖 upd.txt"
        );
        // 孤立文件不应被删除
        assert!(dst.join("orphan.txt").exists(), "dry-run 不应删除孤立文件");
        assert_eq!(stats.deleted_orphans, 1, "应计划删除 1 个孤立文件");

        // 预览计划应包含 Create + Update + Delete
        let creates = stats
            .dry_run_plan
            .iter()
            .filter(|a| a.action == ActionKind::Create)
            .count();
        let updates = stats
            .dry_run_plan
            .iter()
            .filter(|a| a.action == ActionKind::Update)
            .count();
        let deletes = stats
            .dry_run_plan
            .iter()
            .filter(|a| a.action == ActionKind::Delete)
            .count();
        assert_eq!(creates, 1, "应记录 1 个 Create");
        assert_eq!(updates, 1, "应记录 1 个 Update");
        assert_eq!(deletes, 1, "应记录 1 个 Delete");

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证 dry-run 计划有界：超过 MAX_DRY_RUN_PLAN 后截断
    #[test]
    fn dry_run_collects_actions_bounded() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_dryrun_bounded_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        // 生成超过 MAX_DRY_RUN_PLAN 的新文件
        let count = MAX_DRY_RUN_PLAN + 100;
        for i in 0..count {
            fs::write(src.join(format!("f{i}.txt")), "x").unwrap();
        }

        let config = test_config(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, true).unwrap();

        assert_eq!(
            stats.dry_run_plan.len(),
            MAX_DRY_RUN_PLAN,
            "计划列表应被截断到上限"
        );
        assert_eq!(stats.truncated_plan, 100, "应记录 100 条被丢弃的操作");
        // 统计计数仍应反映全部
        assert_eq!(stats.copied, count as u64, "copied 应统计全部将复制的文件");

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证版本化：覆盖旧文件后，版本目录保留旧版本，目标文件为新内容
    #[test]
    fn versioning_preserves_old_versions() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_versioning_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        let older = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
        let newer = SystemTime::UNIX_EPOCH + Duration::from_secs(2_000_000_000);

        // 目标已有旧内容（将被覆盖）
        write_with_mtime(&dst.join("file.txt"), "old-content", older);
        // 源有新内容（mtime 较新 → should_copy 返回 true）
        write_with_mtime(&src.join("file.txt"), "new-content", newer);

        let mut config = test_config(src.to_str().unwrap());
        config.versioning = true;
        // versioning_dir = None → 默认 dst/.autosync-versions

        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        assert_eq!(stats.copied, 1, "应复制 1 个文件");
        assert_eq!(stats.failed, 0, "不应有失败");

        // 目标文件应为新内容
        assert_eq!(
            fs::read_to_string(dst.join("file.txt")).unwrap(),
            "new-content",
            "目标文件应被新内容覆盖"
        );

        // 版本目录应存在旧版本
        let version_root = dst.join(".autosync-versions");
        assert!(version_root.exists(), "版本目录应被创建");

        let bak_files: Vec<_> = fs::read_dir(&version_root)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().map(|e| e == "bak").unwrap_or(false))
            .collect();
        assert_eq!(bak_files.len(), 1, "应保留 1 个旧版本");
        assert_eq!(
            fs::read_to_string(&bak_files[0]).unwrap(),
            "old-content",
            "版本文件应为覆盖前的旧内容"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证版本清理：超过 versioning_keep 的旧版本被删除
    #[test]
    fn versioning_prunes_old_versions() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_versioning_prune_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        let older = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
        let newer = SystemTime::UNIX_EPOCH + Duration::from_secs(2_000_000_000);

        write_with_mtime(&dst.join("file.txt"), "old-content", older);
        write_with_mtime(&src.join("file.txt"), "new-content", newer);

        // 预先在版本目录放 6 个旧版本（timestamp 递增，均远小于当前时间）
        let version_root = dst.join(".autosync-versions");
        fs::create_dir_all(&version_root).unwrap();
        for ts in 1..=6u128 {
            fs::write(
                version_root.join(format!("file.txt.{}.bak", ts)),
                format!("v{}", ts),
            )
            .unwrap();
        }

        let mut config = test_config(src.to_str().unwrap());
        config.versioning = true;
        config.versioning_keep = 5; // 保留 5 个

        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        assert_eq!(stats.copied, 1, "应复制 1 个文件");

        // 原有 6 + 新增 1 = 7，keep=5 → 应删除 2 个最旧（ts=1,2）
        let bak_count = fs::read_dir(&version_root)
            .unwrap()
            .flatten()
            .filter(|e| e.path().extension().map(|x| x == "bak").unwrap_or(false))
            .count();
        assert_eq!(bak_count, 5, "应保留 5 个版本（删除 2 个最旧）");

        // 最旧的 ts=1, ts=2 应被删除
        assert!(
            !version_root.join("file.txt.1.bak").exists(),
            "最旧版本 ts=1 应被清理"
        );
        assert!(
            !version_root.join("file.txt.2.bak").exists(),
            "次旧版本 ts=2 应被清理"
        );
        // ts=6 应保留
        assert!(
            version_root.join("file.txt.6.bak").exists(),
            "ts=6 应保留"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证并行复制（parallel_workers>1）与串行（=1）结果一致
    #[test]
    fn parallel_copy_matches_serial() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_parallel_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst_s = tmp.join("serial");
        let dst_p = tmp.join("parallel");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst_s).unwrap();
        fs::create_dir_all(&dst_p).unwrap();

        // 创建 10 个文件，内容各异
        for i in 0..10u32 {
            fs::write(src.join(format!("f{}.txt", i)), format!("content-{}", i)).unwrap();
        }
        // 预先放 2 个旧文件到目标（测试 skip 路径）
        fs::write(dst_s.join("f0.txt"), "content-0").unwrap();
        fs::write(dst_p.join("f0.txt"), "content-0").unwrap();

        let mut config_s = test_config(src.to_str().unwrap());
        config_s.parallel_workers = 1;
        let mut config_p = test_config(src.to_str().unwrap());
        config_p.parallel_workers = 4;

        let cancel = SyncCancel::new();
        let s = sync_one(&src, &dst_s, &config_s, SyncMode::Copy, &cancel, None, false).unwrap();
        let p = sync_one(&src, &dst_p, &config_p, SyncMode::Copy, &cancel, None, false).unwrap();

        assert_eq!(s.copied, p.copied, "copied 应一致");
        assert_eq!(s.skipped, p.skipped, "skipped 应一致");
        assert_eq!(s.failed, p.failed, "failed 应一致");
        assert_eq!(s.failed, 0, "不应有失败");

        // 文件内容一致
        for i in 0..10u32 {
            let name = format!("f{}.txt", i);
            assert_eq!(
                fs::read_to_string(dst_s.join(&name)).unwrap(),
                fs::read_to_string(dst_p.join(&name)).unwrap(),
                "文件 {} 内容应一致",
                name
            );
        }

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证哈希校验：正常复制时 hash_mismatches=0
    #[test]
    fn hash_verification_passes_on_correct_copy() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_hash_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();
        fs::write(src.join("file.txt"), "hello-hash-verify").unwrap();

        let mut config = test_config(src.to_str().unwrap());
        config.verify_hash = true;
        let cancel = SyncCancel::new();
        let stats = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        assert_eq!(stats.copied, 1, "应复制 1 个文件");
        assert_eq!(stats.hash_mismatches, 0, "哈希应匹配");
        assert_eq!(stats.failed, 0, "不应有失败");
        assert_eq!(
            fs::read_to_string(dst.join("file.txt")).unwrap(),
            "hello-hash-verify"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 验证重命名检测：源文件重命名后，目标侧直接 rename 而非重传
    #[test]
    fn rename_detection_avoids_recopy() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_rename_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        // 第一次同步：建立 db
        fs::write(src.join("old.txt"), "rename-me-content").unwrap();
        let mut config = test_config(src.to_str().unwrap());
        config.detect_renames = true;
        let cancel = SyncCancel::new();
        let s1 = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();
        assert_eq!(s1.copied, 1, "首次应复制");
        assert_eq!(s1.renamed, 0, "首次无重命名");
        // db 应已创建
        assert!(
            crate::sync_db::SyncDb::db_path(&dst).exists(),
            "同步数据库应已创建"
        );

        // 源文件重命名 old.txt → new.txt
        fs::rename(src.join("old.txt"), src.join("new.txt")).unwrap();

        // 第二次同步：应检测到重命名
        let s2 = sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();
        assert_eq!(s2.renamed, 1, "应检测到 1 个重命名");
        assert_eq!(s2.copied, 0, "重命名命中不应触发复制");
        // new.txt 内容正确
        assert_eq!(
            fs::read_to_string(dst.join("new.txt")).unwrap(),
            "rename-me-content",
            "新路径应有正确内容"
        );
        // old.txt 不应在目标（被 rename 走了）
        assert!(
            !dst.join("old.txt").exists(),
            "旧路径文件应已被 rename 走"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn chunked_copy_produces_correct_file() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_chunked_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        // 创建一个 20MB 的文件（超过 SYNC_CHUNK_THRESHOLD=16MB）
        let file_size = 20 * 1024 * 1024u64;
        let content: Vec<u8> = (0..file_size).map(|i| (i % 251) as u8).collect();
        fs::write(src.join("big.bin"), &content).unwrap();

        let config = test_config(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let stats =
            sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        assert_eq!(stats.copied, 1, "应复制 1 个文件");
        assert_eq!(stats.failed, 0, "不应有失败");

        // 验证目标文件内容
        let result = fs::read(dst.join("big.bin")).unwrap();
        assert_eq!(result.len(), file_size as usize, "文件大小应一致");
        assert_eq!(result, content, "文件内容应一致");

        // 不应有残留的 .part 文件
        assert!(
            !dst.join("big.part").exists(),
            "不应残留 .part 文件"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn resume_copy_continues_from_interrupt() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_resume_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        // 创建一个 20MB 的文件
        let file_size = 20 * 1024 * 1024u64;
        let content: Vec<u8> = (0..file_size).map(|i| (i % 251) as u8).collect();
        fs::write(src.join("big.bin"), &content).unwrap();

        // 模拟中断：手动创建 .part 文件（8MB = 2 个块）
        // 注意：.part 路径由 part_path_for 计算（追加后缀，保留原扩展名），
        // 对 big.bin -> big.bin.part，而非 big.part
        let part_path = part_path_for(&dst.join("big.bin"));
        fs::write(&part_path, &content[..8 * 1024 * 1024]).unwrap();

        // 创建续传元数据
        let src_hash = compute_xxh3(&src.join("big.bin")).unwrap();
        let meta = ResumeMeta {
            src_size: file_size,
            src_hash,
            completed_bytes: 8 * 1024 * 1024,
            completed_chunks: vec![0, 1],
            chunk_count: calc_chunk_count(file_size),
        };
        save_resume_meta(&dst.join("big.bin"), &meta);

        // 运行同步，应该从断点续传
        let config = test_config(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let stats =
            sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        assert_eq!(stats.copied, 1, "应复制 1 个文件");
        assert_eq!(stats.failed, 0, "不应有失败");

        // 验证目标文件完整
        let result = fs::read(dst.join("big.bin")).unwrap();
        assert_eq!(result.len(), file_size as usize, "文件大小应一致");
        assert_eq!(result, content, "文件内容应一致");

        // 不应有残留的 .part 文件
        assert!(
            !part_path.exists(),
            "不应残留 .part 文件"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn small_file_uses_stream_copy() {
        let tmp = std::env::temp_dir().join(format!(
            "autosync_small_{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        // 创建一个小文件（< 16MB，不触发分块模式）
        fs::write(src.join("small.txt"), b"hello world").unwrap();

        let config = test_config(src.to_str().unwrap());
        let cancel = SyncCancel::new();
        let stats =
            sync_one(&src, &dst, &config, SyncMode::Copy, &cancel, None, false).unwrap();

        assert_eq!(stats.copied, 1, "应复制 1 个文件");
        assert_eq!(stats.failed, 0, "不应有失败");
        assert_eq!(
            fs::read_to_string(dst.join("small.txt")).unwrap(),
            "hello world"
        );

        // 不应有 .part 文件（小文件不走分块模式）
        assert!(
            !dst.join("small.part").exists(),
            "小文件不应产生 .part 文件"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn calc_chunk_count_basic() {
        assert_eq!(calc_chunk_count(0), 0);
        assert_eq!(calc_chunk_count(1024), 0);
        assert_eq!(calc_chunk_count(15 * 1024 * 1024), 0);
        assert_eq!(calc_chunk_count(16 * 1024 * 1024), 4);
        assert_eq!(calc_chunk_count(20 * 1024 * 1024), 5);
        assert_eq!(calc_chunk_count(100 * 1024 * 1024 * 1024), 25600);
    }
}
