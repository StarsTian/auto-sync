// 空间清理：目录扫描、大文件查找、跨设备移动/删除文件
//
// 设计原则（与 sync_engine 保持一致）：
// - 文件遍历流式（O(1) 内存），不预先收集所有文件路径到 Vec
// - 进度经有界 channel + try_send 背压，每 100ms 上报一次，通道满时丢帧不阻塞
// - 复用 sync_engine::copy_file_bypass_cache（1MB thread_local 缓冲 + macOS F_NOCACHE/F_RDAHEAD）
// - Move 模式删除源文件仅在复制成功且目标文件验证存在后执行
// - 取消时当前正在复制的文件会跑完，下一个文件开始前退出；取消时当前文件即使
//   复制成功也不删源，保留"复制成功才删除源"的安全保证

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use anyhow::Result;
use crossbeam_channel::Sender;
use walkdir::WalkDir;

use crate::sync_engine::{push_failure_bounded, SyncCancel};

/// 进度上报节流间隔：100ms
const PROGRESS_INTERVAL: Duration = Duration::from_millis(100);

/// 文件夹大小统计
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct FolderSize {
    pub path: PathBuf,
    pub size: u64,
    pub file_count: u64,
}

/// 大文件信息
#[derive(Debug, Clone)]
pub struct LargeFile {
    pub path: PathBuf,
    pub size: u64,
    pub modified: Option<SystemTime>,
}

/// 扫描进度
#[derive(Debug, Clone)]
pub struct ScanProgress {
    pub current_path: String,
    pub files_scanned: u64,
    pub bytes_scanned: u64,
}

/// 移动/删除统计
#[derive(Debug, Clone, Default)]
pub struct MoveStats {
    pub moved: u64,
    pub failed: u64,
    pub cancelled: bool,
    pub failures: Vec<(PathBuf, String)>,
    /// 因超过上限被丢弃的失败记录数（failures 满后继续失败会计入此处，避免 OOM）
    pub truncated_failures: u64,
}

#[derive(Debug, Clone, Default)]
pub struct DeleteStats {
    pub deleted: u64,
    pub failed: u64,
    pub failures: Vec<(PathBuf, String)>,
    /// 因超过上限被丢弃的失败记录数（failures 满后继续失败会计入此处，避免 OOM）
    pub truncated_failures: u64,
}

/// 流式扫描 `root` 的每个直接子目录，递归累计其下所有文件大小与文件数，
/// 按大小降序返回 Top-N。不应用任何排除规则。
///
/// 进度经有界 channel + try_send 背压，每 100ms 上报一次。
/// 支持取消：cancel 触发后尽快退出，返回已扫描的部分结果（或空）。
pub fn scan_largest_folders(
    root: &Path,
    top_n: usize,
    cancel: &SyncCancel,
    progress_tx: Option<&Sender<ScanProgress>>,
) -> Result<Vec<FolderSize>> {
    let mut folders: Vec<FolderSize> = Vec::new();

    // 预先检查取消：若已取消直接返回空结果
    if cancel.is_cancelled() {
        return Ok(folders);
    }

    // 列出 root 的直接子目录（仅目录，跳过文件）
    let entries = std::fs::read_dir(root)?;

    let mut files_scanned: u64 = 0;
    let mut bytes_scanned: u64 = 0;
    let mut last_progress = Instant::now();

    for entry in entries {
        // 每次迭代前检查取消
        if cancel.is_cancelled() {
            break;
        }
        let entry = match entry {
            Ok(e) => e,
            Err(_) => continue,
        };
        let path = entry.path();
        // 仅处理目录，跳过文件
        if !path.is_dir() {
            continue;
        }

        let mut size: u64 = 0;
        let mut file_count: u64 = 0;

        // 流式遍历该子目录，不预先收集所有路径
        for sub_entry in WalkDir::new(&path).follow_links(false) {
            // 每个条目前检查取消
            if cancel.is_cancelled() {
                break;
            }
            let sub_entry = match sub_entry {
                Ok(e) => e,
                Err(_) => continue,
            };
            if !sub_entry.file_type().is_file() {
                continue;
            }
            // 读取文件大小（walkdir 的 metadata 不额外 stat）
            if let Ok(meta) = sub_entry.metadata() {
                let len = meta.len();
                size = size.saturating_add(len);
                file_count += 1;
                files_scanned += 1;
                bytes_scanned = bytes_scanned.saturating_add(len);
            }

            // 节流发送进度：try_send 背压，通道满时丢帧不阻塞
            if let Some(tx) = progress_tx {
                let now = Instant::now();
                if now.duration_since(last_progress) >= PROGRESS_INTERVAL {
                    last_progress = now;
                    let _ = tx.try_send(ScanProgress {
                        current_path: sub_entry.path().to_string_lossy().to_string(),
                        files_scanned,
                        bytes_scanned,
                    });
                }
            }
        }

        folders.push(FolderSize {
            path: path.clone(),
            size,
            file_count,
        });

        // 子目录内部因取消 break 后，外层也要退出
        if cancel.is_cancelled() {
            break;
        }
    }

    // 按 size 降序排序，取前 top_n
    folders.sort_by_key(|a| std::cmp::Reverse(a.size));
    folders.truncate(top_n);

    Ok(folders)
}

/// 流式遍历 `root` 下所有文件，返回 Top-N 大文件（按大小降序）。
/// 用 Vec 维护大小为 top_n 的候选集，内存 O(top_n)，与总文件数无关。
pub fn scan_largest_files(
    root: &Path,
    top_n: usize,
    cancel: &SyncCancel,
    progress_tx: Option<&Sender<ScanProgress>>,
) -> Result<Vec<LargeFile>> {
    let mut top: Vec<LargeFile> = Vec::new();

    // 预先检查取消
    if cancel.is_cancelled() {
        return Ok(top);
    }

    let mut files_scanned: u64 = 0;
    let mut bytes_scanned: u64 = 0;
    let mut last_progress = Instant::now();

    for entry in WalkDir::new(root).follow_links(false) {
        if cancel.is_cancelled() {
            break;
        }
        let entry = match entry {
            Ok(e) => e,
            Err(_) => continue,
        };
        if !entry.file_type().is_file() {
            continue;
        }
        let path = entry.path().to_path_buf();
        let meta = match entry.metadata() {
            Ok(m) => m,
            Err(_) => continue,
        };
        let size = meta.len();
        let modified = meta.modified().ok();

        files_scanned += 1;
        bytes_scanned = bytes_scanned.saturating_add(size);

        // 维护 Top-N：未满直接加入；满则替换最小项
        if top.len() < top_n {
            top.push(LargeFile {
                path: path.clone(),
                size,
                modified,
            });
        } else if top_n > 0 {
            // 找到当前候选集中最小的那个
            let min_idx = top
                .iter()
                .enumerate()
                .min_by_key(|(_, f)| f.size)
                .map(|(i, _)| i);
            if let Some(idx) = min_idx {
                if size > top[idx].size {
                    top[idx] = LargeFile {
                        path: path.clone(),
                        size,
                        modified,
                    };
                }
            }
        }

        // 节流发送进度
        if let Some(tx) = progress_tx {
            let now = Instant::now();
            if now.duration_since(last_progress) >= PROGRESS_INTERVAL {
                last_progress = now;
                let _ = tx.try_send(ScanProgress {
                    current_path: path.to_string_lossy().to_string(),
                    files_scanned,
                    bytes_scanned,
                });
            }
        }
    }

    // 按 size 降序排序
    top.sort_by_key(|a| std::cmp::Reverse(a.size));

    Ok(top)
}

/// 跨设备安全移动多个文件到 `dest_dir`。
///
/// 对每个文件：复制到 `dest_dir/<filename>`（冲突追加 `_1`/`_2` 后缀），
/// 复制成功且目标验证存在后删除源文件。复制过程复用
/// `sync_engine::copy_file_bypass_cache`（1MB thread_local 缓冲 + macOS F_NOCACHE）。
///
/// 支持取消：当前文件跑完，取消时不删源。
pub fn move_files(
    files: &[PathBuf],
    dest_dir: &Path,
    cancel: &SyncCancel,
    progress_tx: Option<&Sender<ScanProgress>>,
) -> MoveStats {
    let mut stats = MoveStats::default();

    // 确保目标目录存在
    if let Err(e) = std::fs::create_dir_all(dest_dir) {
        for src in files {
            stats.failed += 1;
            push_failure_bounded(
                &mut stats.failures,
                &mut stats.truncated_failures,
                src.clone(),
                format!("创建目标目录失败: {e}"),
            );
        }
        return stats;
    }

    let mut bytes_scanned: u64 = 0;
    let mut last_progress = Instant::now();

    for (files_scanned, src) in (0_u64..).zip(files.iter()) {
        // 每个文件开始前检查取消
        if cancel.is_cancelled() {
            stats.cancelled = true;
            break;
        }

        // 提前读取源文件大小，用于进度上报。
        // move 模式下复制成功后会删除源文件，删除后再读 metadata 会失败，
        // 导致 bytes_scanned 不再累加、进度条停滞（P1）。
        let src_size = std::fs::metadata(src).map(|m| m.len()).unwrap_or(0);

        // 计算目标路径，处理文件名冲突
        let dst = resolve_unique_path(dest_dir, src);

        // 复制文件（复用 sync_engine 的 1MB thread_local 缓冲）
        match crate::sync_engine::copy_file_bypass_cache(src, &dst) {
            Ok(()) => {
                // 复制成功后再次检查取消：若已取消则不删源，break
                if cancel.is_cancelled() {
                    stats.cancelled = true;
                    break;
                }
                // 验证目标文件可读且大小匹配后删除源文件（M6：避免 exists 与 remove 间 TOCTOU）
                let dst_ok = std::fs::metadata(&dst)
                    .map(|m| m.len() == src_size)
                    .unwrap_or(false);
                if dst_ok {
                    match std::fs::remove_file(src) {
                        Ok(()) => stats.moved += 1,
                        Err(e) => {
                            stats.failed += 1;
                            push_failure_bounded(
                                &mut stats.failures,
                                &mut stats.truncated_failures,
                                src.clone(),
                                format!("删除源文件失败: {e}"),
                            );
                        }
                    }
                } else {
                    stats.failed += 1;
                    push_failure_bounded(
                        &mut stats.failures,
                        &mut stats.truncated_failures,
                        src.clone(),
                        "目标文件复制后不存在".to_string(),
                    );
                }
            }
            Err(e) => {
                stats.failed += 1;
                push_failure_bounded(
                    &mut stats.failures,
                    &mut stats.truncated_failures,
                    src.clone(),
                    format!("复制失败: {e}"),
                );
            }
        }

        // 进度上报
        bytes_scanned = bytes_scanned.saturating_add(src_size);
        if let Some(tx) = progress_tx {
            let now = Instant::now();
            if now.duration_since(last_progress) >= PROGRESS_INTERVAL {
                last_progress = now;
                let _ = tx.try_send(ScanProgress {
                    current_path: src.to_string_lossy().to_string(),
                    files_scanned: files_scanned + 1,
                    bytes_scanned,
                });
            }
        }
    }

    stats
}

/// 逐个删除文件，失败项收集到 `failures`。
pub fn delete_files(files: &[PathBuf]) -> DeleteStats {
    let mut stats = DeleteStats::default();
    for f in files {
        match std::fs::remove_file(f) {
            Ok(()) => stats.deleted += 1,
            Err(e) => {
                stats.failed += 1;
                push_failure_bounded(
                    &mut stats.failures,
                    &mut stats.truncated_failures,
                    f.clone(),
                    format!("{e}"),
                );
            }
        }
    }
    stats
}

/// 逐个递归删除文件夹（含其下所有内容），失败项收集到 `failures`。
/// 用于空间清理页「直接删除整个文件夹」场景。
pub fn delete_folders(dirs: &[PathBuf]) -> DeleteStats {
    let mut stats = DeleteStats::default();
    for d in dirs {
        match std::fs::remove_dir_all(d) {
            Ok(()) => stats.deleted += 1,
            Err(e) => {
                stats.failed += 1;
                push_failure_bounded(
                    &mut stats.failures,
                    &mut stats.truncated_failures,
                    d.clone(),
                    format!("{e}"),
                );
            }
        }
    }
    stats
}

/// 计算目标路径：`dest_dir/<filename>`，若已存在则追加 `_1`、`_2`... 直到不冲突。
/// 后缀插入到 stem 与扩展名之间，如 `file.txt` → `file_1.txt`。
fn resolve_unique_path(dest_dir: &Path, src: &Path) -> PathBuf {
    let file_name = match src.file_name() {
        Some(n) => n,
        None => return dest_dir.join(src),
    };

    let candidate = dest_dir.join(file_name);
    if !candidate.exists() {
        return candidate;
    }

    // 分离 stem 与扩展名
    let stem = Path::new(file_name)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("file");
    let ext = Path::new(file_name)
        .extension()
        .and_then(|s| s.to_str());

    let mut n = 1usize;
    loop {
        let new_name = match ext {
            Some(e) => format!("{}_{}.{}", stem, n, e),
            None => format!("{}_{}", stem, n),
        };
        let candidate = dest_dir.join(&new_name);
        if !candidate.exists() {
            return candidate;
        }
        n += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync_engine::SyncCancel;
    use std::fs;
    use std::time::SystemTime;

    /// 生成唯一的临时目录路径，避免并发测试互相干扰
    fn unique_tmp(prefix: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "autosync_space_{}_{}",
            prefix,
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    /// 写入指定字节数的文件（用 'x' 填充），保证文件大小精确
    fn write_bytes(path: &Path, size: usize) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, vec![b'x'; size]).unwrap();
    }

    /// 测试 1：scan_largest_folders 累计子目录大小并按降序排序
    #[test]
    fn scan_largest_folders_accumulates_sizes_and_sorts() {
        let root = unique_tmp("folders");
        // big/ 放 3 个 100 字节文件（共 300）
        write_bytes(&root.join("big").join("f1"), 100);
        write_bytes(&root.join("big").join("f2"), 100);
        write_bytes(&root.join("big").join("f3"), 100);
        // mid/ 放 2 个 50 字节文件（共 100）
        write_bytes(&root.join("mid").join("f1"), 50);
        write_bytes(&root.join("mid").join("f2"), 50);
        // small/ 放 1 个 10 字节文件
        write_bytes(&root.join("small").join("f1"), 10);

        let cancel = SyncCancel::new();
        let result = scan_largest_folders(&root, 10, &cancel, None).unwrap();

        assert_eq!(result.len(), 3, "应返回 3 个子目录");

        // 验证顺序：big, mid, small
        let names: Vec<_> = result
            .iter()
            .map(|f| f.path.file_name().and_then(|n| n.to_str()).unwrap_or(""))
            .collect();
        assert_eq!(names, vec!["big", "mid", "small"], "应按大小降序排序");

        // 验证累计大小
        assert_eq!(result[0].size, 300, "big 应为 300 字节");
        assert_eq!(result[0].file_count, 3, "big 应有 3 个文件");
        assert_eq!(result[1].size, 100, "mid 应为 100 字节");
        assert_eq!(result[1].file_count, 2, "mid 应有 2 个文件");
        assert_eq!(result[2].size, 10, "small 应为 10 字节");
        assert_eq!(result[2].file_count, 1, "small 应有 1 个文件");

        let _ = fs::remove_dir_all(&root);
    }

    /// 测试 2：scan_largest_files 返回 Top-N 并按降序
    #[test]
    fn scan_largest_files_returns_top_n() {
        let root = unique_tmp("files");
        // 5 个不同大小文件：10, 20, 30, 40, 50
        write_bytes(&root.join("a"), 10);
        write_bytes(&root.join("b"), 20);
        write_bytes(&root.join("c"), 30);
        write_bytes(&root.join("d"), 40);
        write_bytes(&root.join("e"), 50);

        let cancel = SyncCancel::new();
        let result = scan_largest_files(&root, 3, &cancel, None).unwrap();

        assert_eq!(result.len(), 3, "应返回 Top-3");
        // 降序：50, 40, 30
        assert_eq!(result[0].size, 50, "最大应为 50");
        assert_eq!(result[1].size, 40, "第二应为 40");
        assert_eq!(result[2].size, 30, "第三应为 30");
        // 验证 path 与 modified 字段（同时消除 dead_code 警告）
        assert!(result[0].path.exists(), "path 应指向真实文件");
        assert!(
            result[0].modified.is_some(),
            "modified 应为 Some（文件刚创建）"
        );

        let _ = fs::remove_dir_all(&root);
    }

    /// 测试 3：move_files 复制后删除源文件
    #[test]
    fn move_files_copies_then_deletes_source() {
        let tmp = unique_tmp("move_basic");
        let src_dir = tmp.join("src");
        let dest_dir = tmp.join("dest");
        fs::create_dir_all(&src_dir).unwrap();
        fs::create_dir_all(&dest_dir).unwrap();

        let f1 = src_dir.join("a.txt");
        let f2 = src_dir.join("b.txt");
        fs::write(&f1, "alpha").unwrap();
        fs::write(&f2, "beta").unwrap();

        let cancel = SyncCancel::new();
        let stats = move_files(&[f1.clone(), f2.clone()], &dest_dir, &cancel, None);

        assert_eq!(stats.moved, 2, "应移动 2 个文件");
        assert_eq!(stats.failed, 0, "不应有失败");
        assert!(!stats.cancelled, "不应被取消");
        // 源文件应已删除
        assert!(!f1.exists(), "源 a.txt 应已删除");
        assert!(!f2.exists(), "源 b.txt 应已删除");
        // 目标文件应存在
        assert!(dest_dir.join("a.txt").exists(), "目标 a.txt 应存在");
        assert!(dest_dir.join("b.txt").exists(), "目标 b.txt 应存在");
        // 内容一致
        assert_eq!(fs::read_to_string(dest_dir.join("a.txt")).unwrap(), "alpha");
        assert_eq!(fs::read_to_string(dest_dir.join("b.txt")).unwrap(), "beta");

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 测试 4：move_files 处理文件名冲突，追加 _1 后缀
    #[test]
    fn move_files_handles_name_collision() {
        let tmp = unique_tmp("move_collide");
        let src_dir = tmp.join("src");
        let dest_dir = tmp.join("dest");
        fs::create_dir_all(&src_dir).unwrap();
        fs::create_dir_all(&dest_dir).unwrap();

        // dest 已有一个同名文件 a.txt
        fs::write(dest_dir.join("a.txt"), "existing").unwrap();
        // 源文件也叫 a.txt
        let src_file = src_dir.join("a.txt");
        fs::write(&src_file, "new-content").unwrap();

        let cancel = SyncCancel::new();
        let stats = move_files(std::slice::from_ref(&src_file), &dest_dir, &cancel, None);

        assert_eq!(stats.moved, 1, "应移动 1 个文件");
        assert_eq!(stats.failed, 0, "不应有失败");
        // 源文件应已删除
        assert!(!src_file.exists(), "源文件应已删除");
        // 原有文件保留
        assert!(dest_dir.join("a.txt").exists(), "原有 a.txt 应保留");
        assert_eq!(
            fs::read_to_string(dest_dir.join("a.txt")).unwrap(),
            "existing"
        );
        // 新文件应追加 _1 后缀
        assert!(
            dest_dir.join("a_1.txt").exists(),
            "冲突时应生成 a_1.txt"
        );
        assert_eq!(
            fs::read_to_string(dest_dir.join("a_1.txt")).unwrap(),
            "new-content"
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 测试 5：delete_files 删除文件
    #[test]
    fn delete_files_removes_files() {
        let tmp = unique_tmp("delete");
        fs::create_dir_all(&tmp).unwrap();
        let f1 = tmp.join("a.txt");
        let f2 = tmp.join("b.txt");
        fs::write(&f1, "x").unwrap();
        fs::write(&f2, "y").unwrap();

        let stats = delete_files(&[f1.clone(), f2.clone()]);

        assert_eq!(stats.deleted, 2, "应删除 2 个文件");
        assert_eq!(stats.failed, 0, "不应有失败");
        assert!(!f1.exists(), "a.txt 应已删除");
        assert!(!f2.exists(), "b.txt 应已删除");

        let _ = fs::remove_dir_all(&tmp);
    }

    /// 测试 6：预触发 cancel 后 scan_largest_folders 返回空 Vec
    #[test]
    fn cancel_scan_returns_empty() {
        let root = unique_tmp("cancel");
        // 构造 1 个子目录放 1 个文件，确保非空场景下取消仍返回空
        write_bytes(&root.join("sub").join("f1"), 100);

        let cancel = SyncCancel::new();
        cancel.cancel(); // 预先触发取消

        let result = scan_largest_folders(&root, 10, &cancel, None).unwrap();
        assert!(
            result.is_empty(),
            "预取消时应返回空 Vec，实际长度 {}",
            result.len()
        );

        let _ = fs::remove_dir_all(&root);
    }
}
