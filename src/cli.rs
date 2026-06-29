// CLI 子命令分发与实现：init / sync / watch / list / config

use std::path::PathBuf;
use std::sync::Mutex;

use anyhow::{bail, Context, Result};
use indicatif::{ProgressBar, ProgressStyle};

use crate::config::Config;
use crate::sync_engine::{
    available_disk_space, estimate_pending_bytes, format_bytes, sync_one, SyncCancel, SyncMode,
    SyncProgress,
};
use crate::volume_monitor::{list_volumes, watch_volumes_blocking};
use crate::{CliCommand, SyncArgs};

/// 用于避免 watch 模式下并发重复同步的全局锁
static SYNC_LOCK: Mutex<()> = Mutex::new(());

/// CLI 子命令分发入口
pub fn run(cmd: CliCommand) -> Result<()> {
    match cmd {
        CliCommand::Init => run_init(),
        CliCommand::Sync(args) => run_sync(args),
        CliCommand::Watch => run_watch(),
        CliCommand::List => run_list(),
        CliCommand::Config => run_config(),
    }
}

/// 初始化默认配置文件并打印路径
fn run_init() -> Result<()> {
    let path = Config::save_default()?;
    println!("已创建默认配置: {}", path.display());
    Ok(())
}

/// 执行一次同步：加载配置，应用 --source/--target 覆盖，逐目标同步
fn run_sync(args: SyncArgs) -> Result<()> {
    let mut config = Config::load().context("加载配置失败，请先运行 `autosync init`")?;

    if let Some(source) = args.source {
        config.source = source;
    }
    if !args.targets.is_empty() {
        // 命令行 --target 覆盖配置中的 targets（支持多个目标）
        config.targets = args.targets.clone();
    }
    if let Some(variant) = args.variant {
        config.sync_variant = variant;
    }
    if let Some(w) = args.workers {
        config.parallel_workers = w;
    }
    if args.verify_hash {
        config.verify_hash = true;
    }
    if args.detect_renames {
        config.detect_renames = true;
    }

    if config.targets.is_empty() {
        bail!("配置中没有同步目标，请编辑配置或使用 --target 指定");
    }

    // 过滤可达目标
    let mut reachable: Vec<(String, PathBuf)> = Vec::new();
    for target in &config.targets {
        let path = config.resolve_target(target);
        if path.exists() {
            reachable.push((target.clone(), path));
        } else {
            println!("跳过不可达目标: {} ({})", target, path.display());
        }
    }

    if reachable.is_empty() {
        bail!("没有可达的同步目标");
    }

    let source = PathBuf::from(&config.source);
    if !source.exists() {
        bail!("源目录不存在: {}", source.display());
    }

    // 磁盘空间检查：估算待同步字节数，对比目标可用空间
    // 空间不足时打印警告，--yes 跳过交互式确认；交互式终端下要求 y/N
    let mut insufficient: Vec<(String, PathBuf, u64, u64)> = Vec::new();
    for (name, target_path) in &reachable {
        let cancel = SyncCancel::new();
        let required = estimate_pending_bytes(&source, target_path, &config, &cancel);
        match available_disk_space(target_path) {
            Ok(available) => {
                if required > available {
                    insufficient.push((name.clone(), target_path.clone(), required, available));
                } else if required > 0 {
                    println!(
                        "目标 {}：需要 {}，可用 {}（充足）",
                        name,
                        format_bytes(required),
                        format_bytes(available)
                    );
                }
            }
            Err(e) => {
                println!("目标 {} 无法查询可用空间（{}），跳过空间检查", name, e);
            }
        }
    }
    if !insufficient.is_empty() {
        println!();
        println!("⚠ 磁盘空间不足：");
        for (name, _path, required, available) in &insufficient {
            println!(
                "  {}：需要 {}，可用 {}（差 {}）",
                name,
                format_bytes(*required),
                format_bytes(*available),
                format_bytes(required.saturating_sub(*available))
            );
        }
        if args.yes {
            println!("--yes 已指定，继续同步");
        } else {
            print!("是否仍然继续？[y/N] ");
            use std::io::Write;
            let _ = std::io::stdout().flush();
            let mut input = String::new();
            let _ = std::io::stdin().read_line(&mut input);
            if !input.trim().eq_ignore_ascii_case("y") {
                bail!("用户取消同步（磁盘空间不足）");
            }
            println!("继续同步");
        }
    }

    let mut had_failure = false;
    for (name, target_path) in reachable {
        println!("同步到目标: {} ({})", name, target_path.display());

        // 进度条
        let pb = ProgressBar::new(0);
        pb.set_style(
            ProgressStyle::with_template(
                "{spinner:.green} [{elapsed_precise}] [{bar:40.cyan/blue}] {pos}/{len} {msg}",
            )
            .unwrap()
            .progress_chars("=>-"),
        );

        // 转发进度到进度条的线程。使用有界通道(64)提供背压，防止积压。
        let (tx, rx) = crossbeam_channel::bounded::<SyncProgress>(64);
        let pb_clone = pb.clone();
        let forward = std::thread::spawn(move || {
            while let Ok(p) = rx.recv() {
                pb_clone.set_length(p.total);
                pb_clone.set_position(p.processed);
                pb_clone.set_message(p.current_file);
            }
        });

        // 根据命令行 --move 决定模式（默认 Copy）
        let mode = SyncMode::from_str(if args.move_mode { "move" } else { "copy" });
        // 共享取消句柄：Ctrl-C 触发时调用 cancel()，sync_one 在当前文件完成后退出
        let cancel = SyncCancel::new();
        let cancel_for_signal = cancel.clone();
        // 注册 Ctrl-C 处理器（一次触发后自动取消）
        let _ = ctrlc::set_handler(move || {
            cancel_for_signal.cancel();
        });
        let stats = sync_one(&source, &target_path, &config, mode, &cancel, Some(&tx), args.dry_run);
        drop(tx);
        let _ = forward.join();

        match stats {
            Ok(stats) => {
                let mode_label = match mode {
                    SyncMode::Move => "移动",
                    SyncMode::Copy => "复制",
                };
                if stats.dry_run {
                    pb.finish_with_message(format!(
                        "预览完成 ({}): 将复制 {} 跳过 {} 将删除孤立 {}",
                        mode_label, stats.copied, stats.skipped, stats.deleted_orphans
                    ));
                    print_dry_run_summary(&stats);
                } else {
                    pb.finish_with_message(format!(
                        "完成 ({}): 复制 {} 移动 {} 跳过 {} 失败 {}",
                        mode_label, stats.copied, stats.moved, stats.skipped, stats.failed
                    ));
                    if stats.failed > 0 {
                        had_failure = true;
                        for (path, err) in &stats.failures {
                            println!("  失败: {} - {}", path.display(), err);
                        }
                        if stats.truncated_failures > 0 {
                            println!(
                                "  （另有 {} 条失败记录因数量过多未显示）",
                                stats.truncated_failures
                            );
                        }
                    }
                }
            }
            Err(e) => {
                pb.abandon_with_message(format!("错误: {e}"));
                had_failure = true;
            }
        }
    }

    if had_failure {
        bail!("同步过程中存在失败项");
    }
    Ok(())
}

/// 监听卷挂载，自动同步匹配配置的目标，Ctrl-C 优雅退出
fn run_watch() -> Result<()> {
    let config = Config::load().context("加载配置失败，请先运行 `autosync init`")?;
    let source = PathBuf::from(&config.source);
    let config_for_closure = config.clone();

    watch_volumes_blocking(move |name: String| {
        // 避免并发重复同步
        let _guard = match SYNC_LOCK.lock() {
            Ok(g) => g,
            Err(_) => return,
        };

        // 判断该卷是否匹配配置目标
        let name_path = config_for_closure.resolve_target(&name);
        let matched = config_for_closure
            .targets
            .iter()
            .find(|t| **t == name || config_for_closure.resolve_target(t) == name_path);

        let target_str = match matched {
            Some(t) => t,
            None => {
                println!("卷 {} 不在同步目标列表中", name);
                return;
            }
        };

        let target_path = config_for_closure.resolve_target(target_str);
        if !target_path.exists() {
            println!("目标路径不存在: {}", target_path.display());
            return;
        }

        println!("检测到卷挂载: {}，开始同步...", name);
        // watch 模式固定为 Copy 模式（自动触发移动风险高，源文件可能误删）
        let cancel = SyncCancel::new();
        match sync_one(&source, &target_path, &config_for_closure, SyncMode::Copy, &cancel, None, false) {
            Ok(stats) => {
                println!(
                    "同步完成 {}: 复制 {} 跳过 {} 失败 {}",
                    name, stats.copied, stats.skipped, stats.failed
                );
            }
            Err(e) => {
                println!("同步 {} 失败: {e}", name);
            }
        }
    })?;

    println!("已退出监听");
    Ok(())
}

/// 列出当前可用卷，标注匹配配置目标的卷
fn run_list() -> Result<()> {
    let config = Config::load().ok();
    let volumes = list_volumes();
    if volumes.is_empty() {
        println!("未检测到任何卷");
        return Ok(());
    }

    for v in volumes {
        let matched = config
            .as_ref()
            .map(|c| {
                c.targets
                    .iter()
                    .any(|t| t == &v.name || c.resolve_target(t) == v.path)
            })
            .unwrap_or(false);

        let mark = if matched { " [匹配配置]" } else { "" };
        println!("{}\t{}{}", v.name, v.path.display(), mark);
    }
    Ok(())
}

/// 打印当前配置内容与文件路径
fn run_config() -> Result<()> {
    let path = Config::config_path();
    let config = Config::load().context("加载配置失败，请先运行 `autosync init`")?;
    println!("配置文件: {}", path.display());
    let toml = toml::to_string_pretty(&config).context("序列化配置失败")?;
    println!("----");
    println!("{}", toml);
    Ok(())
}

/// 打印 dry-run 预览摘要：按操作类型分组，显示前若干条与统计
fn print_dry_run_summary(stats: &crate::sync_engine::SyncStats) {
    use crate::sync_engine::ActionKind;
    let (mut creates, mut updates, mut deletes) = (0u64, 0u64, 0u64);
    let (mut create_bytes, mut update_bytes, mut delete_bytes) = (0u64, 0u64, 0u64);
    for a in &stats.dry_run_plan {
        match a.action {
            ActionKind::Create => {
                creates += 1;
                create_bytes += a.size;
            }
            ActionKind::Update => {
                updates += 1;
                update_bytes += a.size;
            }
            ActionKind::Delete => {
                deletes += 1;
                delete_bytes += a.size;
            }
        }
    }
    println!("──── 预览摘要 ────");
    println!(
        "新建: {} 个 ({}), 更新: {} 个 ({}), 删除: {} 个 ({})",
        creates,
        format_bytes(create_bytes),
        updates,
        format_bytes(update_bytes),
        deletes,
        format_bytes(delete_bytes)
    );
    if stats.truncated_plan > 0 {
        println!(
            "（另有 {} 条操作因数量过多未列出）",
            stats.truncated_plan
        );
    }
    // 列出前 20 条操作
    let shown = stats.dry_run_plan.iter().take(20);
    for a in shown {
        let tag = match a.action {
            ActionKind::Create => "+ 新建",
            ActionKind::Update => "~ 更新",
            ActionKind::Delete => "- 删除",
        };
        println!("  {} {} ({})", tag, a.path.display(), format_bytes(a.size));
    }
}
