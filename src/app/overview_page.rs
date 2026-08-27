// 概览页：展示源目录、目标、挂载卷、监听开关与上次同步摘要

use eframe::egui;

use super::AutosyncApp;
use super::theme;
use super::ui_helpers;
use crate::config::Config;
use crate::logger;
use crate::sync_engine::format_bytes;

pub fn render(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::section_title(ui, "概览");
    ui_helpers::section_subtitle(ui, "查看同步状态与挂载卷信息");
    ui.add_space(theme::SP_MD);

    // 配置缺失引导卡片
    if app.config_missing {
        ui_helpers::card_with_header(ui, "初始化", theme::WARN, |ui| {
            ui.horizontal_wrapped(|ui| {
                ui.colored_label(
                    theme::WARN,
                    egui::RichText::new("⚠ 未检测到配置文件，可生成示例配置或前往「配置」页编辑。")
                        .size(13.0),
                );
            });
            ui.add_space(theme::SP_SM);
            if ui_helpers::primary_button(ui, "生成示例配置").clicked() {
                match Config::save_default() {
                    Ok(path) => {
                        logger::push_log("INFO", &format!("已生成示例配置: {}", path.display()));
                        match Config::load() {
                            Ok(c) => {
                                app.config = c;
                                app.config_missing = false;
                                app.form_source = app.config.source.clone();
                                app.form_targets = app.config.targets.join("\n");
                                app.form_mode = app.config.mode.clone();
                                app.form_exclude = app.config.exclude.join("\n");
                                app.form_delete_orphans = app.config.delete_orphans;
                                app.reconcile_sync_targets();
                            }
                            Err(e) => {
                                logger::push_log("ERROR", &format!("重新加载配置失败: {e}"));
                            }
                        }
                    }
                    Err(e) => {
                        logger::push_log("ERROR", &format!("生成示例配置失败: {e}"));
                    }
                }
            }
        });
        ui.add_space(theme::SP_MD);
    }

    // 基本信息 + 监听状态 合并为一张顶部信息卡
    ui_helpers::card_with_header(ui, "基本信息", theme::PRIMARY, |ui| {
        egui::Grid::new("overview_base_grid")
            .num_columns(2)
            .spacing(egui::vec2(16.0, 8.0))
            .show(ui, |ui| {
                ui_helpers::stat_row(ui, "源目录", &app.config.source);
                ui.end_row();
                ui_helpers::stat_row(ui, "同步模式", &app.config.mode);
                ui.end_row();
                ui_helpers::stat_row(
                    ui,
                    "删除孤立文件",
                    if app.config.delete_orphans { "是" } else { "否" },
                );
                ui.end_row();
                ui_helpers::stat_row(
                    ui,
                    "已配置目标",
                    &format!("{} 个", app.config.targets.len()),
                );
                ui.end_row();
            });
    });

    ui.add_space(theme::SP_MD);

    // 已配置目标列表
    ui_helpers::card_with_header(ui, "已配置目标", theme::PRIMARY, |ui| {
        if app.config.targets.is_empty() {
            ui_helpers::empty_state(ui, "◇", "暂无目标，请前往「配置」页添加");
        } else {
            egui::Grid::new("overview_targets_grid")
                .num_columns(1)
                .spacing(egui::vec2(0.0, 4.0))
                .show(ui, |ui| {
                    for t in &app.config.targets {
                        ui.horizontal(|ui| {
                            // 主色小圆点作为项目符号
                            let (rect, _) = ui.allocate_exact_size(
                                egui::vec2(6.0, 6.0),
                                egui::Sense::hover(),
                            );
                            ui.painter()
                                .circle_filled(rect.center(), 3.0, theme::PRIMARY);
                            ui.add_space(theme::SP_XS);
                            ui.label(
                                egui::RichText::new(t)
                                    .color(theme::TEXT_PRIMARY)
                                    .size(13.0),
                            );
                        });
                        ui.end_row();
                    }
                });
        }
    });

    ui.add_space(theme::SP_MD);

    // 关键指标磁贴：上次同步的复制/跳过/失败
    if let Some(stats) = &app.sync_stats {
        ui_helpers::card_with_header(ui, "上次同步摘要", theme::ACCENT, |ui| {
            if let Some(time) = &app.last_sync_time {
                ui_helpers::stat_row(ui, "完成时间", time);
                ui.add_space(theme::SP_SM);
            }
            ui.horizontal(|ui| {
                ui_helpers::stat_tile(ui, "复制", &stats.copied.to_string(), Some(theme::SUCCESS));
                ui_helpers::stat_tile(ui, "跳过", &stats.skipped.to_string(), Some(theme::TEXT_MUTED));
                let fail_color = if stats.failed > 0 {
                    theme::DANGER
                } else {
                    theme::TEXT_PRIMARY
                };
                ui_helpers::stat_tile(ui, "失败", &stats.failed.to_string(), Some(fail_color));
                ui_helpers::stat_tile(
                    ui,
                    "复制字节",
                    &format_bytes_short(stats.copied_bytes),
                    Some(theme::ACCENT),
                );
            });
            if stats.cancelled {
                ui.add_space(theme::SP_XS);
                ui.colored_label(
                    theme::DANGER,
                    egui::RichText::new("⏹ 同步已被用户终止").size(12.0),
                );
            }
        });
        ui.add_space(theme::SP_MD);
    } else {
        // 无同步历史时显示空状态卡片
        ui_helpers::card_with_header(ui, "上次同步摘要", theme::ACCENT, |ui| {
            ui_helpers::empty_state(ui, "⏱", "尚未进行同步");
        });
        ui.add_space(theme::SP_MD);
    }

    // 当前挂载卷
    ui_helpers::card_with_header(ui, "当前挂载卷", theme::PRIMARY, |ui| {
        if app.volumes.is_empty() {
            ui_helpers::empty_state(ui, "○", "未检测到卷");
        } else {
            ui_helpers::striped_grid(
                ui,
                "overview_volumes_grid",
                &["卷名", "路径", "磁盘空间", "状态"],
                theme::GRID_SPACING,
                |ui| {
                    for v in &app.volumes {
                        ui.label(
                            egui::RichText::new(v.name.as_str())
                                .color(theme::TEXT_PRIMARY)
                                .strong(),
                        );
                        ui.colored_label(
                            theme::TEXT_MUTED,
                            egui::RichText::new(v.path.display().to_string())
                                .monospace()
                                .size(12.0),
                        );
                        // 磁盘空间列
                        match (v.available_space, v.total_space) {
                            (Some(avail), Some(total)) => {
                                let used = total.saturating_sub(avail);
                                let pct = if total > 0 { used as f32 / total as f32 } else { 0.0 };
                                let space_text = format!(
                                    "{} / {} ({:.0}%)",
                                    format_bytes_short(avail),
                                    format_bytes_short(total),
                                    pct * 100.0
                                );
                                let color = if pct > 0.9 {
                                    theme::DANGER
                                } else if pct > 0.7 {
                                    theme::WARN
                                } else {
                                    theme::TEXT_SECONDARY
                                };
                                ui.colored_label(color, egui::RichText::new(space_text).size(12.0));
                            }
                            _ => {
                                ui.colored_label(theme::TEXT_MUTED, "—");
                            }
                        }
                        let matched = app
                            .config
                            .targets
                            .iter()
                            .any(|t| t == &v.name || app.config.resolve_target(t) == v.path);
                        if matched {
                            ui_helpers::status_pill(ui, "已配置", theme::SUCCESS);
                        } else {
                            ui.colored_label(theme::TEXT_MUTED, "—");
                        }
                        ui.end_row();
                    }
                },
            );
        }
    });

    ui.add_space(theme::SP_MD);

    // 自动监听开关
    ui_helpers::card_with_header(ui, "自动监听", theme::ACCENT, |ui| {
        ui.horizontal(|ui| {
            let mut w = app.watching;
            if ui.checkbox(&mut w, "自动监听卷挂载").changed() {
                app.set_watching(w);
            }
            if app.watching {
                ui_helpers::status_pill(ui, "监听中", theme::SUCCESS);
            }
        });
        ui.add_space(theme::SP_XS);
        ui.colored_label(
            theme::TEXT_MUTED,
            egui::RichText::new("开启后，外接卷挂载时将自动触发同步").size(11.0),
        );
    });

    ui.add_space(theme::SP_MD);

    // 定时同步下次运行时间
    if app.config.scheduled_sync_enabled {
        ui_helpers::card_with_header(ui, "定时同步", theme::ACCENT, |ui| {
            let interval_secs = app.config.scheduled_sync_interval_min * 60;
            let next_run = match app.last_scheduled_sync {
                Some(t) => {
                    let elapsed = t.elapsed().as_secs();
                    if elapsed < interval_secs {
                        let remaining = interval_secs - elapsed;
                        Some(format!(
                            "下次同步: {}分{}秒后",
                            remaining / 60,
                            remaining % 60
                        ))
                    } else {
                        Some("即将触发".to_string())
                    }
                }
                None => Some("首次同步: 启动后触发".to_string()),
            };
            if let Some(next) = next_run {
                ui.horizontal(|ui| {
                    ui_helpers::status_pill(ui, "定时同步已启用", theme::SUCCESS);
                    ui.add_space(theme::SP_XS);
                    ui.colored_label(
                        theme::TEXT_MUTED,
                        egui::RichText::new(format!(
                            "间隔 {} 分钟 · {}",
                            app.config.scheduled_sync_interval_min,
                            next
                        ))
                        .size(11.0),
                    );
                });
            }
        });
        ui.add_space(theme::SP_MD);
    }

    ui.add_space(theme::SP_MD);

    // 快速同步按钮
    ui_helpers::card_with_header(ui, "快速同步", theme::PRIMARY, |ui| {
        if app.sync_running {
            ui_helpers::status_pill(ui, "同步进行中...", theme::PRIMARY);
        } else if app.config.targets.is_empty() {
            ui_helpers::empty_state(ui, "◇", "未配置目标，请先到「配置」页添加");
        } else {
            let targets = app.config.targets.clone();
            ui.horizontal_wrapped(|ui| {
                if ui_helpers::primary_button(ui, "⇄ 同步全部目标").clicked() {
                    let all_targets = targets.clone();
                    app.start_sync(all_targets);
                }
                for target in &targets {
                    if ui.button(format!("→ {}", target)).clicked() {
                        app.start_sync(vec![target.clone()]);
                    }
                }
            });
        }
    });

    ui.add_space(theme::SP_MD);

    // 同步历史记录
    ui_helpers::card_with_header(ui, "同步历史", theme::ACCENT, |ui| {
        if app.sync_history.is_empty() {
            ui_helpers::empty_state(ui, "⏱", "暂无同步记录");
        } else {
            ui.horizontal(|ui| {
                ui_helpers::stat_row(ui, "记录数", &app.sync_history.len().to_string());
                if ui.button("清除历史").clicked() {
                    app.clear_sync_history();
                }
            });
            ui.add_space(theme::SP_XS);
            ui_helpers::striped_grid(
                ui,
                "sync_history_grid",
                &["时间", "复制", "跳过", "失败", "数据量", "目标"],
                theme::GRID_SPACING,
                |ui| {
                    for entry in app.sync_history.iter().rev() {
                        ui.label(
                            egui::RichText::new(entry.time.as_str())
                                .color(theme::TEXT_PRIMARY)
                                .size(12.0),
                        );
                        ui.colored_label(theme::SUCCESS, entry.copied.to_string());
                        ui.colored_label(theme::TEXT_MUTED, entry.skipped.to_string());
                        let fail_color = if entry.failed > 0 { theme::DANGER } else { theme::TEXT_MUTED };
                        ui.colored_label(fail_color, entry.failed.to_string());
                        ui.colored_label(
                            theme::ACCENT,
                            egui::RichText::new(format_bytes_short(entry.copied_bytes)).size(12.0),
                        );
                        let targets_text = entry.targets.join(", ");
                        ui.colored_label(
                            theme::TEXT_MUTED,
                            egui::RichText::new(if targets_text.chars().count() > 30 {
                                format!("{}...", targets_text.chars().take(30).collect::<String>())
                            } else {
                                targets_text
                            }).size(11.0),
                        );
                        ui.end_row();
                    }
                },
            );
        }
    });

    ui.add_space(theme::SP_MD);

    // 版本更新检查
    app.check_for_update();
    ui_helpers::card_with_header(ui, "版本更新", theme::PRIMARY, |ui| {
        // 正在下载时优先显示下载进度
        if app.update_download_rx.is_some() || app.update_download_progress.is_some() {
            if let Some((downloaded, total)) = &app.update_download_progress {
                let pct = if *total > 0 { *downloaded as f32 / *total as f32 } else { 0.0 };
                ui.horizontal(|ui| {
                    ui_helpers::status_pill(ui, "下载中", theme::PRIMARY);
                    ui.colored_label(
                        theme::TEXT_MUTED,
                        egui::RichText::new(format!(
                            "{} / {} ({:.0}%)",
                            format_bytes(*downloaded),
                            format_bytes(*total),
                            pct * 100.0
                        )).size(12.0),
                    );
                });
                ui.add_space(theme::SP_XS);
                let progress_bar = egui::ProgressBar::new(pct)
                    .show_percentage()
                    .desired_width(ui.available_width());
                ui.add(progress_bar);
            }
        } else if let Some(path) = &app.update_download_path {
            // 下载完成
            ui.horizontal(|ui| {
                ui_helpers::status_pill(ui, "下载完成", theme::SUCCESS);
                ui.colored_label(
                    theme::TEXT_MUTED,
                    egui::RichText::new(path.file_name().unwrap_or_default().to_string_lossy()).size(12.0),
                );
            });
            ui.add_space(theme::SP_XS);
            ui.horizontal(|ui| {
                if ui_helpers::primary_button(ui, "打开文件").clicked() {
                    if let Err(e) = crate::updater::reveal_in_file_manager(path) {
                        logger::push_log("ERROR", &format!("打开文件失败: {e}"));
                    }
                }
                if ui_helpers::primary_button(ui, "安装更新").clicked() {
                    if let Err(e) = open::that(path) {
                        logger::push_log("ERROR", &format!("打开安装包失败: {e}"));
                    }
                }
            });
        } else if let Some(err) = &app.update_download_error {
            // 下载失败
            ui.horizontal(|ui| {
                ui_helpers::status_pill(ui, "下载失败", theme::DANGER);
                ui.colored_label(theme::TEXT_MUTED, egui::RichText::new(err.as_str()).size(11.0));
            });
            ui.add_space(theme::SP_XS);
            if ui_helpers::primary_button(ui, "重试").clicked() {
                app.update_download_error = None;
                // 重新检查并触发下载
                app.update_status = None;
                app.last_update_check = None;
                app.check_for_update();
            }
        } else if app.update_check_rx.is_some() {
            ui.horizontal(|ui| {
               ui_helpers::status_pill(ui, "检查中...", theme::TEXT_MUTED);
            });
        } else if let Some(status) = &app.update_status {
            match status {
                Ok(crate::updater::UpdateStatus::UpToDate) => {
                    ui.horizontal(|ui| {
                        ui_helpers::status_pill(ui, "已是最新", theme::SUCCESS);
                        ui.colored_label(
                            theme::TEXT_MUTED,
                            egui::RichText::new(format!("v{}", env!("CARGO_PKG_VERSION"))).size(12.0),
                        );
                    });
                }
                Ok(crate::updater::UpdateStatus::NewVersion { tag, url, changelog, download_asset }) => {
                    ui.horizontal(|ui| {
                        ui_helpers::status_pill(ui, "有新版本", theme::WARN);
                        ui.colored_label(
                            theme::TEXT_PRIMARY,
                            egui::RichText::new(tag).strong().size(13.0),
                        );
                    });
                    // 显示 changelog 摘要（前 200 字符）
                    if !changelog.is_empty() {
                        ui.add_space(theme::SP_XS);
                        let summary = if changelog.chars().count() > 200 {
                            format!("{}...", changelog.chars().take(200).collect::<String>())
                        } else {
                            changelog.clone()
                        };
                        ui.colored_label(
                            theme::TEXT_MUTED,
                            egui::RichText::new(summary).size(11.0),
                        );
                    }
                    ui.add_space(theme::SP_XS);
                    // 提前提取 asset 和 url，避免借用冲突
                    let asset_clone = download_asset.clone();
                    let url_clone = url.clone();
                    ui.horizontal(|ui| {
                        if let Some(asset) = &asset_clone {
                            if ui_helpers::primary_button(ui, "下载更新").clicked() {
                                app.start_update_download(asset.clone());
                            }
                            ui.colored_label(
                                theme::TEXT_MUTED,
                                egui::RichText::new(format_bytes(asset.size)).size(11.0),
                            );
                        }
                        if ui_helpers::primary_button(ui, "前往网页").clicked() {
                            if let Err(e) = open::that(&url_clone) {
                                logger::push_log("ERROR", &format!("打开链接失败: {e}"));
                            }
                        }
                    });
                }
                Err(e) => {
                    ui.horizontal(|ui| {
                        ui_helpers::status_pill(ui, "检查失败", theme::DANGER);
                        ui.colored_label(
                            theme::TEXT_MUTED,
                            egui::RichText::new(e).size(11.0),
                        );
                    });
                }
            }
        } else {
            ui.horizontal(|ui| {
                ui.colored_label(
                    theme::TEXT_MUTED,
                    egui::RichText::new(format!("当前版本 v{}", env!("CARGO_PKG_VERSION"))).size(12.0),
                );
                if ui_helpers::primary_button(ui, "检查更新").clicked() {
                    app.update_status = None;
                    app.last_update_check = None;
                    app.check_for_update();
                }
            });
        }
    });
}

/// 字节数简短格式：如 1.2 GB / 345 MB，避免磁贴里数字过长。
fn format_bytes_short(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KB", "MB", "GB", "TB"];
    let mut v = bytes as f64;
    let mut i = 0;
    while v >= 1024.0 && i < UNITS.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{} {}", bytes, UNITS[0])
    } else {
        format!("{:.1} {}", v, UNITS[i])
    }
}