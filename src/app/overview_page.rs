// 概览页：展示源目录、目标、挂载卷、监听开关与上次同步摘要

use eframe::egui;

use super::AutosyncApp;
use super::theme;
use super::ui_helpers;
use crate::config::Config;
use crate::logger;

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
                &["卷名", "路径", "状态"],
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
