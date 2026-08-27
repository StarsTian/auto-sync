// 手动同步页：勾选可达目标，后台执行同步，展示进度与汇总

use std::path::PathBuf;

use eframe::egui;
use crate::sync_engine::{format_bytes, SyncMode};

use super::AutosyncApp;
use super::theme;
use super::ui_helpers;

pub fn render(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::section_title(ui, "手动同步");
    ui_helpers::section_subtitle(ui, "选择目标并执行同步，支持预览与取消");
    ui.add_space(theme::SP_MD);

    // 保持 sync_targets 与 config.targets 一致
    app.reconcile_sync_targets();

    if app.sync_running {
        // 同步进行中卡片
        ui_helpers::card_with_header(ui, "同步进行中", theme::PRIMARY, |ui| {
            let (copied, skipped, failed) = app.sync_counts;
            let progress = if app.sync_total > 0 {
                app.sync_processed as f32 / app.sync_total as f32
            } else {
                0.0
            };
            let mode_label = if app.sync_mode == SyncMode::Move { "移动" } else { "复制" };
            // 顶部状态行：mode pill + 进度文本
            ui.horizontal(|ui| {
                ui_helpers::status_pill(ui, mode_label, theme::PRIMARY);
                ui.colored_label(
                    theme::TEXT_MUTED,
                    format!("{} / {}", app.sync_processed, app.sync_total),
                );
            });
            ui.add_space(theme::SP_XS);
            // 主色进度条
            ui.add(
                egui::ProgressBar::new(progress)
                    .fill(theme::PRIMARY)
                    .text(format!(
                        "{}%",
                        (progress * 100.0) as u32
                    )),
            );
            ui.add_space(theme::SP_SM);
            // 计数磁贴：复制/跳过/失败
            ui.horizontal(|ui| {
                ui_helpers::stat_tile(ui, "复制", &copied.to_string(), Some(theme::SUCCESS));
                ui_helpers::stat_tile(ui, "跳过", &skipped.to_string(), Some(theme::TEXT_MUTED));
                let fail_color = if failed > 0 {
                    theme::DANGER
                } else {
                    theme::TEXT_PRIMARY
                };
                ui_helpers::stat_tile(ui, "失败", &failed.to_string(), Some(fail_color));
            });
            // 速度和预估时间
            if app.sync_speed > 0.0 {
                ui.add_space(theme::SP_SM);
                ui.horizontal(|ui| {
                    ui_helpers::status_pill(ui, &format!("{:.1} 文件/秒", app.sync_speed), theme::ACCENT);
                    if let Some(eta) = app.sync_eta_secs {
                        let eta_text = if eta >= 3600 {
                            format!("预估剩余 {}时{}分", eta / 3600, (eta % 3600) / 60)
                        } else if eta >= 60 {
                            format!("预估剩余 {}分{}秒", eta / 60, eta % 60)
                        } else {
                            format!("预估剩余 {}秒", eta)
                        };
                        ui_helpers::status_pill(ui, &eta_text, theme::TEXT_MUTED);
                    }
                });
            }
            if !app.sync_current.is_empty() {
                ui.add_space(theme::SP_SM);
                ui.horizontal(|ui| {
                    ui.colored_label(theme::TEXT_MUTED, "当前文件:");
                    egui::ScrollArea::horizontal()
                        .max_width(ui.available_width() - 80.0)
                        .show(ui, |ui| {
                            ui.label(
                                egui::RichText::new(&app.sync_current)
                                    .monospace()
                                    .color(theme::TEXT_SECONDARY)
                                    .size(12.0),
                            );
                        });
                });
            }
            ui.add_space(theme::SP_SM);
            ui.horizontal(|ui| {
                ui.add_enabled(false, egui::Button::new("开始同步"));
                if ui_helpers::danger_button(ui, "⏹ 停止同步").clicked() {
                    app.cancel_sync();
                }
            });
        });
    } else if let Some(items) = app.pending_disk_check.clone() {
        // 磁盘空间不足模态
        let mut open = true;
        ui_helpers::centered_modal(ui.ctx(), "⚠ 磁盘空间不足", &mut open, |ui| {
            ui.colored_label(
                theme::WARN,
                egui::RichText::new("以下目标磁盘空间不足，继续同步可能导致磁盘写满：").size(13.0),
            );
            ui.add_space(theme::SP_SM);
            ui_helpers::striped_grid(
                ui,
                "disk_check_grid",
                &["目标", "需要", "可用"],
                egui::vec2(20.0, theme::SP_XS),
                |ui| {
                    for (name, _path, required, available) in &items {
                        ui.label(
                            egui::RichText::new(name.as_str())
                                .color(theme::TEXT_PRIMARY)
                                .strong(),
                        );
                        ui.colored_label(
                            theme::DANGER,
                            egui::RichText::new(format_bytes(*required)).monospace(),
                        );
                        ui.colored_label(
                            theme::DANGER,
                            egui::RichText::new(format_bytes(*available)).monospace(),
                        );
                        ui.end_row();
                    }
                },
            );
            ui.add_space(theme::SP_MD);
            ui.horizontal(|ui| {
                if ui_helpers::danger_button(ui, "仍然继续").clicked() {
                    app.confirm_sync_after_disk_check();
                }
                if ui.button("取消").clicked() {
                    app.cancel_pending_disk_check();
                }
            });
        });
        if !open {
            app.cancel_pending_disk_check();
        }
    } else {
        // 空闲态：模式选择 + 目标勾选
        ui_helpers::card_with_header(ui, "同步配置", theme::PRIMARY, |ui| {
            ui.horizontal(|ui| {
                ui.colored_label(theme::TEXT_SECONDARY, "同步模式:");
                if ui
                    .selectable_label(app.sync_mode == SyncMode::Copy, "▣ 复制（保留源文件）")
                    .clicked()
                {
                    app.sync_mode = SyncMode::Copy;
                }
                if ui
                    .selectable_label(
                        app.sync_mode == SyncMode::Move,
                        "→ 移动（同步后删除源文件，释放电脑存储）",
                    )
                    .clicked()
                {
                    app.sync_mode = SyncMode::Move;
                }
            });
            if app.sync_mode == SyncMode::Move {
                ui.add_space(theme::SP_XS);
                ui_helpers::status_pill(ui, "移动模式将删除源文件", theme::DANGER);
            }
            // 展示当前同步变体（只读，需在配置页修改）
            let variant = crate::sync_engine::SyncVariant::from_str(&app.config.sync_variant);
            let variant_desc = match variant {
                crate::sync_engine::SyncVariant::Mirror => {
                    "Mirror（镜像）：将删除目标中源已不存在的孤立文件"
                }
                crate::sync_engine::SyncVariant::TwoWay => "TwoWay（双向）：暂同 Update",
                crate::sync_engine::SyncVariant::Update => "Update（更新）：仅复制新/改文件",
            };
            ui.add_space(theme::SP_XS);
            ui.colored_label(
                theme::TEXT_MUTED,
                egui::RichText::new(format!("同步变体: {}", variant_desc)).size(12.0),
            );

            ui.add_space(theme::SP_MD);
            ui_helpers::section_subtitle(ui, "选择目标");
            ui.add_space(theme::SP_XS);
            let mut to_sync: Vec<String> = Vec::new();
            if app.sync_targets.is_empty() {
                ui_helpers::empty_state(ui, "◇", "未配置任何目标，请先到「配置」页添加");
            } else {
                for (name, checked) in app.sync_targets.iter_mut() {
                    let reachable = app.config.resolve_target(name.as_str()).exists();
                    if reachable {
                        ui.checkbox(checked, name.as_str());
                        if *checked {
                            to_sync.push(name.clone());
                        }
                    } else {
                        // 不可达目标加 tooltip 解释原因
                        let r = ui.add_enabled(
                            false,
                            egui::Checkbox::new(checked, format!("{} (不可达)", name)),
                        );
                        r.on_hover_text("路径不存在或卷未挂载");
                    }
                }
            }

            ui.add_space(theme::SP_MD);
            let enabled = !to_sync.is_empty();
            let btn_label = if app.sync_mode == SyncMode::Move {
                format!("开始移动（{} 个目标）", to_sync.len())
            } else {
                format!("开始同步（{} 个目标）", to_sync.len())
            };
            ui.horizontal(|ui| {
                let btn_label = if app.disk_check_estimating {
                    "估算中…".to_string()
                } else {
                    btn_label
                };
                if ui_helpers::primary_button(ui, &btn_label).clicked() && !app.disk_check_estimating {
                    app.start_sync(to_sync.clone());
                }
                // 预览按钮：dry-run，不写入任何文件
                if ui
                    .add_enabled(enabled, egui::Button::new("▸ 预览（不执行）"))
                    .clicked()
                {
                    app.start_preview(to_sync.clone());
                }
            });
        });
    }

    // 同步完成后展示汇总与失败列表
    let mut clear_requested = false;
    if let Some(stats) = &app.sync_stats {
        ui.add_space(theme::SP_MD);
        let header = if stats.dry_run { "上次预览结果" } else { "上次同步结果" };
        let accent = if stats.dry_run { theme::WARN } else { theme::SUCCESS };
        ui_helpers::card_with_header(ui, header, accent, |ui| {
            if let Some(time) = &app.last_sync_time {
                ui_helpers::stat_row(ui, "完成时间", time);
                ui.add_space(theme::SP_SM);
            }
            if stats.cancelled {
                ui_helpers::status_pill(ui, "已被用户终止", theme::DANGER);
                ui.add_space(theme::SP_XS);
            }
            if stats.dry_run {
                ui_helpers::status_pill(ui, "预览模式 · 未写入任何文件", theme::WARN);
                ui.add_space(theme::SP_XS);
            }
            ui.add_space(theme::SP_XS);
            // 关键指标磁贴
            ui.horizontal(|ui| {
                ui_helpers::stat_tile(ui, "复制", &stats.copied.to_string(), Some(theme::SUCCESS));
                ui_helpers::stat_tile(ui, "移动", &stats.moved.to_string(), Some(theme::ACCENT));
                ui_helpers::stat_tile(ui, "跳过", &stats.skipped.to_string(), Some(theme::TEXT_MUTED));
                let fail_color = if stats.failed > 0 {
                    theme::DANGER
                } else {
                    theme::TEXT_PRIMARY
                };
                ui_helpers::stat_tile(ui, "失败", &stats.failed.to_string(), Some(fail_color));
            });
            ui.add_space(theme::SP_SM);
            // 详细统计行
            ui_helpers::stat_row(ui, "共复制字节", &format_bytes(stats.copied_bytes));
            ui_helpers::stat_row(ui, "清空目录", &stats.removed_dirs.to_string());
            if stats.deleted_orphans > 0 {
                ui_helpers::stat_row(
                    ui,
                    "删除孤立",
                    &stats.deleted_orphans.to_string(),
                );
            }
            if stats.renamed > 0 {
                ui_helpers::stat_row(ui, "重命名命中", &stats.renamed.to_string());
            }
            if stats.hash_mismatches > 0 {
                ui_helpers::stat_row(
                    ui,
                    "哈希不匹配",
                    &stats.hash_mismatches.to_string(),
                );
            }

            // Dry-run 预览计划列表
            if stats.dry_run && !stats.dry_run_plan.is_empty() {
                ui.add_space(theme::SP_SM);
                ui.colored_label(theme::TEXT_SECONDARY, "预览操作列表:");
                let plan: Vec<(PathBuf, String)> = stats
                    .dry_run_plan
                    .iter()
                    .map(|a| {
                        let tag = match a.action {
                            crate::sync_engine::ActionKind::Create => "+ 新建",
                            crate::sync_engine::ActionKind::Update => "~ 更新",
                            crate::sync_engine::ActionKind::Delete => "- 删除",
                        };
                        (a.path.clone(), format!("{} ({})", tag, format_bytes(a.size)))
                    })
                    .collect();
                ui_helpers::failure_list(ui, &plan, stats.truncated_plan, 200.0);
            }

            if !stats.dry_run && (stats.truncated_failures > 0 || !app.sync_log.is_empty()) {
                ui.add_space(theme::SP_SM);
                ui.colored_label(theme::TEXT_SECONDARY, "失败列表:");
                // 把 sync_log (Vec<String>) 转成 failure_list 需要的 &[(PathBuf, String)]
                let failures: Vec<(PathBuf, String)> = app
                    .sync_log
                    .iter()
                    .map(|s| (PathBuf::new(), s.clone()))
                    .collect();
                ui_helpers::failure_list(ui, &failures, stats.truncated_failures, 200.0);
            }

            ui.add_space(theme::SP_SM);
            if ui.button("清除结果").clicked() {
                clear_requested = true;
            }
        });
    }
    if clear_requested {
        app.clear_sync_results();
    }
}