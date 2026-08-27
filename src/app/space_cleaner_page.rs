// 空间清理页：扫描磁盘大文件夹/大文件，支持移动到外接磁盘或删除

use eframe::egui;
use std::path::PathBuf;
use walkdir::WalkDir;

use super::AutosyncApp;
use super::theme;
use super::ui_helpers;
use crate::sync_engine::format_bytes;
use crate::volume_monitor::list_volumes;

pub fn render(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::section_title(ui, "空间清理");
    ui_helpers::section_subtitle(ui, "扫描大文件夹与大文件，支持移动或删除");
    ui.add_space(theme::SP_MD);

    // === 扫描输入卡片 ===
    ui_helpers::card_with_header(ui, "扫描路径", theme::PRIMARY, |ui| {
        ui.horizontal(|ui| {
            ui.add(
                egui::TextEdit::singleline(&mut app.space_scan_root).desired_width(400.0),
            );
            if ui.button("浏览…").clicked() {
                if let Some(p) = rfd::FileDialog::new().pick_folder() {
                    app.space_scan_root = p.display().to_string();
                }
            }
        });

        // 路径快捷信息
        if !app.space_scan_root.is_empty() {
            let root = std::path::PathBuf::from(&app.space_scan_root);
            if root.exists() {
                let now = std::time::Instant::now();
                let need_recompute = match &app.space_quick_stats_cache {
                    Some((cached_path, _, ts)) => {
                        cached_path != &app.space_scan_root || now.duration_since(*ts).as_millis() > 2000
                    }
                    None => true,
                };
                if need_recompute {
                    let result = quick_dir_stats(&root);
                    app.space_quick_stats_cache = Some((app.space_scan_root.clone(), result, now));
                }
                let (quick_count, quick_size) = app.space_quick_stats_cache.as_ref().map(|(_, r, _)| *r).unwrap_or((0, 0));
                if quick_count > 0 {
                    ui.add_space(theme::SP_XS);
                    ui.colored_label(
                        theme::TEXT_MUTED,
                        egui::RichText::new(format!(
                            "📊 约 {} 个文件 · {}",
                            quick_count,
                            format_bytes(quick_size)
                        ))
                        .size(11.0),
                    );
                }
            } else {
                ui.add_space(theme::SP_XS);
                ui.colored_label(
                    theme::WARN,
                    egui::RichText::new("路径不存在").size(11.0),
                );
            }
        }

        ui.add_space(theme::SP_SM);

        if app.space_scan_running {
            // 扫描中：进度文本拆两行，current_path 用 monospace + 横向滚动避免撑爆
            ui.horizontal(|ui| {
                ui_helpers::status_pill(ui, "扫描中", theme::WARN);
                ui_helpers::stat_tile(
                    ui,
                    "已扫描文件",
                    &app.space_scan_files_scanned.to_string(),
                    Some(theme::ACCENT),
                );
                ui_helpers::stat_tile(
                    ui,
                    "已扫描字节",
                    &format_bytes(app.space_scan_bytes_scanned),
                    Some(theme::PRIMARY),
                );
            });
            if !app.space_scan_current.is_empty() {
                ui.add_space(theme::SP_XS);
                ui.horizontal(|ui| {
                    ui.colored_label(theme::TEXT_MUTED, "当前:");
                    egui::ScrollArea::horizontal()
                        .max_width(ui.available_width() - 60.0)
                        .show(ui, |ui| {
                            ui.label(
                                egui::RichText::new(&app.space_scan_current)
                                    .monospace()
                                    .color(theme::TEXT_SECONDARY)
                                    .size(11.0),
                            );
                        });
                });
            }
            ui.add_space(theme::SP_XS);
            ui.add(egui::ProgressBar::new(0.0).animate(true).fill(theme::PRIMARY));
            ui.add_space(theme::SP_XS);
            if ui_helpers::danger_button(ui, "停止扫描").clicked() {
                app.cancel_space_scan();
            }
        } else {
            if ui_helpers::primary_button(ui, "▸ 扫描最大文件夹").clicked() {
                app.start_space_scan(super::SpaceScanKind::Folders);
            }
        }
    });

    ui.add_space(theme::SP_MD);

    // === 最大文件夹结果卡片 ===
    if !app.space_folders.is_empty() {
        ui_helpers::card_with_header(ui, "最大文件夹", theme::ACCENT, |ui| {
            ui.colored_label(
                theme::TEXT_MUTED,
                egui::RichText::new("勾选可直接删除整个文件夹，或点击路径钻取大文件").size(11.0),
            );
            ui.add_space(theme::SP_SM);

            // 空间可视化：水平条形图
            let max_size = app.space_folders.iter().map(|f| f.size).max().unwrap_or(1);
            let bar_height = 18.0;
            let max_bar_width = ui.available_width() - 200.0;
            let folder_data: Vec<(String, u64, bool)> = app
                .space_folders
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    let sel = app.space_folder_selected.get(i).copied().unwrap_or(false);
                    (f.path.display().to_string(), f.size, sel)
                })
                .collect();
            let selected_idx = app.space_selected_folder_idx;
            for (i, (path_str, size, _sel)) in folder_data.iter().enumerate() {
                ui.horizontal(|ui| {
                    if let Some(sel) = app.space_folder_selected.get_mut(i) {
                        ui.checkbox(sel, "");
                    }
                    let selected = selected_idx == Some(i);
                    let r = ui.selectable_label(
                        selected,
                        egui::RichText::new(path_str.as_str())
                            .monospace()
                            .size(11.0),
                    );
                    if r.clicked() {
                        app.drill_into_folder(i);
                    }
                });
                ui.horizontal(|ui| {
                    ui.add_space(20.0);
                    let pct = if max_size > 0 { *size as f32 / max_size as f32 } else { 0.0 };
                    let bar_w = pct * max_bar_width;
                    let (rect, _) = ui.allocate_exact_size(
                        egui::vec2(max_bar_width, bar_height),
                        egui::Sense::hover(),
                    );
                    let rounding = egui::Rounding::same(4.0);
                    ui.painter().rect_filled(rect, rounding, theme::CARD_BORDER);
                    if bar_w > 0.0 {
                        let bar_rect = egui::Rect::from_min_size(
                            rect.min,
                            egui::vec2(bar_w, bar_height),
                        );
                        let bar_color = if pct > 0.7 { theme::DANGER } else if pct > 0.4 { theme::WARN } else { theme::PRIMARY };
                        ui.painter().rect_filled(bar_rect, rounding, bar_color);
                    }
                    let size_text = format_bytes(*size);
                    let galley = ui.painter().layout_no_wrap(
                        size_text,
                        egui::FontId::proportional(11.0),
                        theme::TEXT_PRIMARY,
                    );
                    ui.painter().add(egui::Shape::galley(
                        egui::pos2(rect.max.x + 8.0, rect.center().y - galley.size().y / 2.0),
                        galley,
                        theme::TEXT_PRIMARY,
                    ));
                });
                ui.add_space(2.0);
            }

            ui.add_space(theme::SP_SM);

            // 全选/取消全选 + 已选统计 + 删除选中文件夹按钮
            ui.horizontal(|ui| {
                if ui.button("全选").clicked() {
                    for s in app.space_folder_selected.iter_mut() {
                        *s = true;
                    }
                }
                if ui.button("取消全选").clicked() {
                    for s in app.space_folder_selected.iter_mut() {
                        *s = false;
                    }
                }
                let (sel_count, sel_bytes): (usize, u64) = app
                    .space_folder_selected
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &sel)| {
                        if sel {
                            app.space_folders.get(i).map(|f| (1, f.size))
                        } else {
                            None
                        }
                    })
                    .fold((0, 0), |(c, b), (n, s)| (c + n, b + s));
                if sel_count > 0 {
                    ui_helpers::status_pill(
                        ui,
                        &format!("已选 {} 个 · {}", sel_count, format_bytes(sel_bytes)),
                        theme::WARN,
                    );
                    if ui_helpers::danger_button(ui, "✕ 删除选中文件夹").clicked() {
                        let pending: Vec<(PathBuf, u64)> = app
                            .space_folder_selected
                            .iter()
                            .enumerate()
                            .filter_map(|(i, &sel)| {
                                if sel {
                                    app.space_folders
                                        .get(i)
                                        .map(|f| (f.path.clone(), f.size))
                                } else {
                                    None
                                }
                            })
                            .collect();
                        app.space_pending_delete_dirs = Some(pending);
                        app.space_action_message.clear();
                    }
                }
            });

            ui.add_space(theme::SP_SM);
        });

        ui.add_space(theme::SP_MD);
    }

    // === 大文件结果卡片 ===
    if !app.space_large_files.is_empty() {
        ui_helpers::card_with_header(ui, "大文件列表", theme::ACCENT, |ui| {
            ui.colored_label(
                theme::TEXT_MUTED,
                egui::RichText::new("勾选后可移动到外接磁盘或删除").size(11.0),
            );
            ui.add_space(theme::SP_SM);
            // 全选/取消全选 + 已选统计
            ui.horizontal(|ui| {
                if ui.button("全选").clicked() {
                    for s in app.space_file_selected.iter_mut() {
                        *s = true;
                    }
                }
                if ui.button("取消全选").clicked() {
                    for s in app.space_file_selected.iter_mut() {
                        *s = false;
                    }
                }
                let selected_count = app.space_file_selected.iter().filter(|&&s| s).count();
                let selected_bytes: u64 = app
                    .space_file_selected
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &sel)| {
                        if sel {
                            app.space_large_files.get(i).map(|f| f.size)
                        } else {
                            None
                        }
                    })
                    .sum();
                ui_helpers::status_pill(
                    ui,
                    &format!("已选 {} 个 · {}", selected_count, format_bytes(selected_bytes)),
                    theme::SUCCESS,
                );
            });

            ui.add_space(theme::SP_SM);

            egui::ScrollArea::vertical()
                .max_height(280.0)
                .show(ui, |ui| {
                    ui_helpers::striped_grid(
                        ui,
                        "space_files_grid",
                        &["选", "路径", "大小", "修改时间"],
                        egui::vec2(12.0, theme::SP_XS),
                        |ui| {
                            for (i, f) in app.space_large_files.iter().enumerate() {
                                if let Some(sel) = app.space_file_selected.get_mut(i) {
                                    ui.checkbox(sel, "");
                                } else {
                                    ui.label("");
                                }
                                // 路径用 monospace 提升可读性
                                ui.label(
                                    egui::RichText::new(f.path.display().to_string())
                                        .monospace()
                                        .size(11.0),
                                );
                                ui.colored_label(
                                    theme::TEXT_PRIMARY,
                                    egui::RichText::new(format_bytes(f.size)).monospace(),
                                );
                                let mtime = f
                                    .modified
                                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                                    .map(|d| {
                                        let dt = chrono::DateTime::from_timestamp(
                                            d.as_secs() as i64,
                                            0,
                                        )
                                        .unwrap_or_default();
                                        dt.format("%Y-%m-%d %H:%M").to_string()
                                    })
                                    .unwrap_or_else(|| "-".to_string());
                                ui.colored_label(theme::TEXT_MUTED, mtime);
                                ui.end_row();
                            }
                        },
                    );
                });

            ui.add_space(theme::SP_MD);

            // === 操作区（移动/删除）===
            if app.space_move_running {
                ui.horizontal(|ui| {
                    ui_helpers::status_pill(ui, "移动中", theme::PRIMARY);
                    ui.colored_label(
                        theme::TEXT_MUTED,
                        format!(
                            "{}/{}  当前: {}",
                            app.space_move_processed, app.space_move_total, app.space_move_current
                        ),
                    );
                });
                let progress = if app.space_move_total > 0 {
                    app.space_move_processed as f32 / app.space_move_total as f32
                } else {
                    0.0
                };
                ui.add(egui::ProgressBar::new(progress).fill(theme::PRIMARY));
                if ui_helpers::danger_button(ui, "停止移动").clicked() {
                    app.cancel_space_move();
                }
            } else {
                ui.horizontal(|ui| {
                    ui.colored_label(theme::TEXT_SECONDARY, "移动到外接磁盘:");
                    let volumes = list_volumes();
                    egui::ComboBox::from_id_source("space_move_target_combo")
                        .selected_text(if app.space_move_target.is_empty() {
                            "选择目标卷…".to_string()
                        } else {
                            app.space_move_target.clone()
                        })
                        .show_ui(ui, |ui| {
                            for v in &volumes {
                                ui.selectable_value(
                                    &mut app.space_move_target,
                                    v.name.clone(),
                                    v.name.as_str(),
                                );
                            }
                        });
                    if ui_helpers::primary_button(ui, "→ 移动").clicked() {
                        app.start_space_move();
                    }
                    if ui_helpers::danger_button(ui, "✕ 删除").clicked() {
                        let pending: Vec<(PathBuf, u64)> = app
                            .space_file_selected
                            .iter()
                            .enumerate()
                            .filter_map(|(i, &sel)| {
                                if sel {
                                    app.space_large_files
                                        .get(i)
                                        .map(|f| (f.path.clone(), f.size))
                                } else {
                                    None
                                }
                            })
                            .collect();
                        if pending.is_empty() {
                            app.space_action_message = "未勾选任何文件".to_string();
                        } else {
                            app.space_pending_delete = Some(pending);
                            app.space_action_message.clear();
                        }
                    }
                });
            }
        });

        ui.add_space(theme::SP_MD);
    } else if !app.space_folders.is_empty() {
        // 有文件夹结果但还没钻取，给引导提示
        ui_helpers::card_with_header(ui, "大文件列表", theme::ACCENT, |ui| {
            ui_helpers::empty_state(ui, "◇", "点击上方文件夹行查看其中大文件");
        });
        ui.add_space(theme::SP_MD);
    }

    // === 删除确认模态 ===
    if let Some(pending) = app.space_pending_delete.clone() {
        let mut open = true;
        ui_helpers::centered_modal(ui.ctx(), "⚠ 确认删除", &mut open, |ui| {
            let total: u64 = pending.iter().map(|(_, s)| *s).sum();
            ui_helpers::status_pill(
                ui,
                &format!("{} 个文件 · {}", pending.len(), format_bytes(total)),
                theme::DANGER,
            );
            ui.add_space(theme::SP_SM);
            ui.colored_label(
                theme::DANGER,
                egui::RichText::new("此操作不可撤销！").strong(),
            );
            ui.add_space(theme::SP_XS);
            egui::ScrollArea::vertical()
                .max_height(200.0)
                .show(ui, |ui| {
                    for (p, s) in &pending {
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new(p.display().to_string())
                                    .monospace()
                                    .size(11.0),
                            );
                            ui.colored_label(
                                theme::TEXT_MUTED,
                                format!("({})", format_bytes(*s)),
                            );
                        });
                    }
                });
            ui.add_space(theme::SP_MD);
            ui.horizontal(|ui| {
                if ui_helpers::danger_button(ui, "确认删除").clicked() {
                    app.confirm_space_delete();
                }
                if ui.button("取消").clicked() {
                    app.cancel_space_delete();
                }
            });
        });
        if !open {
            app.cancel_space_delete();
        }
    }

    // === 文件夹删除确认模态 ===
    if let Some(pending) = app.space_pending_delete_dirs.clone() {
        let mut open = true;
        ui_helpers::centered_modal(ui.ctx(), "⚠ 确认删除文件夹", &mut open, |ui| {
            let total: u64 = pending.iter().map(|(_, s)| *s).sum();
            ui_helpers::status_pill(
                ui,
                &format!("{} 个文件夹 · {}", pending.len(), format_bytes(total)),
                theme::DANGER,
            );
            ui.add_space(theme::SP_SM);
            ui.colored_label(
                theme::DANGER,
                egui::RichText::new("此操作不可撤销！文件夹下所有文件都将被删除！").strong(),
            );
            ui.add_space(theme::SP_XS);
            egui::ScrollArea::vertical()
                .max_height(200.0)
                .show(ui, |ui| {
                    for (p, s) in &pending {
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new(p.display().to_string())
                                    .monospace()
                                    .size(11.0),
                            );
                            ui.colored_label(
                                theme::TEXT_MUTED,
                                format!("({})", format_bytes(*s)),
                            );
                        });
                    }
                });
            ui.add_space(theme::SP_MD);
            ui.horizontal(|ui| {
                if ui_helpers::danger_button(ui, "确认删除文件夹").clicked() {
                    app.confirm_space_delete_dirs();
                }
                if ui.button("取消").clicked() {
                    app.cancel_space_delete_dirs();
                }
            });
        });
        if !open {
            app.cancel_space_delete_dirs();
        }
    }

    // === 操作结果摘要 ===
    if !app.space_action_message.is_empty() {
        ui_helpers::card_with_header(ui, "操作结果", theme::SUCCESS, |ui| {
            ui_helpers::status_pill(ui, &app.space_action_message, theme::SUCCESS);
        });
    }
    if let Some(stats) = &app.space_move_stats {
        if !stats.failures.is_empty() || stats.truncated_failures > 0 {
            ui.add_space(theme::SP_SM);
            ui_helpers::card_with_header(ui, "失败列表", theme::DANGER, |ui| {
                ui_helpers::failure_list(ui, &stats.failures, stats.truncated_failures, 120.0);
            });
        }
    }
}

fn quick_dir_stats(path: &std::path::Path) -> (u64, u64) {
    let mut count = 0u64;
    let mut total = 0u64;
    const MAX_QUICK: usize = 500;
    for entry in WalkDir::new(path)
        .into_iter()
        .filter_map(|e| e.ok())
        .take(MAX_QUICK)
    {
        if entry.file_type().is_file() {
            count += 1;
            if let Ok(meta) = entry.metadata() {
                total += meta.len();
            }
        }
    }
    (count, total)
}