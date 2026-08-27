// 配置页：编辑源目录、目标、模式、排除规则等，保存或恢复默认

use eframe::egui;

use super::AutosyncApp;
use super::theme;
use super::ui_helpers;
use crate::config::{Config, PRESET_EXCLUDES};
use crate::logger;
use crate::volume_monitor::list_volumes;

/// 向 form_exclude_names 追加一个名称（若不存在）
fn add_exclude_name(app: &mut AutosyncApp, name: &str) {
    let name = name.trim();
    if name.is_empty() {
        return;
    }
    // 检查是否已存在（按行）
    let exists = app
        .form_exclude_names
        .lines()
        .any(|l| l.trim() == name);
    if exists {
        return;
    }
    if !app.form_exclude_names.is_empty() && !app.form_exclude_names.ends_with('\n') {
        app.form_exclude_names.push('\n');
    }
    app.form_exclude_names.push_str(name);
}

/// 返回同步变体的下拉框显示文本
fn variant_label(variant: &str) -> &str {
    match variant.to_lowercase().as_str() {
        "mirror" => "Mirror（镜像）",
        "twoway" | "two-way" | "two_way" => "TwoWay（双向）",
        _ => "Update（更新）",
    }
}

pub fn render(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::section_title(ui, "配置");
    ui_helpers::section_subtitle(ui, "编辑同步源、目标、排除规则与高级选项");
    ui.add_space(theme::SP_MD);

    // === 基础配置卡片 ===
    ui_helpers::card_with_header(ui, "基础配置", theme::PRIMARY, |ui| {
        egui::Grid::new("config_form")
            .num_columns(2)
            .spacing(theme::GRID_SPACING)
            .show(ui, |ui| {
                ui.colored_label(theme::TEXT_SECONDARY, "源目录");
                ui.horizontal(|ui| {
                    ui.add(
                        egui::TextEdit::singleline(&mut app.form_source).desired_width(400.0),
                    );
                    if ui.button("浏览…").clicked() {
                        if let Some(p) = rfd::FileDialog::new().pick_folder() {
                            app.form_source = p.display().to_string();
                        }
                    }
                    // 实时校验：源目录是否存在
                    let src = app.form_source.trim();
                    if !src.is_empty() && !std::path::Path::new(src).exists() {
                        ui.colored_label(theme::DANGER, egui::RichText::new("✗ 路径不存在").size(11.0));
                    } else if !src.is_empty() {
                        ui.colored_label(theme::SUCCESS, egui::RichText::new("✓").size(11.0));
                    }
                });
                ui.end_row();

                ui.colored_label(theme::TEXT_SECONDARY, "同步目标");
                ui.add(
                    egui::TextEdit::multiline(&mut app.form_targets)
                        .desired_width(400.0)
                        .hint_text("每行一个卷名或绝对路径"),
                );
                ui.end_row();

                ui.colored_label(theme::TEXT_SECONDARY, "同步模式");
                egui::ComboBox::from_id_source("mode_combo")
                    .selected_text(app.form_mode.as_str())
                    .show_ui(ui, |ui| {
                        ui.selectable_value(&mut app.form_mode, "manual".to_string(), "manual");
                        ui.selectable_value(&mut app.form_mode, "auto".to_string(), "auto");
                    });
                ui.end_row();

                ui.colored_label(theme::TEXT_SECONDARY, "删除孤立文件");
                ui.checkbox(&mut app.form_delete_orphans, "");
                ui.end_row();

                ui.colored_label(theme::TEXT_SECONDARY, "同步变体");
                egui::ComboBox::from_id_source("variant_combo")
                    .selected_text(variant_label(&app.form_sync_variant))
                    .show_ui(ui, |ui| {
                        ui.selectable_value(
                            &mut app.form_sync_variant,
                            "update".to_string(),
                            "Update（仅复制新/改文件，最安全）",
                        );
                        ui.selectable_value(
                            &mut app.form_sync_variant,
                            "mirror".to_string(),
                            "Mirror（镜像：删除目标孤立文件）",
                        );
                        ui.selectable_value(
                            &mut app.form_sync_variant,
                            "twoway".to_string(),
                            "TwoWay（双向，暂同 Update）",
                        );
                    });
                ui.end_row();

                ui.colored_label(theme::TEXT_SECONDARY, "文件版本化");
                ui.vertical(|ui| {
                    ui.checkbox(&mut app.form_versioning, "启用（覆盖前保留旧版本）");
                    if app.form_versioning {
                        ui.horizontal(|ui| {
                            ui.colored_label(theme::TEXT_MUTED, "版本目录:");
                            ui.add(
                                egui::TextEdit::singleline(&mut app.form_versioning_dir)
                                    .desired_width(300.0)
                                    .hint_text("留空 = 目标/.autosync-versions"),
                            );
                        });
                        ui.horizontal(|ui| {
                            ui.colored_label(theme::TEXT_MUTED, "保留版本数:");
                            ui.add(
                                egui::DragValue::new(&mut app.form_versioning_keep).clamp_range(1..=100),
                            );
                        });
                    }
                });
                ui.end_row();

                ui.colored_label(theme::TEXT_SECONDARY, "性能与校验");
                ui.vertical(|ui| {
                    ui.horizontal(|ui| {
                        ui.colored_label(theme::TEXT_MUTED, "并行线程:");
                        ui.add(
                            egui::DragValue::new(&mut app.form_parallel_workers).clamp_range(0..=16),
                        );
                        ui.colored_label(theme::TEXT_MUTED, "0/1=串行");
                    });
                    ui.checkbox(&mut app.form_verify_hash, "复制后哈希校验（xxh3，检测损坏）");
                    ui.checkbox(&mut app.form_detect_renames, "重命名检测（减少重传，需建索引）");
                });
                ui.end_row();
            });
    });

    ui.add_space(theme::SP_MD);

    // === 排除规则卡片 ===
    ui_helpers::card_with_header(ui, "排除规则", theme::ACCENT, |ui| {
        egui::Grid::new("config_exclude_form")
            .num_columns(2)
            .spacing(theme::GRID_SPACING)
            .show(ui, |ui| {
                // 按名称排除
                ui.colored_label(theme::TEXT_SECONDARY, "排除文件夹/文件");
                ui.vertical(|ui| {
                    ui.add(
                        egui::TextEdit::multiline(&mut app.form_exclude_names)
                            .desired_width(400.0)
                            .desired_rows(4)
                            .hint_text("每行一个名称，例如：\nnode_modules\n.git\ntarget\n__pycache__"),
                    );
                    // 常用预设下拉：一键添加
                    ui.horizontal(|ui| {
                        ui.colored_label(theme::TEXT_MUTED, "常用预设:");
                        let mut preset_choice: Option<String> = None;
                        egui::ComboBox::from_id_source("preset_combo")
                            .selected_text("选择预设…")
                            .show_ui(ui, |ui| {
                                for (desc, name) in PRESET_EXCLUDES {
                                    if ui
                                        .selectable_label(false, format!("{} ({})", desc, name))
                                        .clicked()
                                    {
                                        preset_choice = Some(name.to_string());
                                    }
                                }
                            });
                        if let Some(name) = preset_choice {
                            add_exclude_name(app, &name);
                        }
                    });
                });
                ui.end_row();

                // glob 高级排除
                ui.colored_label(theme::TEXT_SECONDARY, "排除规则(高级 glob)");
                ui.add(
                    egui::TextEdit::multiline(&mut app.form_exclude)
                        .desired_width(400.0)
                        .desired_rows(3)
                        .hint_text("每行一个 glob 模式（高级用法）"),
                );
                ui.end_row();
            });
    });

    ui.add_space(theme::SP_MD);

    // === 定时同步卡片 ===
    ui_helpers::card_with_header(ui, "定时同步", theme::ACCENT, |ui| {
        ui.horizontal(|ui| {
            ui.checkbox(&mut app.form_scheduled_sync_enabled, "启用定时同步");
            if app.form_scheduled_sync_enabled {
                ui.add_space(theme::SP_SM);
                ui.colored_label(theme::TEXT_MUTED, "间隔");
                ui.add(
                    egui::DragValue::new(&mut app.form_scheduled_sync_interval_min)
                        .clamp_range(1..=10080)
                        .suffix(" 分钟"),
                );
            }
        });
        ui.add_space(theme::SP_XS);
        ui.colored_label(
            theme::TEXT_MUTED,
            egui::RichText::new("启用后将按设定间隔自动执行同步，无需手动操作").size(11.0),
        );
        if app.config.scheduled_sync_enabled {
            ui.add_space(theme::SP_XS);
            if ui.button("立即执行一次定时同步").clicked() {
                let targets: Vec<String> = app.config.targets.clone();
                if !targets.is_empty() {
                    app.start_sync(targets);
                }
            }
        }
    });

    ui.add_space(theme::SP_MD);

    // === 分享模块配置卡片 ===
    ui_helpers::card_with_header(ui, "链接分享", theme::ACCENT, |ui| {
        egui::Grid::new("config_share_form")
            .num_columns(2)
            .spacing(theme::GRID_SPACING)
            .show(ui, |ui| {
                ui.colored_label(theme::TEXT_SECONDARY, "上传保存目录");
                ui.horizontal(|ui| {
                    ui.add(
                        egui::TextEdit::singleline(&mut app.form_share_save_dir)
                            .desired_width(320.0)
                            .hint_text("上传收件箱默认保存目录"),
                    );
                    if ui.button("浏览…").clicked() {
                        if let Some(p) = rfd::FileDialog::new().pick_folder() {
                            app.form_share_save_dir = p.display().to_string();
                        }
                    }
                });
                ui.end_row();

                ui.colored_label(theme::TEXT_SECONDARY, "单文件上限(MB)");
                ui.add(
                    egui::TextEdit::singleline(&mut app.form_share_max_upload_mb)
                        .desired_width(120.0)
                        .hint_text("默认 10240 (10GB)"),
                );
                ui.end_row();
            });
        ui.add_space(theme::SP_XS);
        ui.colored_label(
            theme::TEXT_MUTED,
            egui::RichText::new("上传收件箱保存目录与单文件大小上限，影响链接分享模块的上传功能").size(11.0),
        );
    });

    ui.add_space(theme::SP_MD);

    // === 挂载卷添加卡片 ===
    ui_helpers::card_with_header(ui, "添加当前挂载卷", theme::PRIMARY, |ui| {
        let volumes = list_volumes();
        if volumes.is_empty() {
            ui_helpers::empty_state(ui, "○", "未检测到卷");
        } else {
            egui::ComboBox::from_id_source("add_volume_combo")
                .selected_text("选择挂载卷…")
                .show_ui(ui, |ui| {
                    for v in &volumes {
                        // 用 selectable_value 替代内嵌 button，体验更一致
                        let mut tmp = String::new();
                        if ui.selectable_value(&mut tmp, v.name.clone(), v.name.as_str()).clicked() {
                            if !app.form_targets.is_empty() && !app.form_targets.ends_with('\n')
                            {
                                app.form_targets.push('\n');
                            }
                            app.form_targets.push_str(&v.name);
                        }
                    }
                });
        }
    });

    ui.add_space(theme::SP_MD);

    // === 操作区 ===
    ui.horizontal(|ui| {
        if ui_helpers::primary_button(ui, "保存配置").clicked() {
            match build_config_from_form(app) {
                Ok(cfg) => match cfg.save() {
                    Ok(()) => {
                        app.config = cfg;
                        app.config_missing = false;
                        app.reconcile_sync_targets();
                        app.form_message = "保存成功".to_string();
                        logger::push_log("INFO", "配置已保存");
                    }
                    Err(e) => {
                        app.form_message = format!("保存失败: {e}");
                        logger::push_log("ERROR", &format!("配置保存失败: {e}"));
                    }
                },
                Err(e) => {
                    app.form_message = format!("配置无效: {e}");
                }
            }
        }
        if ui.button("恢复默认").clicked() {
            let d = Config::default();
            app.form_source = d.source;
            app.form_targets = d.targets.join("\n");
            app.form_mode = d.mode;
            app.form_exclude_names = d.exclude_names.join("\n");
            app.form_exclude = d.exclude.join("\n");
            app.form_delete_orphans = d.delete_orphans;
            app.form_sync_variant = d.sync_variant;
            app.form_versioning = d.versioning;
            app.form_versioning_dir = d.versioning_dir.unwrap_or_default();
            app.form_versioning_keep = d.versioning_keep;
            app.form_parallel_workers = d.parallel_workers;
            app.form_verify_hash = d.verify_hash;
            app.form_detect_renames = d.detect_renames;
            app.form_scheduled_sync_enabled = d.scheduled_sync_enabled;
            app.form_scheduled_sync_interval_min = d.scheduled_sync_interval_min;
            app.form_share_save_dir = d.share_save_dir.clone();
            app.form_share_max_upload_mb = (d.share_max_upload_size / (1024 * 1024)).to_string();
            app.form_message = "已恢复为默认值（未保存）".to_string();
        }
        // 保存反馈视觉区分：成功绿、失败/无效红、其他提示琥珀
        if !app.form_message.is_empty() {
            let color = if app.form_message.starts_with("保存成功") {
                theme::SUCCESS
            } else if app.form_message.contains("失败")
                || app.form_message.contains("无效")
            {
                theme::DANGER
            } else {
                theme::WARN
            };
            // 用 status_pill 风格的反馈提示
            ui_helpers::status_pill(ui, &app.form_message, color);
        }
    });
}

/// 从表单字段构建 Config，校验源目录非空
fn build_config_from_form(app: &AutosyncApp) -> anyhow::Result<Config> {
    let source = app.form_source.trim().to_string();
    if source.is_empty() {
        anyhow::bail!("源目录不能为空");
    }
    let targets: Vec<String> = app
        .form_targets
        .lines()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let exclude_names: Vec<String> = app
        .form_exclude_names
        .lines()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let exclude: Vec<String> = app
        .form_exclude
        .lines()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let mode = if app.form_mode.trim().is_empty() {
        "manual".to_string()
    } else {
        app.form_mode.trim().to_string()
    };
    let mut cfg = Config {
        source,
        targets,
        mode,
        exclude_names,
        exclude,
        delete_orphans: app.form_delete_orphans,
        sync_variant: app.form_sync_variant.clone(),
        versioning: app.form_versioning,
        versioning_dir: if app.form_versioning_dir.trim().is_empty() {
            None
        } else {
            Some(app.form_versioning_dir.trim().to_string())
        },
        versioning_keep: app.form_versioning_keep,
        parallel_workers: app.form_parallel_workers,
        verify_hash: app.form_verify_hash,
        detect_renames: app.form_detect_renames,
        compiled_exclude: Vec::new(),
        compiled_exclude_names: Default::default(),
        share_server_enabled: app.config.share_server_enabled,
        share_server_port: app.config.share_server_port,
        share_save_dir: {
            let d = app.form_share_save_dir.trim().to_string();
            if d.is_empty() { app.config.share_save_dir.clone() } else { d }
        },
        share_max_upload_size: {
            let mb: u64 = app.form_share_max_upload_mb.trim().parse().unwrap_or(10240);
            mb.saturating_mul(1024 * 1024)
        },
        scheduled_sync_enabled: app.form_scheduled_sync_enabled,
        scheduled_sync_interval_min: app.form_scheduled_sync_interval_min,
    };
    // 预编译 glob 排除规则与按名称排除集合（O(1) 命中）
    cfg.compile_excludes();
    Ok(cfg)
}