// 局域网传输页：mDNS 设备发现 + 双向文件收发
//
// 页面结构（6 张卡片，按条件渲染）：
//   1. 本机设置    — 设备名 / 保存目录 / 接收服务开关
//   2. 设备列表    — mDNS 发现的对端设备，点击选中发送目标
//   3. 发送面板    — 文件选择 + 发送/取消按钮
//   4. 发送进度    — 仅发送中显示
//   5. 接收进度    — 仅接收中显示
//   6. 传输结果    — 上次发送/接收统计
//
// 设计沿用项目 Refined Industrial Dashboard：卡片 + accent 竖条 + 语义配色。

use eframe::egui;
use std::path::PathBuf;

use super::theme;
use super::ui_helpers;
use super::AutosyncApp;
use crate::sync_engine::format_bytes;

/// 页面入口
pub fn render(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::section_title(ui, "文件传输");
    ui_helpers::section_subtitle(ui, "支持局域网、iroh P2P、NetBird 三种连接模式");
    ui.add_space(theme::SP_MD);

    render_mode_selector(ui, app);
    ui.add_space(theme::SP_MD);

    render_local_settings(ui, app);
    ui.add_space(theme::SP_MD);

    // 根据模式渲染不同的设备列表/连接面板
    match app.transfer_mode {
        crate::transfer::ConnectionMode::Local => {
            render_device_list(ui, app);
        }
        crate::transfer::ConnectionMode::Iroh => {
            render_iroh_connection_panel(ui, app);
        }
        crate::transfer::ConnectionMode::NetBird => {
            render_netbird_connection_panel(ui, app);
        }
    }
    ui.add_space(theme::SP_MD);

    render_send_panel(ui, app);
    ui.add_space(theme::SP_MD);

    if app.transfer_sending {
        render_send_progress(ui, app);
        ui.add_space(theme::SP_MD);
    }

    if app.transfer_server_running && !app.transfer_receive_current.is_empty() {
        render_receive_progress(ui, app);
        ui.add_space(theme::SP_MD);
    }

    if app.transfer_stats.is_some() || app.transfer_receive_stats.is_some() {
        render_results(ui, app);
    }
}

// === 连接模式选择器 ===
fn render_mode_selector(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "连接模式", theme::ACCENT, |ui| {
        ui.horizontal(|ui| {
            let modes = [
                crate::transfer::ConnectionMode::Local,
                crate::transfer::ConnectionMode::Iroh,
                crate::transfer::ConnectionMode::NetBird,
            ];
            for mode in modes {
                let selected = app.transfer_mode == mode;
                let label = mode.label();
                let btn = egui::SelectableLabel::new(
                    selected,
                    egui::RichText::new(label).size(13.0),
                );
                let resp = ui.add(btn);
                if resp.clicked() && !app.transfer_server_running && !app.transfer_server_starting && !app.transfer_sending {
                    app.transfer_mode = mode;
                }
            }
        });
        ui.add_space(theme::SP_XS);
        ui.colored_label(
            theme::TEXT_MUTED,
            egui::RichText::new(app.transfer_mode.description()).size(11.0),
        );
    });
}

// === 卡片 1：本机设置 ===
fn render_local_settings(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "本机设置", theme::PRIMARY, |ui| {
        let locked = app.transfer_server_running;
        let starting = app.transfer_server_starting;

        // 设备名
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "设备名");
            ui.add(
                egui::TextEdit::singleline(&mut app.transfer_device_name)
                    .desired_width(260.0)
                    .interactive(!locked),
            );
        });

        ui.add_space(theme::SP_XS);

        // 保存目录 + 浏览
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "保存目录");
            ui.add(
                egui::TextEdit::singleline(&mut app.transfer_save_dir)
                    .desired_width(360.0)
                    .interactive(!locked),
            );
            if ui.add_enabled(!locked, egui::Button::new("浏览…")).clicked() {
                if let Some(p) = rfd::FileDialog::new().pick_folder() {
                    app.transfer_save_dir = p.display().to_string();
                }
            }
        });

        ui.add_space(theme::SP_SM);

        // 服务开关
        if locked {
            ui.horizontal(|ui| {
                ui_helpers::status_pill(
                    ui,
                    &format!("服务运行中 · 端口 {}", app.transfer_server_port),
                    theme::SUCCESS,
                );
                ui.add_space(theme::SP_SM);
                if ui_helpers::danger_button(ui, "停止服务").clicked() {
                    app.stop_transfer_server();
                }
            });
            if app.transfer_mode == crate::transfer::ConnectionMode::Iroh
                && !app.transfer_iroh_endpoint_id.is_empty()
            {
                ui.add_space(theme::SP_XS);
                ui.horizontal(|ui| {
                    ui.colored_label(theme::TEXT_MUTED, "本机 EndpointId:");
                    ui.add(
                        egui::TextEdit::singleline(&mut app.transfer_iroh_endpoint_id.clone())
                            .desired_width(400.0)
                            .interactive(false),
                    );
                    if ui.button("复制").clicked() {
                        ui.output_mut(|o| o.copied_text = app.transfer_iroh_endpoint_id.clone());
                    }
                });
            }
        } else if starting {
            ui.horizontal(|ui| {
                ui_helpers::status_pill(ui, "启动中…", theme::WARN);
                ui.add_space(theme::SP_SM);
                ui.colored_label(theme::TEXT_MUTED, "正在初始化网络...");
            });
        } else {
            let btn_text = match app.transfer_mode {
                crate::transfer::ConnectionMode::Local => "启动接收服务",
                crate::transfer::ConnectionMode::Iroh => "启动 iroh 接收服务",
                crate::transfer::ConnectionMode::NetBird => "启动接收服务（监听所有接口）",
            };
            if ui_helpers::primary_button(ui, btn_text).clicked() {
                app.start_transfer_server();
            }
            if app.transfer_mode == crate::transfer::ConnectionMode::NetBird {
                ui.add_space(theme::SP_XS);
                ui.colored_label(
                    theme::TEXT_MUTED,
                    egui::RichText::new("提示：使用 NetBird 模式需先安装并启动 NetBird 客户端，加入同一网络").size(11.0),
                );
            }
        }

        if locked
            && matches!(
                app.transfer_mode,
                crate::transfer::ConnectionMode::Local | crate::transfer::ConnectionMode::NetBird
            )
            && !app.transfer_auth_token.is_empty()
        {
            ui.add_space(theme::SP_XS);
            ui.horizontal(|ui| {
                ui.colored_label(theme::TEXT_MUTED, "接收口令");
                ui.add(
                    egui::TextEdit::singleline(&mut app.transfer_auth_token.clone())
                        .desired_width(220.0)
                        .interactive(false),
                );
                if ui.button("复制").clicked() {
                    ui.output_mut(|o| o.copied_text = app.transfer_auth_token.clone());
                }
            });
        }

        ui.add_space(theme::SP_XS);
        let hint = match app.transfer_mode {
            crate::transfer::ConnectionMode::Local => {
                "提示：若无法发现设备，请检查防火墙是否放行本应用"
            }
            crate::transfer::ConnectionMode::Iroh => {
                "提示：启动后请将本机 EndpointId 发送给对端以建立 P2P 连接"
            }
            crate::transfer::ConnectionMode::NetBird => {
                "提示：监听 0.0.0.0，对端通过 NetBird overlay IP 连接本机端口"
            }
        };
        ui.colored_label(
            theme::TEXT_MUTED,
            egui::RichText::new(hint).size(11.0),
        );
    });
}

// === 卡片 2：设备列表 ===
fn render_device_list(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "发现的设备", theme::ACCENT, |ui| {
        if app.transfer_server_starting {
            ui_helpers::empty_state(ui, "⌠", "正在启动服务，请稍候…");
            return;
        }
        if !app.transfer_server_running {
            ui_helpers::empty_state(ui, "⌠", "请先启动接收服务以发现其他设备");
            return;
        }
        if app.transfer_devices.is_empty() {
            ui_helpers::empty_state(ui, "⌠", "正在搜索附近设备…");
            return;
        }

        let selected = app.transfer_selected_device;
        let mut clicked: Option<usize> = None;
        egui::ScrollArea::vertical()
            .max_height(220.0)
            .show(ui, |ui| {
                let width = ui.available_width();
                for (i, dev) in app.transfer_devices.iter().enumerate() {
                    let is_selected = selected == Some(i);
                    let (rect, response) = ui.allocate_exact_size(
                        egui::vec2(width, 42.0),
                        egui::Sense::click(),
                    );
                    let hovered = response.hovered();
                    let bg = if is_selected {
                        egui::Color32::from_rgba_premultiplied(14, 165, 233, 40)
                    } else if hovered {
                        theme::CARD_BG_HOVER
                    } else {
                        egui::Color32::TRANSPARENT
                    };
                    let rounding = egui::Rounding::same(6.0);
                    ui.painter().rect_filled(rect, rounding, bg);
                    // 选中态左侧 accent 竖条
                    if is_selected {
                        let bar = egui::Rect::from_min_size(
                            egui::pos2(rect.min.x, rect.min.y + 6.0),
                            egui::vec2(3.0, rect.height() - 12.0),
                        );
                        ui.painter().rect_filled(bar, egui::Rounding::same(1.5), theme::ACCENT);
                    }
                    // 设备名（加粗）
                    let name_galley = ui.painter().layout_no_wrap(
                        dev.name.clone(),
                        egui::FontId::proportional(14.0),
                        theme::TEXT_PRIMARY,
                    );
                    // 地址:端口（monospace）
                    let addr_galley = ui.painter().layout_no_wrap(
                        format!("{}:{}", dev.address, dev.port),
                        egui::FontId::monospace(11.0),
                        theme::TEXT_MUTED,
                    );
                    let name_pos = egui::pos2(rect.min.x + 16.0, rect.min.y + 6.0);
                    let addr_pos = egui::pos2(rect.min.x + 16.0, rect.min.y + 23.0);
                    ui.painter()
                        .add(egui::Shape::galley(name_pos, name_galley, theme::TEXT_PRIMARY));
                    ui.painter()
                        .add(egui::Shape::galley(addr_pos, addr_galley, theme::TEXT_MUTED));
                    // 右侧在线状态
                    let pill_galley = ui.painter().layout_no_wrap(
                        "● 在线".to_string(),
                        egui::FontId::proportional(11.0),
                        theme::SUCCESS,
                    );
                    let pill_pos = egui::pos2(
                        rect.max.x - pill_galley.size().x - 14.0,
                        rect.center().y - pill_galley.size().y / 2.0,
                    );
                    ui.painter()
                        .add(egui::Shape::galley(pill_pos, pill_galley, theme::SUCCESS));
                    if response.clicked() {
                        clicked = Some(i);
                    }
                }
            });
        if let Some(i) = clicked {
            app.transfer_selected_device = Some(i);
        }
        ui.add_space(theme::SP_XS);
        ui_helpers::stat_row(ui, "已发现设备", &app.transfer_devices.len().to_string());
    });
}

// === iroh 对端连接面板 ===
fn render_iroh_connection_panel(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "iroh 对端连接", theme::ACCENT, |ui| {
        if !app.transfer_server_running {
            ui_helpers::empty_state(ui, "⌠", "请先启动 iroh 接收服务");
            return;
        }
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "对端 EndpointId");
            ui.add(
                egui::TextEdit::singleline(&mut app.transfer_iroh_target_id)
                    .desired_width(400.0)
                    .hint_text("粘贴对端的 EndpointId"),
            );
        });
        ui.add_space(theme::SP_XS);
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "对端设备名（可选）");
            ui.add(
                egui::TextEdit::singleline(&mut app.transfer_iroh_target_name)
                    .desired_width(260.0)
                    .hint_text("对端设备名"),
            );
        });
        ui.add_space(theme::SP_XS);
        ui.colored_label(
            theme::TEXT_MUTED,
            egui::RichText::new("提示：将本机 EndpointId 发送给对端，对端输入后即可建立 P2P 连接").size(11.0),
        );
    });
}

// === NetBird 对端连接面板 ===
fn render_netbird_connection_panel(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "NetBird 对端连接", theme::ACCENT, |ui| {
        if !app.transfer_server_running {
            ui_helpers::empty_state(ui, "⌠", "请先启动接收服务");
            return;
        }
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "对端 Overlay IP");
            ui.add(
                egui::TextEdit::singleline(&mut app.transfer_netbird_target_ip)
                    .desired_width(200.0)
                    .hint_text("100.64.x.x"),
            );
        });
        ui.add_space(theme::SP_XS);
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "对端端口");
            ui.add(
                egui::TextEdit::singleline(&mut app.transfer_netbird_target_port)
                    .desired_width(80.0)
                    .hint_text("端口"),
            );
        });
        ui.add_space(theme::SP_XS);
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "对端设备名（可选）");
            ui.add(
                egui::TextEdit::singleline(&mut app.transfer_netbird_target_name)
                    .desired_width(200.0)
                    .hint_text("对端设备名"),
            );
        });
        ui.add_space(theme::SP_XS);
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "对端接收口令");
            ui.add(
                egui::TextEdit::singleline(&mut app.transfer_netbird_target_token)
                    .desired_width(220.0)
                    .hint_text("对端显示的接收口令"),
            );
        });
        ui.add_space(theme::SP_XS);
        ui.colored_label(
            theme::TEXT_MUTED,
            egui::RichText::new("提示：需在两台设备上安装 NetBird 客户端并加入同一网络。对端端口和接收口令均由对端接收服务启动后显示。").size(11.0),
        );
    });
}

// === 卡片 3：发送面板 ===
fn render_send_panel(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "发送文件", theme::PRIMARY, |ui| {
        // 目标设备显示
        let target_name = match app.transfer_mode {
            crate::transfer::ConnectionMode::Local => {
                app.transfer_selected_device
                    .and_then(|i| app.transfer_devices.get(i).map(|d| d.name.clone()))
            }
            crate::transfer::ConnectionMode::Iroh => {
                if app.transfer_iroh_target_name.trim().is_empty() {
                    Some("iroh-device".to_string())
                } else {
                    Some(app.transfer_iroh_target_name.clone())
                }
            }
            crate::transfer::ConnectionMode::NetBird => {
                if app.transfer_netbird_target_name.trim().is_empty() {
                    Some("netbird-device".to_string())
                } else {
                    Some(app.transfer_netbird_target_name.clone())
                }
            }
        };
        match &target_name {
            Some(name) => {
                ui_helpers::stat_row(ui, "目标设备", name);
            }
            None => {
                let hint = match app.transfer_mode {
                    crate::transfer::ConnectionMode::Local => "请先在上方选择目标设备",
                    crate::transfer::ConnectionMode::Iroh => "请先在上方输入对端 EndpointId",
                    crate::transfer::ConnectionMode::NetBird => {
                        "请先在上方输入对端 Overlay IP 和端口"
                    }
                };
                ui.colored_label(
                    theme::TEXT_MUTED,
                    egui::RichText::new(hint).size(12.0),
                );
            }
        }

        ui.add_space(theme::SP_SM);

        // 文件列表
        let mut remove_idx: Option<usize> = None;
        egui::ScrollArea::vertical()
            .max_height(150.0)
            .show(ui, |ui| {
                for (i, path) in app.transfer_selected_files.iter().enumerate() {
                    ui.horizontal(|ui| {
                        if ui
                            .add(
                                egui::Button::new("✗")
                                    .fill(theme::DANGER)
                                    .rounding(egui::Rounding::same(4.0)),
                            )
                            .clicked()
                        {
                            remove_idx = Some(i);
                        }
                        let size_str = std::fs::metadata(path)
                            .map(|m| format_bytes(m.len()))
                            .unwrap_or_else(|_| "—".to_string());
                        ui.label(
                            egui::RichText::new(path.display().to_string())
                                .monospace()
                                .color(theme::TEXT_SECONDARY)
                                .size(11.0),
                        );
                        ui.colored_label(theme::TEXT_MUTED, egui::RichText::new(size_str).size(11.0));
                    });
                }
            });
        if let Some(i) = remove_idx {
            app.transfer_selected_files.remove(i);
        }

        ui.add_space(theme::SP_SM);

        // 操作行：添加 / 清空
        ui.horizontal(|ui| {
            if ui_helpers::primary_button(ui, "+ 添加文件").clicked() {
                if let Some(paths) = rfd::FileDialog::new().pick_files() {
                    app.transfer_selected_files.extend(paths);
                }
            }
            ui.add_space(theme::SP_SM);
            if ui.button("清空").clicked() {
                app.transfer_selected_files.clear();
            }
        });

        ui.add_space(theme::SP_XS);

        // 统计行
        let count = app.transfer_selected_files.len();
        // U3: 仅在文件列表长度变化时重新计算总大小，避免每帧对每个文件做 metadata
        let total = if app
            .transfer_size_cache
            .as_ref()
            .map(|(n, _)| *n == count)
            .unwrap_or(false)
        {
            app.transfer_size_cache.as_ref().unwrap().1
        } else {
            let t = total_size(&app.transfer_selected_files);
            app.transfer_size_cache = Some((count, t));
            t
        };
        ui_helpers::stat_row(ui, "文件总数", &count.to_string());
        ui_helpers::stat_row(ui, "总大小", &format_bytes(total));

        ui.add_space(theme::SP_SM);

        // 发送 / 取消按钮
        let can_send = match app.transfer_mode {
            crate::transfer::ConnectionMode::Local => {
                target_name.is_some() && count > 0 && !app.transfer_sending
            }
            crate::transfer::ConnectionMode::Iroh => {
                !app.transfer_iroh_target_id.trim().is_empty() && count > 0 && !app.transfer_sending
            }
            crate::transfer::ConnectionMode::NetBird => {
                !app.transfer_netbird_target_ip.trim().is_empty()
                    && !app.transfer_netbird_target_port.trim().is_empty()
                    && !app.transfer_netbird_target_token.trim().is_empty()
                    && count > 0
                    && !app.transfer_sending
            }
        };
        if app.transfer_sending {
            if ui_helpers::danger_button(ui, "取消发送").clicked() {
                app.cancel_send();
            }
        } else if ui
            .add_enabled(
                can_send,
                egui::Button::new(
                    egui::RichText::new(format!("↑ 发送 {} 个文件", count))
                        .color(egui::Color32::WHITE)
                        .strong(),
                )
                .fill(theme::PRIMARY)
                .stroke(egui::Stroke::new(1.0, theme::PRIMARY_DIM))
                .rounding(egui::Rounding::same(6.0)),
            )
            .clicked()
        {
            app.start_send();
        }
    });
}

// === 卡片 4：发送进度 ===
fn render_send_progress(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "发送进度", theme::PRIMARY, |ui| {
        ui.horizontal(|ui| {
            ui_helpers::status_pill(ui, "发送中", theme::PRIMARY);
        });

        ui.add_space(theme::SP_SM);

        ui.horizontal(|ui| {
            ui_helpers::stat_tile(
                ui,
                "已完成",
                &app.transfer_counts.0.to_string(),
                Some(theme::SUCCESS),
            );
            ui_helpers::stat_tile(
                ui,
                "失败",
                &app.transfer_counts.1.to_string(),
                Some(theme::DANGER),
            );
            ui_helpers::stat_tile(
                ui,
                "总数",
                &app.transfer_counts.2.to_string(),
                Some(theme::ACCENT),
            );
        });

        if !app.transfer_current.is_empty() {
            ui.add_space(theme::SP_XS);
            ui.horizontal(|ui| {
                ui.colored_label(theme::TEXT_MUTED, "当前:");
                egui::ScrollArea::horizontal()
                    .max_width(ui.available_width() - 60.0)
                    .show(ui, |ui| {
                        ui.label(
                            egui::RichText::new(&app.transfer_current)
                                .monospace()
                                .color(theme::TEXT_SECONDARY)
                                .size(11.0),
                        );
                    });
            });
        }

        ui.add_space(theme::SP_XS);
        let frac = if app.transfer_total_bytes > 0 {
            (app.transfer_processed_bytes as f32 / app.transfer_total_bytes as f32).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let bar = egui::ProgressBar::new(frac)
            .fill(theme::PRIMARY)
            .text(format!(
                "{} / {}",
                format_bytes(app.transfer_processed_bytes),
                format_bytes(app.transfer_total_bytes)
            ));
        ui.add(bar);

        // 失败列表
        if !app.transfer_log.is_empty() {
            ui.add_space(theme::SP_XS);
            egui::ScrollArea::vertical().max_height(120.0).show(ui, |ui| {
                for line in &app.transfer_log {
                    ui.horizontal(|ui| {
                        ui.colored_label(theme::DANGER, "✗");
                        ui.colored_label(
                            theme::TEXT_SECONDARY,
                            egui::RichText::new(line).size(11.0),
                        );
                    });
                }
            });
        }
    });
}

// === 卡片 5：接收进度 ===
fn render_receive_progress(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "接收进度", theme::SUCCESS, |ui| {
        let peer = app
            .transfer_receive_stats
            .as_ref()
            .map(|s| s.peer_device.clone())
            .unwrap_or_default();
        ui.horizontal(|ui| {
            ui_helpers::status_pill(ui, "接收中", theme::SUCCESS);
            if !peer.is_empty() {
                ui.add_space(theme::SP_SM);
                ui.colored_label(theme::TEXT_MUTED, format!("来自 {}", peer));
            }
        });

        ui.add_space(theme::SP_SM);

        ui.horizontal(|ui| {
            ui_helpers::stat_tile(
                ui,
                "已接收",
                &app.transfer_receive_counts.0.to_string(),
                Some(theme::SUCCESS),
            );
            ui_helpers::stat_tile(
                ui,
                "失败",
                &app.transfer_receive_counts.1.to_string(),
                Some(theme::DANGER),
            );
            ui_helpers::stat_tile(
                ui,
                "累计",
                &app.transfer_receive_counts.2.to_string(),
                Some(theme::ACCENT),
            );
        });

        if !app.transfer_receive_current.is_empty() {
            ui.add_space(theme::SP_XS);
            ui.horizontal(|ui| {
                ui.colored_label(theme::TEXT_MUTED, "当前:");
                egui::ScrollArea::horizontal()
                    .max_width(ui.available_width() - 60.0)
                    .show(ui, |ui| {
                        ui.label(
                            egui::RichText::new(&app.transfer_receive_current)
                                .monospace()
                                .color(theme::TEXT_SECONDARY)
                                .size(11.0),
                        );
                    });
            });
        }

        ui.add_space(theme::SP_XS);
        let frac = if app.transfer_receive_total_bytes > 0 {
            (app.transfer_receive_processed_bytes as f32
                / app.transfer_receive_total_bytes as f32)
                .clamp(0.0, 1.0)
        } else {
            0.0
        };
        let bar = egui::ProgressBar::new(frac)
            .fill(theme::SUCCESS)
            .text(format!(
                "{} / {}",
                format_bytes(app.transfer_receive_processed_bytes),
                format_bytes(app.transfer_receive_total_bytes)
            ));
        ui.add(bar);
    });
}

// === 卡片 6：传输结果 ===
fn render_results(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "传输结果", theme::ACCENT, |ui| {
        // 发送结果
        if let Some(stats) = &app.transfer_stats {
            ui_helpers::section_title(ui, "上次发送");
            ui.add_space(theme::SP_XS);
            ui.horizontal(|ui| {
                ui_helpers::stat_tile(
                    ui,
                    "成功",
                    &stats.files_sent.to_string(),
                    Some(theme::SUCCESS),
                );
                ui_helpers::stat_tile(
                    ui,
                    "失败",
                    &stats.files_failed.to_string(),
                    Some(theme::DANGER),
                );
                ui_helpers::stat_tile(
                    ui,
                    "字节",
                    &format_bytes(stats.bytes_transferred),
                    Some(theme::ACCENT),
                );
            });
            if stats.cancelled {
                ui.add_space(theme::SP_XS);
                ui_helpers::status_pill(ui, "已取消", theme::WARN);
            }
            if !stats.peer_device.is_empty() {
                ui.add_space(theme::SP_XS);
                ui_helpers::stat_row(ui, "对端设备", &stats.peer_device);
            }
        }

        // 接收结果
        if let Some(stats) = &app.transfer_receive_stats {
            if app.transfer_stats.is_some() {
                ui.add_space(theme::SP_MD);
            }
            ui_helpers::section_title(ui, "上次接收");
            ui.add_space(theme::SP_XS);
            ui.horizontal(|ui| {
                ui_helpers::stat_tile(
                    ui,
                    "成功",
                    &stats.files_received.to_string(),
                    Some(theme::SUCCESS),
                );
                ui_helpers::stat_tile(
                    ui,
                    "失败",
                    &stats.files_failed.to_string(),
                    Some(theme::DANGER),
                );
                ui_helpers::stat_tile(
                    ui,
                    "字节",
                    &format_bytes(stats.bytes_transferred),
                    Some(theme::ACCENT),
                );
            });
            if stats.cancelled {
                ui.add_space(theme::SP_XS);
                ui_helpers::status_pill(ui, "已取消", theme::WARN);
            }
            if !stats.peer_device.is_empty() {
                ui.add_space(theme::SP_XS);
                ui_helpers::stat_row(ui, "对端设备", &stats.peer_device);
            }
        }

        if app.transfer_stats.is_some() || app.transfer_receive_stats.is_some() {
            ui.add_space(theme::SP_SM);
            if ui.button("清除结果").clicked() {
                app.clear_transfer_results();
            }
        }
    });
}

/// 计算文件列表总大小（忽略无法读取的文件）
fn total_size(files: &[PathBuf]) -> u64 {
    files
        .iter()
        .filter_map(|p| std::fs::metadata(p).ok().map(|m| m.len()))
        .sum()
}
