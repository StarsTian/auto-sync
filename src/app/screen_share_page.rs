// 屏幕投屏页：WebRTC 局域网投屏（一对多广播 + 音视频 + 聊天）
//
// 页面结构：
//   1. 模式选择卡片 — 发起投屏 / 接收投屏
//   2. 发送方模式：显示器/帧率/码率设置 + 观众列表 + 统计
//   3. 接收方模式：发送方列表 + 视频画面渲染 + 统计
//   4. 聊天面板 — 两种模式共用，通过 DataChannel 收发文字
//   5. 错误/权限提示
//
// 视频渲染：从 ReceiverState.latest_frame 拉取 RGBA 帧 → egui TextureHandle → Image

use eframe::egui;
use std::sync::Arc;

use super::theme;
use super::ui_helpers;
use super::AutosyncApp;

/// 页面入口
pub fn render(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::section_title(ui, "屏幕投屏");
    ui_helpers::section_subtitle(ui, "局域网内 WebRTC 一对多投屏，支持音视频同步与文字聊天");
    ui.add_space(theme::SP_MD);

    // 错误 / 权限提示
    render_error_banner(ui, app);
    ui.add_space(theme::SP_MD);

    match app.screen_mode {
        crate::screen_share::ScreenShareMode::Idle => {
            render_mode_selector(ui, app);
            ui.add_space(theme::SP_MD);
            render_chat_history(ui, app);
        }
        crate::screen_share::ScreenShareMode::Sender => {
            render_sender_panel(ui, app);
            ui.add_space(theme::SP_MD);
            render_chat_panel(ui, app);
        }
        crate::screen_share::ScreenShareMode::Receiver => {
            render_receiver_panel(ui, app);
            ui.add_space(theme::SP_MD);
            render_chat_panel(ui, app);
        }
    }
}

/// 错误 / 权限提示横幅
fn render_error_banner(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    // macOS 权限缺失提示
    if app.screen_permission_denied {
        // 根据权限类型显示针对性提示
        let is_mic = matches!(
            app.screen_permission_kind,
            Some(crate::screen_share::PermissionKind::Microphone)
        );
        let (perm_name, settings_path) = if is_mic {
            ("麦克风", "系统设置 → 隐私与安全性 → 麦克风")
        } else {
            ("屏幕录制", "系统设置 → 隐私与安全性 → 屏幕录制")
        };

        // 屏幕录制权限缺失时已停止投屏，用 danger 样式；
        // 麦克风权限缺失时投屏仍在运行，用 warning 样式。
        let header_style = if is_mic { theme::WARN } else { theme::DANGER };

        ui_helpers::card_with_header(ui, "权限缺失", header_style, |ui| {
            ui.colored_label(
                header_style,
                egui::RichText::new(format!(
                    "macOS {}权限未授权。请前往 {}，允许 AutoSync。",
                    perm_name, settings_path
                ))
                .size(13.0),
            );
            // 麦克风权限缺失时投屏仍在运行，补充说明
            if is_mic {
                ui.add_space(theme::SP_XS);
                ui.colored_label(
                    theme::TEXT_MUTED,
                    egui::RichText::new("当前投屏仍在运行，但音频不可用。")
                        .size(12.0),
                );
            }
            ui.add_space(theme::SP_XS);
            // macOS TCC 缓存提示：权限变更后需重启进程
            ui.colored_label(
                theme::TEXT_MUTED,
                egui::RichText::new("提示：授权后通常需要重启 AutoSync 才能生效。")
                    .size(11.0),
            );
            ui.add_space(theme::SP_SM);
            ui.horizontal(|ui| {
                if ui.button("重新检测").clicked() {
                    // 根据权限类型调用对应的预检函数
                    let granted = match app.screen_permission_kind {
                        Some(crate::screen_share::PermissionKind::Microphone) => {
                            crate::screen_share::audio_capture::check_microphone_permission()
                        }
                        _ => {
                            crate::screen_share::capture::check_screen_permission()
                        }
                    };
                    if granted {
                        app.screen_permission_denied = false;
                        app.screen_permission_kind = None;
                        // 屏幕录制：提示重新发起投屏；
                        // 麦克风：提示下次投屏将包含音频（当前投屏仍在运行）
                        let msg = if is_mic {
                            "权限检测已通过，下次投屏时将包含音频"
                        } else {
                            "权限检测已通过，请重新发起投屏"
                        };
                        app.screen_error = Some(msg.to_string());
                    } else {
                        app.screen_error = Some(format!(
                            "{}权限仍未授权，请前往系统设置开启后重启 AutoSync",
                            perm_name
                        ));
                    }
                }
                // 屏幕录制权限缺失时投屏已停止，显示"停止投屏"按钮作为安全兜底
                if !is_mic && ui.button("停止投屏").clicked() {
                    app.stop_screen_share();
                }
            });
        });
        ui.add_space(theme::SP_SM);
    }

    // 错误消息（显示后可手动清除）
    if let Some(err) = app.screen_error.clone() {
        ui_helpers::card_with_header(ui, "错误", theme::DANGER, |ui| {
            ui.colored_label(
                theme::DANGER,
                egui::RichText::new(&err).size(13.0),
            );
            ui.add_space(theme::SP_SM);
            if ui.button("关闭").clicked() {
                app.screen_error = None;
            }
        });
        ui.add_space(theme::SP_SM);
    }
}

/// 导航栏：返回首页按钮 + 当前模式标题
///
/// `show_back_button` 为 true 时显示"返回首页"按钮（调用 stop_screen_share 回到 Idle），
/// 为 false 时不显示（已连接的接收方有自己的导航逻辑）。
fn render_nav_bar(ui: &mut egui::Ui, app: &mut AutosyncApp, title: &str, _show_back_button: bool) {
    ui.horizontal(|ui| {
        if ui.button("返回首页").clicked() {
            app.stop_screen_share();
        }
        ui.label(
            egui::RichText::new(title)
                .strong()
                .size(15.0)
                .color(theme::TEXT_PRIMARY),
        );
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            let (mode_text, color) = match app.screen_mode {
                crate::screen_share::ScreenShareMode::Sender => ("发送方", theme::PRIMARY),
                crate::screen_share::ScreenShareMode::Receiver => ("接收方", theme::ACCENT),
                crate::screen_share::ScreenShareMode::Idle => ("", theme::TEXT_MUTED),
            };
            if !mode_text.is_empty() {
                ui_helpers::status_pill(ui, mode_text, color);
            }
        });
    });
}

/// 模式选择卡片（Idle 状态）
fn render_mode_selector(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "选择投屏模式", theme::PRIMARY, |ui| {
        ui.horizontal_wrapped(|ui| {
            ui.vertical(|ui| {
                ui.label(
                    egui::RichText::new("发起投屏")
                        .strong()
                        .size(15.0)
                        .color(theme::TEXT_PRIMARY),
                );
                ui.colored_label(
                    theme::TEXT_MUTED,
                    egui::RichText::new("将本机屏幕广播给局域网内的其他设备").size(12.0),
                );
                ui.add_space(theme::SP_SM);
                if ui.button("发起投屏").clicked() {
                    app.start_screen_sender();
                }
            });

            ui.add_space(theme::SP_LG);
            ui.separator();
            ui.add_space(theme::SP_LG);

            ui.vertical(|ui| {
                ui.label(
                    egui::RichText::new("接收投屏")
                        .strong()
                        .size(15.0)
                        .color(theme::TEXT_PRIMARY),
                );
                ui.colored_label(
                    theme::TEXT_MUTED,
                    egui::RichText::new("浏览并连接到局域网内的投屏发送方").size(12.0),
                );
                ui.add_space(theme::SP_SM);
                if ui.button("浏览发送方").clicked() {
                    app.start_screen_browse();
                    // screen_mode 在 start_screen_browse 成功时设置为 Receiver
                }
            });
        });
    });
}

/// 发送方面板
fn render_sender_panel(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    // 导航栏：返回首页 + 投屏状态
    render_nav_bar(ui, app, "投屏发送方", true);

    ui.add_space(theme::SP_MD);

    // 投屏状态横幅（Zoom 风格：明确告知"正在分享"及分享的屏幕）
    render_sender_status(ui, app);
    ui.add_space(theme::SP_MD);

    // 投屏参数设置
    ui_helpers::card_with_header(ui, "投屏设置", theme::PRIMARY, |ui| {
        egui::Grid::new("screen-sender-settings")
            .num_columns(2)
            .spacing(theme::GRID_SPACING)
            .show(ui, |ui| {
                // 显示器选择
                ui.label("显示器");
                let display_labels: Vec<String> = app
                    .screen_displays
                    .iter()
                    .map(|(idx, res)| format!("显示器 {} ({})", idx, res))
                    .collect();
                if display_labels.is_empty() {
                    ui.colored_label(theme::TEXT_MUTED, "未检测到显示器");
                } else {
                    let selected_idx = app.screen_display_idx.min(display_labels.len().saturating_sub(1));
                    let selected_text = display_labels.get(selected_idx).cloned().unwrap_or_default();
                    egui::ComboBox::from_id_source("screen-display-select")
                        .selected_text(selected_text)
                        .show_ui(ui, |ui| {
                            for (i, label) in display_labels.iter().enumerate() {
                                ui.selectable_value(&mut app.screen_display_idx, i, label);
                            }
                        });
                }
                ui.end_row();

                // 帧率
                ui.label("帧率");
                ui.add(
                    egui::DragValue::new(&mut app.screen_fps)
                        .clamp_range(5..=60)
                        .suffix(" fps"),
                );
                ui.end_row();

                // 码率
                ui.label("码率");
                ui.add(
                    egui::DragValue::new(&mut app.screen_bitrate)
                        .clamp_range(500_000..=20_000_000)
                        .suffix(" bps"),
                );
                ui.end_row();

                // 信令端口（只读显示）
                ui.label("信令端口");
                ui.colored_label(
                    theme::TEXT_MUTED,
                    if app.screen_signal_port > 0 {
                        app.screen_signal_port.to_string()
                    } else {
                        "等待中...".to_string()
                    },
                );
                ui.end_row();
            });

        ui.add_space(theme::SP_SM);
        ui.horizontal(|ui| {
            if ui
                .button(egui::RichText::new("停止投屏").color(theme::DANGER))
                .clicked()
            {
                app.stop_screen_share();
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                ui.colored_label(
                    theme::TEXT_MUTED,
                    egui::RichText::new(format!(
                        "观众: {} / {}",
                        app.screen_viewers.len(),
                        crate::screen_share::MAX_VIEWERS
                    ))
                    .size(12.0),
                );
            });
        });
    });

    ui.add_space(theme::SP_MD);

    // 统计信息
    render_stats(ui, app);

    ui.add_space(theme::SP_MD);

    // 观众列表
    ui_helpers::card_with_header(ui, "已连接观众", theme::ACCENT, |ui| {
        if app.screen_viewers.is_empty() {
            ui.colored_label(
                theme::TEXT_MUTED,
                egui::RichText::new("暂无观众连接，等待接收方加入...").size(12.0),
            );
        } else {
            egui::Grid::new("screen-viewers-grid")
                .num_columns(2)
                .spacing(theme::GRID_SPACING)
                .show(ui, |ui| {
                    ui.label(
                        egui::RichText::new("设备名")
                            .strong()
                            .color(theme::TEXT_SECONDARY),
                    );
                    ui.label(
                        egui::RichText::new("连接ID")
                            .strong()
                            .color(theme::TEXT_SECONDARY),
                    );
                    ui.end_row();
                    for viewer in &app.screen_viewers {
                        ui.label(&viewer.device_name);
                        ui.colored_label(theme::TEXT_MUTED, &viewer.peer_id);
                        ui.end_row();
                    }
                });
        }
    });
}

/// 投屏状态横幅（Zoom 风格）
///
/// 明确告知用户：
/// - 是否发起成功（绿/黄状态）
/// - 正在分享的是哪块屏幕（显示器编号 + 分辨率）
/// - 当前帧率 / 码率 / 信令端口
fn render_sender_status(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    let (accent, title, desc) = if app.screen_started {
        (
            theme::SUCCESS,
            "投屏进行中",
            "本机屏幕正在通过局域网广播，其他设备可在「接收投屏」中发现并连接。",
        )
    } else {
        (
            theme::WARN,
            "正在启动投屏...",
            "正在初始化屏幕捕获与信令服务，请稍候。",
        )
    };

    ui_helpers::card_with_header(ui, title, accent, |ui| {
        ui.horizontal_wrapped(|ui| {
            // 状态圆点
            let (rect, _) = ui.allocate_exact_size(
                egui::vec2(12.0, 12.0),
                egui::Sense::hover(),
            );
            ui.painter().circle_filled(
                rect.center(),
                5.0,
                accent,
            );

            ui.colored_label(
                theme::TEXT_SECONDARY,
                egui::RichText::new(desc).size(12.0),
            );
        });

        ui.add_space(theme::SP_SM);

        // 正在分享的屏幕信息（核心：告知分享的是哪块屏）
        let display_labels: Vec<String> = app
            .screen_displays
            .iter()
            .map(|(idx, res)| format!("显示器 {} ({})", idx, res))
            .collect();
        let selected_idx = app.screen_display_idx.min(display_labels.len().saturating_sub(1));
        let display_text = if display_labels.is_empty() {
            "未检测到显示器".to_string()
        } else {
            display_labels.get(selected_idx).cloned().unwrap_or_default()
        };

        egui::Grid::new("screen-sender-status-grid")
            .num_columns(2)
            .spacing(theme::GRID_SPACING)
            .show(ui, |ui| {
                ui.label(egui::RichText::new("正在分享").strong().size(12.0));
                ui.colored_label(accent, egui::RichText::new(&display_text).size(13.0).strong());
                ui.end_row();

                ui.label(egui::RichText::new("帧率").strong().size(12.0));
                ui.colored_label(
                    theme::TEXT_PRIMARY,
                    egui::RichText::new(format!("{} fps", app.screen_fps)).size(12.0),
                );
                ui.end_row();

                ui.label(egui::RichText::new("码率").strong().size(12.0));
                ui.colored_label(
                    theme::TEXT_PRIMARY,
                    egui::RichText::new(format!("{} kbps", app.screen_bitrate / 1000)).size(12.0),
                );
                ui.end_row();

                ui.label(egui::RichText::new("信令端口").strong().size(12.0));
                ui.colored_label(
                    theme::TEXT_PRIMARY,
                    egui::RichText::new(if app.screen_signal_port > 0 {
                        app.screen_signal_port.to_string()
                    } else {
                        "等待中...".to_string()
                    })
                    .size(12.0),
                );
                ui.end_row();

                ui.label(egui::RichText::new("在线观众").strong().size(12.0));
                ui.colored_label(
                    theme::TEXT_PRIMARY,
                    egui::RichText::new(format!(
                        "{} / {}",
                        app.screen_viewers.len(),
                        crate::screen_share::MAX_VIEWERS
                    ))
                    .size(12.0),
                );
                ui.end_row();
            });
    });
}

/// 接收方面板
fn render_receiver_panel(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    // 如果尚未连接到发送方，显示发送方列表（浏览中）
    if app.screen_handle.is_none() {
        // 导航栏：返回首页 + 浏览状态
        render_nav_bar(ui, app, "浏览投屏发送方", true);

        ui.add_space(theme::SP_MD);

        ui_helpers::card_with_header(ui, "发现的投屏发送方", theme::PRIMARY, |ui| {
            if app.screen_senders.is_empty() {
                ui.vertical_centered(|ui| {
                    ui.add_space(theme::SP_SM);
                    ui.colored_label(
                        theme::TEXT_MUTED,
                        egui::RichText::new("正在搜索投屏发送方...").size(13.0),
                    );
                    ui.add_space(theme::SP_XS);
                    ui.colored_label(
                        theme::TEXT_MUTED,
                        egui::RichText::new("请确保发送方已启动投屏且在同一局域网内").size(11.0),
                    );
                    ui.add_space(theme::SP_SM);
                });
                ui.horizontal(|ui| {
                    if ui.button("刷新").clicked() {
                        app.refresh_screen_browse();
                    }
                });
            } else {
                egui::Grid::new("screen-senders-grid")
                    .num_columns(3)
                    .spacing(theme::GRID_SPACING)
                    .show(ui, |ui| {
                        for (idx, sender) in app.screen_senders.iter().enumerate() {
                            let selected = app.screen_selected_sender == Some(idx);
                            let label = sender.name.to_string();
                            if ui
                                .selectable_label(selected, &label)
                                .clicked()
                            {
                                app.screen_selected_sender = Some(idx);
                            }
                            ui.colored_label(
                                theme::TEXT_MUTED,
                                format!("{}:{}", sender.address, sender.signal_port),
                            );
                            ui.colored_label(
                                theme::TEXT_MUTED,
                                format!("v{}", sender.protocol_version),
                            );
                            ui.end_row();
                        }
                    });

                ui.add_space(theme::SP_SM);
                ui.horizontal(|ui| {
                    let can_connect = app.screen_selected_sender.is_some();
                    ui.add_enabled_ui(can_connect, |ui| {
                        if ui.button("连接投屏").clicked() {
                            app.start_screen_receiver();
                        }
                    });
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("刷新").clicked() {
                            app.refresh_screen_browse();
                        }
                    });
                });
            }
        });
        return;
    }

    // 已连接：显示视频画面
    // 导航栏：返回列表（断开但保持浏览）
    ui.horizontal(|ui| {
        if ui.button("返回列表").clicked() {
            app.disconnect_screen_receiver();
        }
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            ui.colored_label(
                theme::TEXT_MUTED,
                egui::RichText::new("投屏接收方").size(12.0),
            );
        });
    });

    ui.add_space(theme::SP_MD);

    ui_helpers::card_with_header(ui, "投屏画面", theme::PRIMARY, |ui| {
        // 拉取最新视频帧并更新纹理
        update_video_texture(ui, app);

        // 渲染视频画面
        let available_w = ui.available_width();
        if let Some(tex) = app.screen_texture.clone() {
            let [tw, th] = tex.size_vec2().into();
            let aspect = if th > 0.0 { tw / th } else { 16.0 / 9.0 };
            let display_w = available_w.min(tw);
            let display_h = if aspect > 0.0 { display_w / aspect } else { display_w * 9.0 / 16.0 };
            ui.add(egui::Image::new(&tex).fit_to_exact_size(egui::vec2(display_w, display_h)));
        } else {
            // 占位：无画面
            let placeholder_h = available_w * 9.0 / 16.0;
            let (rect, _) = ui.allocate_exact_size(
                egui::vec2(available_w, placeholder_h),
                egui::Sense::hover(),
            );
            ui.painter().rect_filled(
                rect,
                egui::Rounding::same(8.0),
                theme::CARD_BG_ELEVATED,
            );
            ui.painter().text(
                rect.center(),
                egui::Align2::CENTER_CENTER,
                "等待视频画面...",
                egui::FontId::proportional(14.0),
                theme::TEXT_MUTED,
            );
        }

        ui.add_space(theme::SP_SM);
        ui.horizontal(|ui| {
            if let Some(name) = app.screen_connected_sender.clone() {
                ui.colored_label(
                    theme::SUCCESS,
                    egui::RichText::new(format!("已连接: {}", name)).size(12.0),
                );
            } else {
                ui.colored_label(
                    theme::WARN,
                    egui::RichText::new("正在建立连接...").size(12.0),
                );
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui
                    .button(egui::RichText::new("断开并退出").color(theme::DANGER))
                    .clicked()
                {
                    app.stop_screen_share();
                }
            });
        });
    });

    ui.add_space(theme::SP_MD);

    // 统计信息
    render_stats(ui, app);
}

/// 统计信息卡片（发送方/接收方共用）
fn render_stats(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "投屏统计", theme::ACCENT, |ui| {
        ui.horizontal(|ui| {
            ui_helpers::stat_tile(
                ui,
                "帧率",
                &format!("{} fps", app.screen_stats.fps),
                Some(theme::PRIMARY),
            );
            ui_helpers::stat_tile(
                ui,
                "码率",
                &format!("{} kbps", app.screen_stats.bitrate_kbps),
                Some(theme::ACCENT),
            );
            let label = if app.screen_mode == crate::screen_share::ScreenShareMode::Sender {
                "观众数"
            } else {
                "状态"
            };
            let value = if app.screen_mode == crate::screen_share::ScreenShareMode::Sender {
                format!("{}", app.screen_stats.viewers)
            } else if app.screen_connected_sender.is_some() {
                "已连接".to_string()
            } else {
                "连接中".to_string()
            };
            ui_helpers::stat_tile(ui, label, &value, Some(theme::SUCCESS));
        });
    });
}

/// 聊天面板
fn render_chat_panel(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "文字聊天", theme::ACCENT, |ui| {
        // 聊天历史（可滚动）
        egui::ScrollArea::vertical()
            .max_height(180.0)
            .auto_shrink([false, false])
            .show(ui, |ui| {
                if app.screen_chat_messages.is_empty() {
                    ui.colored_label(
                        theme::TEXT_MUTED,
                        egui::RichText::new("暂无消息，发送一条消息开始聊天吧").size(12.0),
                    );
                } else {
                    for msg in &app.screen_chat_messages {
                        ui.horizontal_wrapped(|ui| {
                            ui.colored_label(
                                theme::PRIMARY,
                                egui::RichText::new(format!("[{}]", msg.formatted_time()))
                                    .size(11.0),
                            );
                            ui.colored_label(
                                theme::ACCENT,
                                egui::RichText::new(format!("{}:", msg.from)).strong().size(12.0),
                            );
                            ui.label(
                                egui::RichText::new(&msg.text).size(12.0).color(theme::TEXT_PRIMARY),
                            );
                        });
                        ui.add_space(theme::SP_XS);
                    }
                }
            });

        ui.add_space(theme::SP_SM);

        // 输入框 + 发送按钮
        ui.horizontal(|ui| {
            let resp = ui.add(
                egui::TextEdit::singleline(&mut app.screen_chat_input)
                    .hint_text("输入消息...")
                    .desired_width(ui.available_width() - 80.0),
            );
            let enter_pressed = resp.lost_focus()
                && ui.input(|i| i.key_pressed(egui::Key::Enter));
            if ui.button("发送").clicked() || enter_pressed {
                app.send_screen_chat();
            }
        });
    });
}

/// 聊天历史（Idle 状态下只读显示）
fn render_chat_history(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    if app.screen_chat_messages.is_empty() {
        return;
    }
    ui_helpers::card_with_header(ui, "历史消息", theme::MUTED, |ui| {
        egui::ScrollArea::vertical()
            .max_height(200.0)
            .auto_shrink([false, false])
            .show(ui, |ui| {
                for msg in &app.screen_chat_messages {
                    ui.horizontal_wrapped(|ui| {
                        ui.colored_label(
                            theme::MUTED,
                            egui::RichText::new(format!("[{}]", msg.formatted_time()))
                                .size(11.0),
                        );
                        ui.colored_label(
                            theme::MUTED,
                            egui::RichText::new(format!("{}:", msg.from)).strong().size(12.0),
                        );
                        ui.label(
                            egui::RichText::new(&msg.text).size(12.0).color(theme::TEXT_SECONDARY),
                        );
                    });
                    ui.add_space(theme::SP_XS);
                }
            });
        ui.add_space(theme::SP_SM);
        if ui.button("清空历史").clicked() {
            app.screen_chat_messages.clear();
        }
    });
}

/// 从 ReceiverState 拉取最新视频帧并更新 egui 纹理
fn update_video_texture(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    // 从 ReceiverState 中取出最新帧（clone 出来避免持有锁）
    let new_frame = match &app.screen_receiver_state {
        Some(state) => {
            // lock() 失败（poisoned）时返回 None，不 panic
            // 先 clone Arc 引用并尽快释放锁，再在锁外 clone rgba，减少持锁时间（M3）
            let frame_arc = {
                let guard = match state.latest_frame.lock() {
                    Ok(g) => g,
                    Err(_) => return,
                };
                guard.as_ref().map(Arc::clone)
            };
            frame_arc.map(|f| (f.rgba.clone(), f.width, f.height))
        }
        None => None,
    };

    let Some((rgba, width, height)) = new_frame else {
        return;
    };
    if width == 0 || height == 0 || rgba.len() != (width as usize * height as usize * 4) {
        return;
    }

    let image = egui::ColorImage::from_rgba_unmultiplied(
        [width as usize, height as usize],
        &rgba,
    );

    let ctx = ui.ctx().clone();
    if let Some(tex) = app.screen_texture.as_mut() {
        tex.set(image, egui::TextureOptions::LINEAR);
    } else {
        let tex = ctx.load_texture(
            "screen-share-video-frame",
            image,
            egui::TextureOptions::LINEAR,
        );
        app.screen_texture = Some(tex);
    }
}
