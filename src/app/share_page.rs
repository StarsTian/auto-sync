// 链接分享页：将本机作为服务端存储空间，生成短链接供浏览器上传/下载
//
// 页面结构（5 张卡片，按条件渲染）：
//   1. 服务控制    - 启动/停止服务、端口配置、本机 IP 选择
//   2. 创建分享    - 选择文件/目录、分享类型、过期时间、下载次数、备注、密码
//   3. 链接展示    - 最近创建的分享 URL + 二维码，可复制
//   4. 分享列表    - 所有分享记录，复制/启停/删除，统一卡片布局
//   5. 消息提示    - 操作反馈

use eframe::egui;

use super::theme;
use super::ui_helpers;
use super::AutosyncApp;
use crate::share::ShareExpirePreset;

/// 页面入口
pub fn render(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::section_title(ui, "链接分享");
    ui_helpers::section_subtitle(ui, "生成短链接，让浏览器用户上传/下载文件");
    ui.add_space(theme::SP_MD);

    render_service_control(ui, app);
    ui.add_space(theme::SP_MD);

    if app.share_server_running {
        render_create_share(ui, app);
        ui.add_space(theme::SP_MD);

        if let Some(token) = app.share_last_token.clone() {
            render_link_display(ui, app, &token);
            ui.add_space(theme::SP_MD);
        }

        render_share_list(ui, app);
    }

    if !app.share_message.is_empty() {
        ui.add_space(theme::SP_MD);
        ui.colored_label(theme::WARN, egui::RichText::new(&app.share_message).size(12.0));
    }
}

// === 卡片 1：服务控制 ===
fn render_service_control(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "服务控制", theme::PRIMARY, |ui| {
        if app.share_server_running {
            ui.horizontal(|ui| {
                ui_helpers::status_pill(
                    ui,
                    &format!("服务运行中 · 端口 {}", app.share_server_port),
                    theme::SUCCESS,
                );
                ui.add_space(theme::SP_SM);
                if ui_helpers::danger_button(ui, "停止服务").clicked() {
                    app.stop_share_server();
                }
            });
            ui.add_space(theme::SP_SM);

            // 本机 IP 选择
            ui.horizontal(|ui| {
                ui.colored_label(theme::TEXT_MUTED, "本机 IP");
                let ips = &app.share_local_ips.clone();
                egui::ComboBox::from_id_source("share_ip_combo")
                    .selected_text(
                        ips.get(app.share_selected_ip)
                            .cloned()
                            .unwrap_or_else(|| "127.0.0.1".to_string()),
                    )
                    .show_ui(ui, |ui| {
                        for (i, ip) in ips.iter().enumerate() {
                            ui.selectable_value(&mut app.share_selected_ip, i, ip);
                        }
                    });
            });
        } else if app.share_server_starting {
            ui.horizontal(|ui| {
                ui_helpers::status_pill(ui, "启动中…", theme::WARN);
                ui.add_space(theme::SP_SM);
                ui.colored_label(theme::TEXT_MUTED, "正在初始化 HTTP 服务...");
            });
        } else {
            ui.horizontal(|ui| {
                ui.colored_label(theme::TEXT_MUTED, "端口");
                ui.add(
                    egui::TextEdit::singleline(&mut app.share_form_port)
                        .desired_width(80.0)
                        .hint_text("0=随机"),
                );
                ui.add_space(theme::SP_SM);
                if ui_helpers::primary_button(ui, "启动服务").clicked() {
                    app.start_share_server();
                }
            });
        }

        ui.add_space(theme::SP_XS);
        ui.colored_label(
            theme::TEXT_MUTED,
            egui::RichText::new("提示：浏览器访问 http://<本机IP>:<端口>/<短链接> 即可上传/下载")
                .size(11.0),
        );
    });
}

// === 卡片 2：创建分享 ===
fn render_create_share(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "创建分享", theme::ACCENT, |ui| {
        // 路径选择
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "路径");
            ui.add(
                egui::TextEdit::singleline(&mut app.share_form_path)
                    .desired_width(360.0)
                    .hint_text("文件或目录路径"),
            );
            if ui.button("文件…").clicked() {
                if let Some(p) = rfd::FileDialog::new().pick_file() {
                    app.share_form_path = p.display().to_string();
                    app.share_form_kind = 0;
                }
            }
            if ui.button("目录…").clicked() {
                if let Some(p) = rfd::FileDialog::new().pick_folder() {
                    app.share_form_path = p.display().to_string();
                    app.share_form_kind = 2;
                }
            }
        });

        ui.add_space(theme::SP_XS);

        // 分享类型
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "类型");
            let kinds = [("文件下载", 0u8), ("目录下载", 1u8), ("上传收件箱", 2u8)];
            for (label, val) in kinds {
                if ui
                    .radio(app.share_form_kind == val, label)
                    .clicked()
                {
                    app.share_form_kind = val;
                }
            }
        });

        ui.add_space(theme::SP_XS);

        // 过期时间
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "过期");
            for preset in ShareExpirePreset::all() {
                if ui
                    .radio(app.share_form_expire == *preset, preset.label())
                    .clicked()
                {
                    app.share_form_expire = *preset;
                }
            }
        });

        ui.add_space(theme::SP_XS);

        // 下载次数限制 + 备注 + 密码
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "下载次数");
            ui.add(
                egui::TextEdit::singleline(&mut app.share_form_max_downloads)
                    .desired_width(80.0)
                    .hint_text("不限"),
            );
            ui.add_space(theme::SP_SM);
            ui.colored_label(theme::TEXT_MUTED, "备注");
            ui.add(
                egui::TextEdit::singleline(&mut app.share_form_label)
                    .desired_width(180.0)
                    .hint_text("可选"),
            );
        });

        ui.add_space(theme::SP_XS);

        // 访问密码
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "访问密码");
            ui.add(
                egui::TextEdit::singleline(&mut app.share_form_password)
                    .desired_width(180.0)
                    .hint_text("留空则无需密码")
                    .password(true),
            );
            ui.add_space(theme::SP_SM);
            ui.colored_label(
                theme::TEXT_MUTED,
                egui::RichText::new("设置后访问者需输入密码才能下载").size(11.0),
            );
        });

        ui.add_space(theme::SP_SM);

        if ui_helpers::primary_button(ui, "创建分享").clicked() {
            app.create_share();
        }
    });
}

// === 卡片 3：链接展示 + 二维码 ===
fn render_link_display(ui: &mut egui::Ui, app: &mut AutosyncApp, token: &str) {
    ui_helpers::card_with_header(ui, "分享链接", theme::SUCCESS, |ui| {
        let prefix = app
            .share_list_cache
            .iter()
            .find(|r| r.token == token)
            .map(|r| r.kind.url_prefix())
            .unwrap_or("d");
        let url = app.share_url(token, prefix);

        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "URL");
            ui.add(
                egui::TextEdit::singleline(&mut url.clone())
                    .desired_width(420.0)
                    .interactive(false),
            );
            if ui.button("复制").clicked() {
                ui.output_mut(|o| o.copied_text = url.clone());
            }
            if ui.button("打开").clicked() {
                let _ = open::that(&url);
            }
        });

        ui.add_space(theme::SP_XS);
        ui.colored_label(
            theme::TEXT_MUTED,
            egui::RichText::new(format!("短链接 token: {}", token)).size(11.0),
        );

        // 二维码展示
        ui.add_space(theme::SP_SM);
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "二维码:");
            ui.add_space(theme::SP_XS);
            if let Ok(qr) = qrcode::QrCode::new(url.as_bytes()) {
                let qr_size = 160u32;
                let modules = qr.width() as u32;
                let cell = qr_size / modules;
                let img_size = modules * cell;
                let color_image = egui::ColorImage {
                    size: [img_size as usize, img_size as usize],
                    pixels: {
                        let mut pixels = Vec::with_capacity((img_size * img_size) as usize);
                        for y in 0..img_size {
                            for x in 0..img_size {
                                let module_x = (x / cell) as usize;
                                let module_y = (y / cell) as usize;
                                let dark = qr[(module_x, module_y)] == qrcode::Color::Dark;
                                if dark {
                                    pixels.push(egui::Color32::from_rgb(30, 30, 46));
                                } else {
                                    pixels.push(egui::Color32::WHITE);
                                }
                            }
                        }
                        pixels
                    },
                };
                let texture = ui.ctx().load_texture(
                    "share_qr",
                    color_image,
                    egui::TextureOptions::NEAREST,
                );
                let size = texture.size_vec2();
                ui.image(&texture);
            } else {
                ui.colored_label(theme::WARN, "二维码生成失败");
            }
        });
    });
}

// === 卡片 4：分享列表（统一卡片布局） ===
fn render_share_list(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "分享列表", theme::ACCENT, |ui| {
        if app.share_list_cache.is_empty() {
            ui_helpers::empty_state(ui, "⌠", "暂无分享记录，在上方创建第一个分享");
            return;
        }

        // 刷新按钮
        if ui.button("刷新").clicked() {
            app.refresh_share_list();
        }
        ui.add_space(theme::SP_SM);

        egui::ScrollArea::vertical()
            .max_height(400.0)
            .show(ui, |ui| {
                let mut action: Option<(String, ShareAction)> = None;
                for record in &app.share_list_cache {
                    // 每条分享记录使用独立小卡片
                    ui_helpers::card_frame(ui, |ui| {
                        ui.horizontal(|ui| {
                            // 左侧：备注 + 类型 + 密码标记
                            ui.vertical(|ui| {
                                ui.horizontal(|ui| {
                                    ui.label(
                                        egui::RichText::new(if record.label.is_empty() {
                                            "(未命名)"
                                        } else {
                                            &record.label
                                        })
                                        .size(13.0)
                                        .color(theme::TEXT_PRIMARY)
                                        .strong(),
                                    );
                                    if record.password.is_some() {
                                        ui.colored_label(
                                            theme::ACCENT,
                                            egui::RichText::new("🔒").size(12.0),
                                        );
                                    }
                                });
                                ui.colored_label(
                                    theme::TEXT_MUTED,
                                    egui::RichText::new(record.kind.type_label()).size(11.0),
                                );
                            });

                            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                // 操作按钮
                                let token = record.token.clone();
                                let t1 = token.clone();
                                let t2 = token.clone();
                                let t3 = token.clone();
                                if ui_helpers::danger_button(ui, "删除").clicked() {
                                    action = Some((t3, ShareAction::Delete));
                                }
                                if record.enabled {
                                    if ui.button("禁用").clicked() {
                                        action = Some((t2, ShareAction::Disable));
                                    }
                                } else {
                                    if ui.button("启用").clicked() {
                                        action = Some((t2, ShareAction::Enable));
                                    }
                                }
                                if ui.button("复制").clicked() {
                                    let url = app.share_url(&t1, record.kind.url_prefix());
                                    ui.output_mut(|o| o.copied_text = url);
                                }

                                ui.add_space(theme::SP_SM);

                                // 状态 + 过期 + 下载
                                if record.enabled {
                                    ui_helpers::status_pill(ui, "启用", theme::SUCCESS);
                                } else {
                                    ui_helpers::status_pill(ui, "禁用", theme::WARN);
                                }
                                ui.add_space(theme::SP_XS);

                                let expire_str = match record.expires_at {
                                    None => "永不过期".to_string(),
                                    Some(t) => format!("{}", t.format("%m-%d %H:%M")),
                                };
                                ui.colored_label(
                                    theme::TEXT_MUTED,
                                    egui::RichText::new(expire_str).size(11.0),
                                );
                                let dl_str = match record.max_downloads {
                                    None => format!("{}/∞", record.download_count),
                                    Some(max) => format!("{}/{}", record.download_count, max),
                                };
                                ui.colored_label(
                                    theme::TEXT_MUTED,
                                    egui::RichText::new(dl_str).size(11.0),
                                );
                            });
                        });
                    });
                    ui.add_space(theme::SP_XS);
                }

                if let Some((token, action)) = action {
                    match action {
                        ShareAction::Delete => app.delete_share(token),
                        ShareAction::Enable => app.toggle_share_enabled(token, true),
                        ShareAction::Disable => app.toggle_share_enabled(token, false),
                    }
                }
            });

        ui.add_space(theme::SP_XS);
        ui_helpers::stat_row(ui, "分享总数", &app.share_list_cache.len().to_string());
    });
}

enum ShareAction {
    Delete,
    Enable,
    Disable,
}