// 链接分享页：将本机作为服务端存储空间，生成短链接供浏览器上传/下载
//
// 页面结构（按条件渲染）：
//   1. 服务控制    - 启动/停止服务、端口配置、本机 IP 选择
//   2. 功能说明    - 仅服务未启动时显示，引导用户理解功能
//   3. 创建分享    - 选择文件/目录、分享类型、过期时间、下载次数、备注、密码
//   4. 链接展示    - 最近创建的分享 URL + 二维码，可复制
//   5. 分享列表    - 所有分享记录，复制/启停/删除，统一卡片布局
//   6. 消息通知    - 操作反馈（浮动卡片样式）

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
    } else {
        render_feature_guide(ui);
    }

    // 消息通知（浮动卡片样式，醒目展示）
    if !app.share_message.is_empty() {
        ui.add_space(theme::SP_MD);
        render_message_toast(ui, &app.share_message.clone());
    }
}

// === 消息通知（卡片样式，根据内容着色） ===
fn render_message_toast(ui: &mut egui::Ui, msg: &str) {
    let is_error = msg.contains("失败") || msg.contains("错误");
    let is_success = msg.contains("已创建") || msg.contains("已删除") || msg.contains("已启动");
    let color = if is_error {
        theme::DANGER
    } else if is_success {
        theme::SUCCESS
    } else {
        theme::WARN
    };
    let icon = if is_error { "✗" } else if is_success { "✓" } else { "ℹ" };

    let frame = egui::Frame::group(ui.style())
        .fill(egui::Color32::from_rgba_premultiplied(
            color.r(),
            color.g(),
            color.b(),
            20,
        ))
        .stroke(egui::Stroke::new(1.0, color))
        .rounding(egui::Rounding::same(8.0))
        .inner_margin(egui::Margin::symmetric(14.0, 10.0));
    frame.show(ui, |ui| {
        ui.horizontal(|ui| {
            ui.colored_label(color, egui::RichText::new(icon).size(14.0).strong());
            ui.add_space(theme::SP_SM);
            ui.label(
                egui::RichText::new(msg)
                    .size(12.0)
                    .color(theme::TEXT_PRIMARY),
            );
        });
    });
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

            // 本机 IP 选择 + 快速预览完整 URL
            ui.horizontal(|ui| {
                ui.colored_label(theme::TEXT_MUTED, "本机 IP");
                let ips = app.share_local_ips.clone();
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

// === 功能说明卡片（仅服务未启动时显示） ===
fn render_feature_guide(ui: &mut egui::Ui) {
    ui_helpers::card_with_header(ui, "功能说明", theme::ACCENT, |ui| {
        let features = [
            ("📁", "文件下载", "生成短链接，浏览器点击即下载"),
            ("📂", "目录下载", "分享整个目录，浏览器获取文件清单"),
            ("📤", "上传收件箱", "生成收件箱链接，他人可上传文件给你"),
            ("🔒", "密码保护", "可选设置访问密码，保护敏感分享"),
            ("⏰", "过期控制", "设置过期时间或下载次数限制"),
            ("📱", "二维码", "自动生成二维码，方便手机扫码访问"),
        ];
        for (icon, title, desc) in features {
            ui.horizontal(|ui| {
                ui.label(egui::RichText::new(icon).size(16.0));
                ui.add_space(theme::SP_SM);
                ui.colored_label(
                    theme::TEXT_PRIMARY,
                    egui::RichText::new(title).size(13.0).strong(),
                );
                ui.add_space(theme::SP_SM);
                ui.colored_label(
                    theme::TEXT_MUTED,
                    egui::RichText::new(desc).size(11.0),
                );
            });
            ui.add_space(theme::SP_XS);
        }
    });
}

// === 卡片 2：创建分享 ===
fn render_create_share(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "创建分享", theme::ACCENT, |ui| {
        // 路径选择 + 文件大小显示
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "路径");
            ui.add(
                egui::TextEdit::singleline(&mut app.share_form_path)
                    .desired_width(320.0)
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

        // 显示选中文件/目录的大小
        if !app.share_form_path.is_empty() {
            let path = std::path::PathBuf::from(&app.share_form_path);
            let size_str = if path.is_file() {
                std::fs::metadata(&path)
                    .map(|m| format_bytes(m.len()))
                    .unwrap_or_default()
            } else if path.is_dir() {
                let (count, size) = count_dir(&path);
                format!("{} 个文件 · {}", count, format_bytes(size))
            } else {
                "路径不存在".to_string()
            };
            if !size_str.is_empty() {
                ui.add_space(theme::SP_XS);
                ui.colored_label(
                    theme::TEXT_MUTED,
                    egui::RichText::new(format!("📊 {}", size_str)).size(11.0),
                );
            }
        }

        ui.add_space(theme::SP_XS);

        // 分享类型（用 SelectableLabel 美化）
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "类型");
            let kinds = [("文件下载", 0u8), ("目录下载", 1u8), ("上传收件箱", 2u8)];
            for (label, val) in kinds {
                let selected = app.share_form_kind == val;
                if ui
                    .add(egui::SelectableLabel::new(
                        selected,
                        egui::RichText::new(label).size(12.0),
                    ))
                    .clicked()
                {
                    app.share_form_kind = val;
                }
            }
        });

        ui.add_space(theme::SP_XS);

        // 过期时间（用 SelectableLabel 美化）
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "过期");
            for preset in ShareExpirePreset::all() {
                let selected = app.share_form_expire == *preset;
                if ui
                    .add(egui::SelectableLabel::new(
                        selected,
                        egui::RichText::new(preset.label()).size(12.0),
                    ))
                    .clicked()
                {
                    app.share_form_expire = *preset;
                }
            }
        });

        ui.add_space(theme::SP_XS);

        // 下载次数限制 + 备注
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
                    .desired_width(160.0)
                    .hint_text("可选"),
            );
        });

        ui.add_space(theme::SP_XS);

        // 访问密码
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "访问密码");
            ui.add(
                egui::TextEdit::singleline(&mut app.share_form_password)
                    .desired_width(160.0)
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
            let mut url_edit = url.clone();
            ui.add(
                egui::TextEdit::singleline(&mut url_edit)
                    .desired_width(400.0)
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

        // 二维码展示（固定尺寸 160x160）
        ui.add_space(theme::SP_SM);
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "二维码");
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
                // 固定显示尺寸 160x160（egui 0.27 ui.image 只接受一个参数，需用 Image 组件指定大小）
                ui.add(
                    egui::Image::from(&texture)
                        .fit_to_exact_size(egui::vec2(160.0, 160.0)),
                );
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

        // 工具栏
        ui.horizontal(|ui| {
            if ui.button("刷新").clicked() {
                app.refresh_share_list();
            }
            ui.add_space(theme::SP_SM);
            ui_helpers::stat_row(ui, "分享总数", &app.share_list_cache.len().to_string());
        });
        ui.add_space(theme::SP_SM);

        egui::ScrollArea::vertical()
            .max_height(400.0)
            .show(ui, |ui| {
                let mut action: Option<(String, ShareAction)> = None;
                for record in &app.share_list_cache {
                    // 每条分享记录使用独立小卡片
                    ui_helpers::card_frame(ui, |ui| {
                        // 第一行：备注 + 类型 + 密码标记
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
                            ui.add_space(theme::SP_XS);
                            ui.colored_label(
                                theme::TEXT_MUTED,
                                egui::RichText::new(record.kind.type_label()).size(11.0),
                            );
                            if record.password.is_some() {
                                ui.add_space(theme::SP_XS);
                                ui.colored_label(
                                    theme::ACCENT,
                                    egui::RichText::new("🔒").size(11.0),
                                );
                            }
                        });

                        ui.add_space(theme::SP_XS);

                        // 第二行：文件路径
                        let path_str = record.kind.path_label();
                        if !path_str.is_empty() {
                            ui.horizontal(|ui| {
                                ui.label(
                                    egui::RichText::new(format!("📁 {}", path_str))
                                        .size(10.0)
                                        .color(theme::TEXT_MUTED),
                                );
                            });
                            ui.add_space(theme::SP_XS);
                        }

                        // 第三行：过期 + 下载次数 + 状态
                        ui.horizontal(|ui| {
                            let expire_str = match record.expires_at {
                                None => "永不过期".to_string(),
                                Some(t) => format!("到期 {}", t.format("%m-%d %H:%M")),
                            };
                            ui.colored_label(
                                theme::TEXT_MUTED,
                                egui::RichText::new(format!("⏰ {}", expire_str)).size(11.0),
                            );
                            ui.add_space(theme::SP_SM);

                            let dl_str = match record.max_downloads {
                                None => format!("📥 {}/∞", record.download_count),
                                Some(max) => format!("📥 {}/{}", record.download_count, max),
                            };
                            ui.colored_label(
                                theme::TEXT_MUTED,
                                egui::RichText::new(dl_str).size(11.0),
                            );
                            ui.add_space(theme::SP_SM);

                            if record.enabled {
                                ui_helpers::status_pill(ui, "启用", theme::SUCCESS);
                            } else {
                                ui_helpers::status_pill(ui, "禁用", theme::WARN);
                            }
                        });

                        ui.add_space(theme::SP_XS);

                        // 第四行：操作按钮（靠右对齐）
                        ui.horizontal(|ui| {
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    let token = record.token.clone();
                                    if ui_helpers::danger_button(ui, "删除").clicked() {
                                        action = Some((token.clone(), ShareAction::Delete));
                                    }
                                    if record.enabled {
                                        if ui.button("禁用").clicked() {
                                            action =
                                                Some((token.clone(), ShareAction::Disable));
                                        }
                                    } else {
                                        if ui.button("启用").clicked() {
                                            action =
                                                Some((token.clone(), ShareAction::Enable));
                                        }
                                    }
                                    if ui.button("复制链接").clicked() {
                                        let url =
                                            app.share_url(&token, record.kind.url_prefix());
                                        ui.output_mut(|o| o.copied_text = url);
                                    }
                                },
                            );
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
    });
}

enum ShareAction {
    Delete,
    Enable,
    Disable,
}

/// 格式化字节数为人类可读字符串
fn format_bytes(b: u64) -> String {
    if b < 1024 {
        format!("{} B", b)
    } else if b < 1048576 {
        format!("{:.1} KB", b as f64 / 1024.0)
    } else if b < 1073741824 {
        format!("{:.1} MB", b as f64 / 1048576.0)
    } else {
        format!("{:.2} GB", b as f64 / 1073741824.0)
    }
}

/// 递归统计目录下文件数和总大小
fn count_dir(path: &std::path::Path) -> (u64, u64) {
    let mut file_count = 0u64;
    let mut total_size = 0u64;
    for entry in walkdir::WalkDir::new(path).into_iter().filter_map(|e| e.ok()) {
        if entry.file_type().is_file() {
            file_count += 1;
            if let Ok(meta) = entry.metadata() {
                total_size += meta.len();
            }
        }
    }
    (file_count, total_size)
}
