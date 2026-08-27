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
        ui.add_space(theme::SP_MD);

        render_stats_panel(ui, app);

        // 编辑分享弹窗
        if app.share_editing_token.is_some() {
            render_edit_modal(ui.ctx(), app);
        }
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
                // U2: 目录扫描开销大，仅在路径变化时重新统计，避免每帧卡 UI
                let (count, size) = if app
                    .share_form_size_cache
                    .as_ref()
                    .map(|(p, _)| p == &app.share_form_path)
                    .unwrap_or(false)
                {
                    app.share_form_size_cache.as_ref().unwrap().1
                } else {
                    let result = count_dir(&path);
                    app.share_form_size_cache = Some((app.share_form_path.clone(), result));
                    result
                };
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

        // 自定义短链接
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "自定义链接");
            ui.add(
                egui::TextEdit::singleline(&mut app.share_form_custom_token)
                    .desired_width(160.0)
                    .hint_text("留空则随机生成"),
            );
            ui.add_space(theme::SP_SM);
            ui.colored_label(
                theme::TEXT_MUTED,
                egui::RichText::new("如 my-doc，生成 http://ip:port/d/my-doc").size(11.0),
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

        let filter = match app.share_list_filter {
            1 => ShareListFilter::File,
            2 => ShareListFilter::Dir,
            3 => ShareListFilter::Upload,
            _ => ShareListFilter::All,
        };
        let stats = compute_share_list_stats(&app.share_list_cache);
        let filtered_records =
            filter_share_records(&app.share_list_cache, filter, &app.share_list_search);

        // 工具栏
        ui.horizontal(|ui| {
            if ui.button("刷新").clicked() {
                app.refresh_share_list();
            }
            ui.add_space(theme::SP_SM);
            ui_helpers::stat_row(ui, "当前结果", &filtered_records.len().to_string());
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui_helpers::danger_button(ui, "清除全部").clicked() {
                    app.clear_all_shares();
                }
            });
        });
        ui.add_space(theme::SP_SM);

        // 批量操作工具栏
        if !app.share_selected_tokens.is_empty() {
            ui.horizontal(|ui| {
                ui.label(egui::RichText::new(format!("已选 {} 项", app.share_selected_tokens.len())).color(theme::TEXT_SECONDARY));
                ui.separator();
                if ui.button("全选/取消").clicked() {
                    app.toggle_select_all();
                }
                if ui.button("批量删除").clicked() {
                    app.batch_delete_shares();
                }
                if ui.button("批量禁用").clicked() {
                    app.batch_disable_shares();
                }
                if ui.button("批量启用").clicked() {
                    app.batch_enable_shares();
                }
            });
            ui.add_space(theme::SP_SM);
        } else {
            ui.horizontal(|ui| {
                if ui.button("全选").clicked() {
                    app.toggle_select_all();
                }
            });
            ui.add_space(theme::SP_SM);
        }

        ui.horizontal_wrapped(|ui| {
            ui_helpers::status_pill(ui, &format!("全部 {}", stats.all), theme::PRIMARY);
            ui_helpers::status_pill(ui, &format!("文件 {}", stats.file), theme::PRIMARY);
            ui_helpers::status_pill(ui, &format!("目录 {}", stats.dir), theme::ACCENT);
            ui_helpers::status_pill(ui, &format!("上传 {}", stats.upload), theme::WARN);
            ui_helpers::status_pill(ui, &format!("启用 {}", stats.enabled), theme::SUCCESS);
        });
        ui.add_space(theme::SP_SM);

        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "搜索");
            ui.add(
                egui::TextEdit::singleline(&mut app.share_list_search)
                    .desired_width(220.0)
                    .hint_text("备注、路径、token"),
            );
            if !app.share_list_search.is_empty() && ui.button("清空").clicked() {
                app.share_list_search.clear();
            }
        });
        ui.add_space(theme::SP_XS);
        ui.horizontal_wrapped(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "筛选");
            for (idx, item) in [
                ShareListFilter::All,
                ShareListFilter::File,
                ShareListFilter::Dir,
                ShareListFilter::Upload,
            ]
            .into_iter()
            .enumerate()
            {
                let selected = app.share_list_filter == idx as u8;
                if ui.selectable_label(selected, item.label()).clicked() {
                    app.share_list_filter = idx as u8;
                }
            }
        });
        ui.add_space(theme::SP_SM);

        if filtered_records.is_empty() {
            ui_helpers::empty_state(ui, "⌕", "没有匹配的分享记录，试试调整搜索词或筛选条件");
            return;
        }

        egui::ScrollArea::vertical()
            .max_height(400.0)
            .show(ui, |ui| {
                let mut action: Option<(String, ShareAction)> = None;
                for record in filtered_records {
                    // 每条分享记录使用独立小卡片
                    ui_helpers::card_frame(ui, |ui| {
                        // 第一行：选择框 + 备注 + 类型 + 密码标记
                        ui.horizontal(|ui| {
                            let mut is_selected = app.share_selected_tokens.contains(&record.token);
                            if ui.checkbox(&mut is_selected, "").changed() {
                                if is_selected {
                                    app.share_selected_tokens.insert(record.token.clone());
                                } else {
                                    app.share_selected_tokens.remove(&record.token);
                                }
                            }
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
                            ui.add_space(theme::SP_SM);
                            ui.colored_label(
                                theme::TEXT_MUTED,
                                egui::RichText::new(format!("🔑 {}", record.token)).size(11.0),
                            );
                        });

                        ui.add_space(theme::SP_XS);

                        // 第四行：操作按钮（靠右对齐）
                        ui.horizontal(|ui| {
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    let token = record.token.clone();
                                    if ui.button("编辑").clicked() {
                                        app.open_edit_share(token.clone());
                                    }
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShareListFilter {
    All,
    File,
    Dir,
    Upload,
}

impl ShareListFilter {
    fn label(self) -> &'static str {
        match self {
            Self::All => "全部",
            Self::File => "文件",
            Self::Dir => "目录",
            Self::Upload => "上传",
        }
    }

    fn matches(self, kind: &crate::share::ShareKind) -> bool {
        match self {
            Self::All => true,
            Self::File => matches!(kind, crate::share::ShareKind::File { .. }),
            Self::Dir => matches!(kind, crate::share::ShareKind::Dir { .. }),
            Self::Upload => matches!(kind, crate::share::ShareKind::Upload { .. }),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct ShareListStats {
    all: usize,
    file: usize,
    dir: usize,
    upload: usize,
    enabled: usize,
}

fn compute_share_list_stats(records: &[crate::share::ShareRecord]) -> ShareListStats {
    let mut stats = ShareListStats::default();
    for record in records {
        stats.all += 1;
        if record.enabled {
            stats.enabled += 1;
        }
        match record.kind {
            crate::share::ShareKind::File { .. } => stats.file += 1,
            crate::share::ShareKind::Dir { .. } => stats.dir += 1,
            crate::share::ShareKind::Upload { .. } => stats.upload += 1,
        }
    }
    stats
}

fn filter_share_records(
    records: &[crate::share::ShareRecord],
    filter: ShareListFilter,
    keyword: &str,
) -> Vec<crate::share::ShareRecord> {
    let keyword = keyword.trim().to_ascii_lowercase();
    records
        .iter()
        .filter(|record| filter.matches(&record.kind))
        .filter(|record| {
            if keyword.is_empty() {
                return true;
            }
            let path_label = record.kind.path_label();
            contains_ignore_ascii_case(record.label.as_str(), &keyword)
                || contains_ignore_ascii_case(&path_label, &keyword)
                || contains_ignore_ascii_case(record.token.as_str(), &keyword)
                || contains_ignore_ascii_case(record.kind.type_label(), &keyword)
        })
        .cloned()
        .collect()
}

/// 无分配的 ASCII 不区分大小写 contains 检查
fn contains_ignore_ascii_case(haystack: &str, needle_lower: &str) -> bool {
    let h = haystack.as_bytes();
    let n = needle_lower.as_bytes();
    if n.is_empty() {
        return true;
    }
    if h.len() < n.len() {
        return false;
    }
    'outer: for i in 0..=h.len() - n.len() {
        for (j, &nb) in n.iter().enumerate() {
            let hb = h[i + j];
            if hb != nb && hb.to_ascii_lowercase() != nb {
                continue 'outer;
            }
        }
        return true;
    }
    false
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

/// 分享统计面板（读取缓存统计数据）
fn render_stats_panel(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::card_with_header(ui, "下载统计", theme::ACCENT, |ui| {
        if app.share_stats_cache.is_none() {
            ui_helpers::empty_state(ui, "📊", "统计数据将在服务启动后自动加载");
            return;
        }
        let stats = app.share_stats_cache.as_ref().unwrap();
        let total_downloads = stats.total_downloads;
        let total_bytes = stats.total_bytes;
        let today_downloads = stats.today_downloads;
        let today_bytes = stats.today_bytes;

        // 概览卡片
        ui.horizontal(|ui| {
            ui_helpers::stat_row(ui, "总下载", &format!("{total_downloads} 次"));
            ui.separator();
            ui_helpers::stat_row(ui, "总流量", &format_bytes(total_bytes));
        });
        ui.add_space(theme::SP_SM);
        ui.horizontal(|ui| {
            ui_helpers::stat_row(ui, "今日下载", &format!("{today_downloads} 次"));
            ui.separator();
            ui_helpers::stat_row(ui, "今日流量", &format_bytes(today_bytes));
        });
        ui.add_space(theme::SP_MD);

        // 热门分享
        if !stats.top_shares.is_empty() {
            ui.label(
                egui::RichText::new("热门分享")
                    .strong()
                    .color(theme::TEXT_SECONDARY),
            );
            ui.add_space(theme::SP_SM);
            for (_token, label, count) in &stats.top_shares {
                ui.horizontal(|ui| {
                    ui.label(egui::RichText::new(label).color(theme::TEXT_PRIMARY));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        ui.label(egui::RichText::new(format!("{count} 次")).color(theme::MUTED));
                    });
                });
            }
            ui.add_space(theme::SP_MD);
        }

        // 下载趋势（简单文本柱状图）
        if !stats.daily_trend.is_empty() {
            ui.label(
                egui::RichText::new("近 7 天趋势")
                    .strong()
                    .color(theme::TEXT_SECONDARY),
            );
            ui.add_space(theme::SP_SM);
            let max_count = stats.daily_trend.iter().map(|(_, c)| *c).max().unwrap_or(1).max(1);
            for (day, count) in &stats.daily_trend {
                let bar_len = (*count as f32 / max_count as f32 * 20.0) as usize;
                let bar: String = "█".repeat(bar_len);
                ui.horizontal(|ui| {
                    ui.label(
                        egui::RichText::new(day)
                            .family(egui::FontFamily::Monospace)
                            .color(theme::TEXT_PRIMARY),
                    );
                    ui.label(
                        egui::RichText::new(format!("{bar} {count}"))
                            .family(egui::FontFamily::Monospace)
                            .color(theme::ACCENT),
                    );
                });
            }
        }
    });
}

/// 编辑分享弹窗：修改备注/启用/密码/过期/下载上限，并可重新指向新路径
fn render_edit_modal(ctx: &egui::Context, app: &mut AutosyncApp) {
    let token = app.share_editing_token.clone().unwrap_or_default();
    let kind_label = match app.share_edit_kind {
        0 => "文件下载",
        1 => "目录下载",
        _ => "上传收件箱",
    };
    let current_path = app
        .share_list_cache
        .iter()
        .find(|r| r.token == token)
        .map(|r| r.kind.path_label())
        .unwrap_or_default();
    let mut open = true;
    ui_helpers::centered_modal(ctx, "编辑分享", &mut open, |ui| {
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "链接");
            ui.colored_label(theme::TEXT_PRIMARY, &token);
            ui.add_space(theme::SP_SM);
            ui.colored_label(theme::ACCENT, kind_label);
        });
        ui.add_space(theme::SP_XS);
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "当前路径");
            ui.colored_label(theme::TEXT_SECONDARY, &current_path);
        });

        ui.add_space(theme::SP_SM);

        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_MUTED, "备注");
            ui.add(
                egui::TextEdit::singleline(&mut app.share_edit_label)
                    .desired_width(300.0)
                    .hint_text("可选"),
            );
        });
        ui.add_space(theme::SP_XS);
        ui.checkbox(&mut app.share_edit_enabled, "启用该分享");

        ui.add_space(theme::SP_SM);
        ui.colored_label(theme::TEXT_MUTED, "重新指向路径（留空则保持当前）");
        ui.horizontal(|ui| {
            ui.add(
                egui::TextEdit::singleline(&mut app.share_edit_new_path)
                    .desired_width(280.0)
                    .hint_text("点击右侧按钮重新选择"),
            );
            if ui.button("选择…").clicked() {
                app.pick_edit_path();
            }
        });

        ui.add_space(theme::SP_SM);
        ui.checkbox(&mut app.share_edit_change_pwd, "修改访问密码");
        if app.share_edit_change_pwd {
            ui.horizontal(|ui| {
                ui.add(
                    egui::TextEdit::singleline(&mut app.share_edit_password)
                        .desired_width(220.0)
                        .hint_text("输入新密码")
                        .password(true),
                );
                ui.checkbox(&mut app.share_edit_clear_pwd, "清除密码");
            });
        }

        ui.add_space(theme::SP_XS);
        ui.checkbox(&mut app.share_edit_change_expire, "修改过期时间");
        if app.share_edit_change_expire {
            ui.horizontal_wrapped(|ui| {
                for preset in ShareExpirePreset::all() {
                    let selected = app.share_edit_expire == *preset;
                    if ui
                        .add(egui::SelectableLabel::new(
                            selected,
                            egui::RichText::new(preset.label()).size(12.0),
                        ))
                        .clicked()
                    {
                        app.share_edit_expire = *preset;
                    }
                }
            });
        }

        ui.add_space(theme::SP_XS);
        ui.checkbox(&mut app.share_edit_change_max_dl, "修改下载次数上限");
        if app.share_edit_change_max_dl {
            ui.horizontal(|ui| {
                ui.colored_label(theme::TEXT_MUTED, "上限");
                ui.add(
                    egui::TextEdit::singleline(&mut app.share_edit_max_dl)
                        .desired_width(100.0)
                        .hint_text("空=不限"),
                );
            });
        }

        if !app.share_edit_message.is_empty() {
            ui.add_space(theme::SP_XS);
            ui.colored_label(theme::DANGER, &app.share_edit_message);
        }

        ui.add_space(theme::SP_MD);
        ui.horizontal(|ui| {
            if ui.button("取消").clicked() {
                app.share_editing_token = None;
            }
            if ui_helpers::primary_button(ui, "保存").clicked() {
                app.apply_edit_share();
            }
        });
    });
    if !open {
        app.share_editing_token = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Local;
    use std::path::PathBuf;

    fn make_record(
        token: &str,
        label: &str,
        kind: crate::share::ShareKind,
        enabled: bool,
    ) -> crate::share::ShareRecord {
        crate::share::ShareRecord {
            token: token.to_string(),
            kind,
            created_at: Local::now(),
            expires_at: None,
            max_downloads: None,
            download_count: 0,
            enabled,
            label: label.to_string(),
            password: None,
            custom: false,
        }
    }

    #[test]
    fn filter_share_records_by_kind_and_keyword() {
        let records = vec![
            make_record(
                "aaa111",
                "工作文档",
                crate::share::ShareKind::File {
                    path: PathBuf::from("/tmp/work/report.pdf"),
                    size: 12,
                    hash: String::new(),
                },
                true,
            ),
            make_record(
                "bbb222",
                "素材目录",
                crate::share::ShareKind::Dir {
                    path: PathBuf::from("/tmp/assets"),
                    file_count: 2,
                    total_size: 24,
                },
                false,
            ),
            make_record(
                "ccc333",
                "客户收件箱",
                crate::share::ShareKind::Upload {
                    dir: PathBuf::from("/tmp/inbox"),
                    allow_overwrite: false,
                },
                true,
            ),
        ];

        let filtered = filter_share_records(&records, ShareListFilter::Upload, "客户");
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].token, "ccc333");
    }

    #[test]
    fn compute_share_list_stats_counts_kinds_and_enabled() {
        let records = vec![
            make_record(
                "aaa111",
                "文件一",
                crate::share::ShareKind::File {
                    path: PathBuf::from("/tmp/a.txt"),
                    size: 1,
                    hash: String::new(),
                },
                true,
            ),
            make_record(
                "bbb222",
                "目录一",
                crate::share::ShareKind::Dir {
                    path: PathBuf::from("/tmp/dir"),
                    file_count: 3,
                    total_size: 9,
                },
                false,
            ),
            make_record(
                "ccc333",
                "上传一",
                crate::share::ShareKind::Upload {
                    dir: PathBuf::from("/tmp/upload"),
                    allow_overwrite: false,
                },
                true,
            ),
        ];

        let stats = compute_share_list_stats(&records);
        assert_eq!(
            stats,
            ShareListStats {
                all: 3,
                file: 1,
                dir: 1,
                upload: 1,
                enabled: 2,
            }
        );
    }
}
