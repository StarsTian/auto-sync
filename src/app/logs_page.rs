// 日志页：展示日志条目，按级别过滤 + 关键字搜索，支持清空与自动滚动

use eframe::egui;

use super::AutosyncApp;
use super::theme;
use super::ui_helpers;

/// 日志级别数值，便于过滤比较（数值越大级别越高）
fn level_rank(l: &str) -> u8 {
    match l {
        "ERROR" => 3,
        "WARN" => 2,
        "INFO" => 1,
        _ => 0,
    }
}

pub fn render(ui: &mut egui::Ui, app: &mut AutosyncApp) {
    ui_helpers::section_title(ui, "日志");
    ui_helpers::section_subtitle(ui, "查看同步过程的实时日志记录");
    ui.add_space(theme::SP_MD);

    // 工具栏：级别过滤 + 搜索框 + 自动滚动 + 清空 + 计数
    ui_helpers::card_with_header(ui, "过滤器", theme::PRIMARY, |ui| {
        ui.horizontal(|ui| {
            ui.colored_label(theme::TEXT_SECONDARY, "级别:");
            egui::ComboBox::from_id_source("log_filter_combo")
                .selected_text(app.log_filter.as_str())
                .show_ui(ui, |ui| {
                    ui.selectable_value(&mut app.log_filter, "INFO".to_string(), "INFO");
                    ui.selectable_value(&mut app.log_filter, "WARN".to_string(), "WARN");
                    ui.selectable_value(&mut app.log_filter, "ERROR".to_string(), "ERROR");
                });
            ui.separator();
            ui.colored_label(theme::TEXT_SECONDARY, "搜索:");
            ui.add(
                egui::TextEdit::singleline(&mut app.log_search)
                    .desired_width(180.0)
                    .hint_text("关键字过滤"),
            );
            ui.separator();
            ui.checkbox(&mut app.auto_scroll, "自动滚动");
            if ui.button("清空").clicked() {
                app.log_buffer.clear();
            }
            ui_helpers::status_pill(ui, &format!("共 {} 条", app.log_buffer.len()), theme::TEXT_MUTED);
        });
    });

    ui.add_space(theme::SP_MD);

    // 仅显示不低于所选级别 且 匹配搜索关键字（空串=不过滤）的日志
    let min_level = level_rank(app.log_filter.as_str());
    let search = app.log_search.trim().to_lowercase();
    let filtered: Vec<&crate::logger::LogEntry> = app
        .log_buffer
        .iter()
        .filter(|e| level_rank(e.level.as_str()) >= min_level)
        .filter(|e| {
            search.is_empty() || e.message.to_lowercase().contains(&search)
        })
        .collect();

    if filtered.is_empty() {
        ui_helpers::card_with_header(ui, "日志记录", theme::ACCENT, |ui| {
            ui_helpers::empty_state(
                ui,
                "≡",
                if app.log_buffer.is_empty() {
                    "暂无日志"
                } else {
                    "无匹配日志，试试调整级别过滤或搜索关键字"
                },
            );
        });
        return;
    }

    ui_helpers::card_with_header(ui, "日志记录", theme::ACCENT, |ui| {
        egui::ScrollArea::vertical()
            .auto_shrink([false, false])
            .stick_to_bottom(app.auto_scroll)
            .max_height(ui.available_height() - 8.0)
            .show(ui, |ui| {
                for entry in filtered {
                    let color = match entry.level.as_str() {
                        "ERROR" => theme::DANGER,
                        "WARN" => theme::WARN,
                        "INFO" => theme::SUCCESS,
                        _ => theme::TEXT_MUTED,
                    };
                    ui.horizontal(|ui| {
                        ui.colored_label(
                            theme::TEXT_MUTED,
                            egui::RichText::new(entry.timestamp.as_str())
                                .monospace()
                                .size(11.0),
                        );
                        // 级别用 pill 风格
                        ui_helpers::status_pill(ui, entry.level.as_str(), color);
                        ui.label(
                            egui::RichText::new(entry.message.as_str())
                                .color(theme::TEXT_PRIMARY)
                                .size(12.0),
                        );
                    });
                    ui.add_space(theme::SP_XS);
                }
            });
    });
}
