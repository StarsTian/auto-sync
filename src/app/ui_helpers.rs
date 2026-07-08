// 共享 UI helper：封装重复组件，统一行为与视觉
//
// 提供：带标题卡片、章节标题、统计磁贴、侧栏 Tab 按钮、
// 状态药丸、条纹表格、居中模态、失败列表、空状态、统计行、危险按钮。
// 所有组件使用 theme 设计令牌，保证视觉一致性。

use std::path::PathBuf;

use eframe::egui;

use super::theme;

/// 带标题与彩色 accent 条的卡片：顶部一条主色细线 + 标题 + 内容。
/// 视觉层次比纯 `ui.strong("标题")` 更清晰，是页面分区的标准容器。
pub fn card_with_header(
    ui: &mut egui::Ui,
    title: &str,
    accent: egui::Color32,
    add_contents: impl FnOnce(&mut egui::Ui),
) {
    let width = ui.available_width();
    let frame = egui::Frame::group(ui.style())
        .fill(theme::CARD_BG)
        .stroke(egui::Stroke::new(1.0, theme::CARD_BORDER))
        .rounding(egui::Rounding::same(theme::CARD_CORNER))
        .inner_margin(egui::Margin {
            left: theme::CARD_PADDING,
            right: theme::CARD_PADDING,
            top: theme::CARD_PADDING_SM,
            bottom: theme::CARD_PADDING,
        })
        .shadow(theme::CARD_SHADOW);
    frame.show(ui, |ui| {
        ui.set_min_width(width - theme::CARD_PADDING * 2.0);
        // 标题行：左侧 3px accent 竖条 + 标题文字
        ui.horizontal(|ui| {
            let (rect, _) =
                ui.allocate_exact_size(egui::vec2(3.0, 16.0), egui::Sense::hover());
            ui.painter().rect_filled(
                rect,
                egui::Rounding::same(1.5),
                accent,
            );
            ui.add_space(theme::SP_SM);
            ui.label(
                egui::RichText::new(title)
                    .strong()
                    .size(14.0)
                    .color(theme::TEXT_PRIMARY),
            );
        });
        ui.add_space(theme::SP_SM);
        add_contents(ui);
    });
}

/// 无标题的卡片容器：仅提供圆角、背景、边框，用于列表项等内嵌卡片。
pub fn card_frame(ui: &mut egui::Ui, add_contents: impl FnOnce(&mut egui::Ui)) {
    let frame = egui::Frame::group(ui.style())
        .fill(theme::CARD_BG)
        .stroke(egui::Stroke::new(1.0, theme::CARD_BORDER))
        .rounding(egui::Rounding::same(theme::CARD_CORNER))
        .inner_margin(egui::Margin::symmetric(theme::CARD_PADDING, theme::CARD_PADDING_SM));
    frame.show(ui, add_contents);
}

/// 章节标题：accent 竖条 + 标题文字，用于页面顶部的页面名标题。
/// 比纯 `ui.heading` 更有视觉锚点。
pub fn section_title(ui: &mut egui::Ui, text: &str) {
    ui.horizontal(|ui| {
        let (rect, _) =
            ui.allocate_exact_size(egui::vec2(4.0, 22.0), egui::Sense::hover());
        ui.painter().rect_filled(
            rect,
            egui::Rounding::same(2.0),
            theme::PRIMARY,
        );
        ui.add_space(theme::SP_SM);
        ui.label(
            egui::RichText::new(text)
                .strong()
                .size(20.0)
                .color(theme::TEXT_PRIMARY),
        );
    });
}

/// 副标题：用于章节标题下方的小字说明。
pub fn section_subtitle(ui: &mut egui::Ui, text: &str) {
    ui.colored_label(theme::TEXT_MUTED, egui::RichText::new(text).size(12.0));
}

/// 统计磁贴：标签在上、数值在下，整体带浅色背景的小方块。
/// 用于关键指标展示（如复制/跳过/失败计数、字节数）。
/// `value_color` 为 None 时使用主题主文字色。
pub fn stat_tile(
    ui: &mut egui::Ui,
    label: &str,
    value: &str,
    value_color: Option<egui::Color32>,
) {
    let tile_w = 110.0;
    let tile_h = 56.0;
    let (rect, _) =
        ui.allocate_exact_size(egui::vec2(tile_w, tile_h), egui::Sense::hover());
    let rounding = egui::Rounding::same(8.0);
    ui.painter().rect_filled(
        rect,
        rounding,
        theme::CARD_BG_ELEVATED,
    );
    ui.painter().rect_stroke(
        rect,
        rounding,
        egui::Stroke::new(1.0, theme::BORDER_SUBTLE),
    );
    // 文本居中绘制
    let label_galley = ui.painter().layout_no_wrap(
        label.to_string(),
        egui::FontId::proportional(11.0),
        theme::TEXT_MUTED,
    );
    let value_color = value_color.unwrap_or(theme::TEXT_PRIMARY);
    let value_galley = ui.painter().layout_no_wrap(
        value.to_string(),
        egui::FontId::proportional(18.0),
        value_color,
    );
    let label_pos = egui::pos2(
        rect.min.x + (rect.width() - label_galley.size().x) / 2.0,
        rect.min.y + 8.0,
    );
    let value_pos = egui::pos2(
        rect.min.x + (rect.width() - value_galley.size().x) / 2.0,
        rect.min.y + 8.0 + 14.0,
    );
    ui.painter()
        .add(egui::Shape::galley(label_pos, label_galley, theme::TEXT_MUTED));
    ui.painter()
        .add(egui::Shape::galley(value_pos, value_galley, value_color));
}

/// 侧栏 Tab 按钮：垂直排列 icon + 文字，active 时左侧 accent 竖条 + 主色背景。
/// 返回是否被点击。
#[allow(dead_code)]
pub fn sidebar_tab_button(
    ui: &mut egui::Ui,
    active: bool,
    icon: &str,
    label: &str,
) -> bool {
    sidebar_tab_button_with_badge(ui, active, icon, label, None)
}

/// 侧栏 Tab 按钮（带活动徽标）：垂直排列 icon + 文字 + 可选小圆点徽标。
/// `badge_color` 为 Some 时在按钮右侧显示小圆点，表示该页面有活动状态。
/// 返回是否被点击。
pub fn sidebar_tab_button_with_badge(
    ui: &mut egui::Ui,
    active: bool,
    icon: &str,
    label: &str,
    badge_color: Option<egui::Color32>,
) -> bool {
    let width = ui.available_width();
    let height = 42.0;
    let (rect, mut response) =
        ui.allocate_exact_size(egui::vec2(width, height), egui::Sense::click());
    let hovered = response.hovered();
    let bg = if active {
        egui::Color32::from_rgba_premultiplied(56, 132, 246, 50)
    } else if hovered {
        theme::CARD_BG_HOVER
    } else {
        egui::Color32::TRANSPARENT
    };
    let rounding = egui::Rounding::same(8.0);
    ui.painter().rect_filled(rect, rounding, bg);

    // active 时左侧 accent 竖条
    if active {
        let bar_rect = egui::Rect::from_min_size(
            egui::pos2(rect.min.x, rect.min.y + 6.0),
            egui::vec2(3.0, rect.height() - 12.0),
        );
        ui.painter().rect_filled(bar_rect, egui::Rounding::same(1.5), theme::PRIMARY);
    }

    let text_color = if active {
        theme::TEXT_PRIMARY
    } else if hovered {
        theme::TEXT_SECONDARY
    } else {
        theme::TEXT_MUTED
    };
    let icon_color = if active { theme::PRIMARY } else { text_color };

    // icon + label 居中横向排列
    let icon_galley = ui.painter().layout_no_wrap(
        icon.to_string(),
        egui::FontId::proportional(16.0),
        icon_color,
    );
    let label_galley = ui.painter().layout_no_wrap(
        label.to_string(),
        egui::FontId::proportional(13.0),
        text_color,
    );
    let gap = 10.0;
    let start_x = rect.min.x + 16.0;
    let center_y = rect.center().y;
    let icon_pos = egui::pos2(start_x, center_y - icon_galley.size().y / 2.0);
    let label_pos = egui::pos2(
        start_x + icon_galley.size().x + gap,
        center_y - label_galley.size().y / 2.0,
    );
    ui.painter()
        .add(egui::Shape::galley(icon_pos, icon_galley, icon_color));
    ui.painter()
        .add(egui::Shape::galley(label_pos, label_galley, text_color));

    // 活动徽标：右侧小圆点
    if let Some(badge) = badge_color {
        let badge_r = 4.0;
        let badge_center = egui::pos2(
            rect.max.x - 16.0,
            rect.center().y,
        );
        ui.painter().circle_filled(badge_center, badge_r, badge);
    }

    // 快捷键提示 tooltip
    let shortcut_map = [("概览", "Ctrl+1"), ("配置", "Ctrl+2"), ("手动同步", "Ctrl+3"), ("网络传输", "Ctrl+4"), ("链接分享", "Ctrl+5"), ("空间清理", "Ctrl+6"), ("日志", "Ctrl+7")];
    for (name, key) in shortcut_map {
        if label == name {
            response = response.on_hover_text(format!("快捷键: {}", key));
            break;
        }
    }

    response.clicked()
}

/// 状态药丸：圆角胶囊形，左侧小圆点 + 文字，用于显示「监听中」「同步中」等状态。
pub fn status_pill(ui: &mut egui::Ui, text: &str, color: egui::Color32) {
    let galley = ui.painter().layout_no_wrap(
        format!("● {}", text),
        egui::FontId::proportional(12.0),
        color,
    );
    let pad_x = 10.0;
    let pad_y = 5.0;
    let size = egui::vec2(galley.size().x + pad_x * 2.0, galley.size().y + pad_y * 2.0);
    let (rect, _) = ui.allocate_exact_size(size, egui::Sense::hover());
    let rounding = egui::Rounding::same(size.y / 2.0);
    // 半透明背景 + 实色边框
    let bg = egui::Color32::from_rgba_premultiplied(
        color.r(),
        color.g(),
        color.b(),
        40,
    );
    ui.painter().rect_filled(rect, rounding, bg);
    ui.painter().rect_stroke(rect, rounding, egui::Stroke::new(1.0, color));
    let pos = egui::pos2(rect.min.x + pad_x, rect.min.y + pad_y);
    ui.painter().add(egui::Shape::galley(pos, galley, color));
}

/// 主色按钮：青蓝填充，用于主要操作（保存、开始同步等）。
pub fn primary_button(ui: &mut egui::Ui, label: &str) -> egui::Response {
    ui.add(
        egui::Button::new(
            egui::RichText::new(label)
                .color(egui::Color32::WHITE)
                .strong(),
        )
        .fill(theme::PRIMARY)
        .stroke(egui::Stroke::new(1.0, theme::PRIMARY_DIM))
        .rounding(egui::Rounding::same(6.0)),
    )
}

/// 条纹表格：统一 `Grid::new(id).striped(true).spacing(spacing)` + 表头加粗。
/// `body` 回调负责数据行（每行末尾调用 `ui.end_row()`）。
pub fn striped_grid(
    ui: &mut egui::Ui,
    id: &str,
    headers: &[&str],
    spacing: egui::Vec2,
    body: impl FnOnce(&mut egui::Ui),
) {
    egui::Grid::new(id)
        .striped(true)
        .spacing(spacing)
        .show(ui, |ui| {
            for h in headers {
                ui.label(
                    egui::RichText::new(*h)
                        .strong()
                        .size(12.0)
                        .color(theme::TEXT_SECONDARY),
                );
            }
            ui.end_row();
            body(ui);
        });
}

/// 居中模态窗：`collapsible(false).resizable(false).anchor(CENTER_CENTER)`。
/// 返回模态是否仍打开（用户点窗口关闭按钮时返回 false）。
/// `body` 回调负责模态内容；如需在 body 内关闭模态，直接把 `open` 设为 false。
pub fn centered_modal(
    ctx: &egui::Context,
    title: &str,
    open: &mut bool,
    body: impl FnOnce(&mut egui::Ui),
) {
    let frame = egui::Frame {
        inner_margin: egui::Margin::same(theme::CARD_PADDING),
        rounding: egui::Rounding::same(theme::CARD_CORNER),
        fill: theme::CARD_BG_ELEVATED,
        stroke: egui::Stroke::new(1.0, theme::BORDER_STRONG),
        shadow: theme::CARD_SHADOW,
        ..Default::default()
    };
    egui::Window::new(title)
        .collapsible(false)
        .resizable(false)
        .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
        .frame(frame)
        .open(open)
        .show(ctx, |ui| {
            body(ui);
        });
}

/// 失败列表：`ScrollArea` + 红色 `colored_label`，路径用 monospace 提升可读性。
/// `truncated > 0` 时末尾追加琥珀色「另有 N 条未显示」提示。
pub fn failure_list(
    ui: &mut egui::Ui,
    failures: &[(PathBuf, String)],
    truncated: u64,
    max_height: f32,
) {
    if failures.is_empty() && truncated == 0 {
        return;
    }
    egui::ScrollArea::vertical()
        .max_height(max_height)
        .show(ui, |ui| {
            for (path, err) in failures {
                ui.horizontal(|ui| {
                    ui.colored_label(theme::DANGER, "✗");
                    ui.label(
                        egui::RichText::new(path.display().to_string())
                            .monospace()
                            .color(theme::DANGER)
                            .size(12.0),
                    );
                    ui.label("-");
                    ui.colored_label(theme::TEXT_SECONDARY, err);
                });
            }
            if truncated > 0 {
                ui.colored_label(
                    theme::WARN,
                    format!("（另有 {} 条失败记录因数量过多未显示）", truncated),
                );
            }
        });
}

/// 空状态：icon + 文案，垂直居中，用 MUTED 色降低视觉权重。
/// 用于替代散落各页面的括号文案 `（无…）`。
pub fn empty_state(ui: &mut egui::Ui, icon: &str, msg: &str) {
    ui.vertical_centered(|ui| {
        ui.add_space(theme::SP_SM);
        ui.label(egui::RichText::new(icon).size(32.0));
        ui.add_space(theme::SP_XS);
        ui.colored_label(theme::TEXT_MUTED, msg);
        ui.add_space(theme::SP_SM);
    });
}

/// 统计行：label + value 横向对齐，value 用 monospace 便于数字对齐。
pub fn stat_row(ui: &mut egui::Ui, label: &str, value: &str) {
    ui.horizontal(|ui| {
        ui.colored_label(theme::TEXT_MUTED, label);
        ui.label(
            egui::RichText::new(value)
                .monospace()
                .strong()
                .color(theme::TEXT_PRIMARY),
        );
    });
}

/// 危险按钮：红色填充，返回 `Response`。用于删除/停止等破坏性操作。
pub fn danger_button(ui: &mut egui::Ui, label: &str) -> egui::Response {
    ui.add(
        egui::Button::new(
            egui::RichText::new(label)
                .color(egui::Color32::WHITE)
                .strong(),
        )
        .fill(theme::DANGER)
        .stroke(egui::Stroke::new(1.0, egui::Color32::from_rgb(185, 28, 28)))
        .rounding(egui::Rounding::same(6.0)),
    )
}