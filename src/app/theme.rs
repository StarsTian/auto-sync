// 主题：设计令牌（颜色 / 间距 / 阴影）+ 全局视觉应用
//
// 设计方向：Refined Industrial Dashboard
// - 深石板色背景（非纯黑/纯灰）+ 青蓝主色
// - 玻璃质感卡片：微阴影 + 圆角 + 细边框
// - 强字号层级与统一间距
// - 自定义控件样式：按钮/勾选/进度条

use eframe::egui;

// === 语义色板（保留旧令牌，新增更丰富层次） ===
pub const DANGER: egui::Color32 = egui::Color32::from_rgb(239, 68, 68);
pub const SUCCESS: egui::Color32 = egui::Color32::from_rgb(34, 197, 94);
pub const WARN: egui::Color32 = egui::Color32::from_rgb(245, 158, 11);
pub const MUTED: egui::Color32 = egui::Color32::from_rgb(148, 163, 184);

// === 主色 / 强调色 ===
pub const PRIMARY: egui::Color32 = egui::Color32::from_rgb(56, 132, 246); // 青蓝
pub const PRIMARY_DIM: egui::Color32 = egui::Color32::from_rgb(37, 99, 235);
pub const ACCENT: egui::Color32 = egui::Color32::from_rgb(14, 165, 233); // 青色高亮

// === 表面层次（从深到浅） ===
pub const SURFACE_BASE: egui::Color32 = egui::Color32::from_rgb(15, 17, 23); // 主背景
pub const SURFACE_SIDEBAR: egui::Color32 = egui::Color32::from_rgb(21, 24, 32); // 侧栏
pub const SURFACE_PANEL: egui::Color32 = egui::Color32::from_rgb(24, 27, 36); // 面板
pub const CARD_BG: egui::Color32 = egui::Color32::from_rgb(30, 34, 44); // 卡片背景
pub const CARD_BG_HOVER: egui::Color32 = egui::Color32::from_rgb(38, 43, 55);
pub const CARD_BG_ELEVATED: egui::Color32 = egui::Color32::from_rgb(44, 50, 64);

// === 边框 ===
pub const BORDER_SUBTLE: egui::Color32 = egui::Color32::from_rgb(45, 51, 64);
pub const BORDER_STRONG: egui::Color32 = egui::Color32::from_rgb(60, 68, 86);
pub const CARD_BORDER: egui::Color32 = BORDER_SUBTLE;

// === 文字层次 ===
pub const TEXT_PRIMARY: egui::Color32 = egui::Color32::from_rgb(241, 245, 249);
pub const TEXT_SECONDARY: egui::Color32 = egui::Color32::from_rgb(203, 213, 225);
pub const TEXT_MUTED: egui::Color32 = MUTED;

// === 间距档位 ===
pub const SP_XS: f32 = 4.0;
pub const SP_SM: f32 = 8.0;
pub const SP_MD: f32 = 16.0;
pub const SP_LG: f32 = 24.0;

// === 统一 Grid 间距 ===
pub const GRID_SPACING: egui::Vec2 = egui::vec2(16.0, 8.0);

// === 卡片视觉 ===
pub const CARD_CORNER: f32 = 10.0;
pub const CARD_PADDING: f32 = 16.0;
pub const CARD_PADDING_SM: f32 = 12.0;

// === 阴影（用于卡片深度感） ===
// egui 0.27: Shadow 在 epaint 中，offset 为 Vec2
pub const CARD_SHADOW: egui::epaint::Shadow = egui::epaint::Shadow {
    offset: egui::vec2(0.0, 2.0),
    blur: 8.0,
    spread: 0.0,
    color: egui::Color32::from_black_alpha(80),
};

/// 应用统一深色 Visuals + Style。在 `AutosyncApp::new` 中 `setup_cjk_fonts` 之后调用。
///
/// - 显式锁定 dark visuals，并自定义各级背景色（panel/window）
/// - 调整 spacing、按钮圆角、勾选框样式、滚动条样式
/// - 不重新加载字体（由 `setup_cjk_fonts` 负责）
pub fn apply(ctx: &egui::Context) {
    let mut visuals = egui::Visuals::dark();

    // 各级背景：从最深到稍浅，建立空间层次
    visuals.panel_fill = SURFACE_PANEL;
    visuals.window_fill = SURFACE_BASE;
    visuals.extreme_bg_color = egui::Color32::from_rgb(10, 11, 15); // 输入框等更深的背景
    visuals.faint_bg_color = egui::Color32::from_rgb(28, 32, 41);
    visuals.code_bg_color = egui::Color32::from_rgb(18, 20, 27);

    // 控件背景：从非交互到 hover/active 逐步提亮
    visuals.widgets.noninteractive.bg_fill = SURFACE_PANEL;
    visuals.widgets.noninteractive.bg_stroke = egui::Stroke::new(1.0, BORDER_SUBTLE);
    visuals.widgets.noninteractive.fg_stroke = egui::Stroke::new(1.0, TEXT_SECONDARY);
    visuals.widgets.noninteractive.rounding = egui::Rounding::same(6.0);

    visuals.widgets.inactive.bg_fill = egui::Color32::from_rgb(38, 43, 55);
    visuals.widgets.inactive.bg_stroke = egui::Stroke::new(1.0, BORDER_SUBTLE);
    visuals.widgets.inactive.fg_stroke = egui::Stroke::new(1.0, TEXT_PRIMARY);
    visuals.widgets.inactive.rounding = egui::Rounding::same(6.0);

    visuals.widgets.hovered.bg_fill = egui::Color32::from_rgb(50, 57, 73);
    visuals.widgets.hovered.bg_stroke = egui::Stroke::new(1.0, PRIMARY);
    visuals.widgets.hovered.fg_stroke = egui::Stroke::new(1.0, TEXT_PRIMARY);
    visuals.widgets.hovered.rounding = egui::Rounding::same(6.0);

    visuals.widgets.active.bg_fill = PRIMARY_DIM;
    visuals.widgets.active.bg_stroke = egui::Stroke::new(1.0, PRIMARY);
    visuals.widgets.active.fg_stroke = egui::Stroke::new(1.0, egui::Color32::WHITE);
    visuals.widgets.active.rounding = egui::Rounding::same(6.0);

    visuals.widgets.open.bg_fill = egui::Color32::from_rgb(50, 57, 73);
    visuals.widgets.open.bg_stroke = egui::Stroke::new(1.0, PRIMARY);
    visuals.widgets.open.rounding = egui::Rounding::same(6.0);

    // 选中态：用主色半透明
    visuals.selection.bg_fill = egui::Color32::from_rgba_premultiplied(56, 132, 246, 80);
    visuals.selection.stroke = egui::Stroke::new(1.0, PRIMARY);

    // 圆角统一：窗口/菜单使用一致曲率
    visuals.window_rounding = egui::Rounding::same(10.0);
    visuals.menu_rounding = egui::Rounding::same(8.0);

    // 警告/错误文字色
    visuals.warn_fg_color = WARN;
    visuals.error_fg_color = DANGER;

    // 超链接色用主色
    visuals.hyperlink_color = PRIMARY;

    ctx.set_visuals(visuals);

    // 全局 Style：间距、按钮内边距、滚动条
    let mut style = (*ctx.style()).clone();
    style.spacing.item_spacing = egui::vec2(10.0, 8.0);
    style.spacing.window_margin = egui::Margin::symmetric(14.0, 10.0);
    style.spacing.button_padding = egui::vec2(12.0, 6.0);
    style.spacing.combo_width = 180.0;
    style.spacing.text_edit_width = 220.0;
    style.spacing.scroll = egui::style::ScrollStyle::solid();
    style.spacing.scroll.bar_width = 10.0;
    style.spacing.scroll.bar_inner_margin = 2.0;
    // 拖动滑块、勾选框尺寸略放大，提升点击命中率
    style.spacing.slider_width = 140.0;
    style.spacing.icon_width = 16.0;
    style.spacing.icon_spacing = 6.0;
    ctx.set_style(style);
}
