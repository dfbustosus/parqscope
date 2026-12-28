//! Terminal palette constants for the `parqscope` Ratatui TUI.

use ratatui::style::Color;

/// Background accent for active headers/tabs.
pub const ACCENT: Color = Color::Cyan;
/// Success / optimal pruning color.
pub const GOOD: Color = Color::Green;
/// Warning / moderate overlap color.
pub const WARN: Color = Color::Yellow;
/// Critical / heavy overlap / full-scan color.
pub const BAD: Color = Color::Red;
/// Muted secondary text.
pub const MUTED: Color = Color::DarkGray;
/// Primary text color.
pub const TEXT: Color = Color::White;

/// Maps a `0..=100` coverage percentage to a heatmap foreground color.
pub fn coverage_color(pct: u8) -> Color {
    match pct {
        0 => Color::DarkGray,
        1..=25 => Color::Blue,
        26..=60 => Color::Cyan,
        61..=90 => Color::LightCyan,
        _ => Color::LightGreen,
    }
}
