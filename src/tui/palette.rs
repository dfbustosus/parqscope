//! Catppuccin Mocha truecolor palette constants for the `parqscope` Ratatui TUI.

use ratatui::style::Color;

/// Catppuccin Mocha base background (`#1e1e2e`).
pub const BG: Color = Color::Rgb(0x1e, 0x1e, 0x2e);
/// Catppuccin Mocha surface0 panel/highlight fill (`#313244`).
pub const SURFACE: Color = Color::Rgb(0x31, 0x32, 0x44);
/// Catppuccin Mocha surface1 subtle border (`#45475a`).
pub const BORDER: Color = Color::Rgb(0x45, 0x47, 0x5a);
/// Catppuccin Mocha sapphire/blue primary accent (`#89b4fa`).
pub const ACCENT: Color = Color::Rgb(0x89, 0xb4, 0xfa);
/// Catppuccin Mocha green for optimal pruning and savings (`#a6e3a1`).
pub const GREEN: Color = Color::Rgb(0xa6, 0xe3, 0xa1);
/// Catppuccin Mocha yellow for warnings and latency projections (`#f9e2af`).
pub const YELLOW: Color = Color::Rgb(0xf9, 0xe2, 0xaf);
/// Catppuccin Mocha red for regressions, errors, and heavy overlap (`#f38ba8`).
pub const RED: Color = Color::Rgb(0xf3, 0x8b, 0xa8);
/// Catppuccin Mocha mauve for lakehouse metadata and badges (`#cba6f7`).
pub const MAUVE: Color = Color::Rgb(0xcb, 0xa6, 0xf7);
/// Catppuccin Mocha teal for secondary highlights and indexes (`#94e2d5`).
pub const TEAL: Color = Color::Rgb(0x94, 0xe2, 0xd5);
/// Catppuccin Mocha primary text (`#cdd6f4`).
pub const TEXT: Color = Color::Rgb(0xcd, 0xd6, 0xf4);
/// Catppuccin Mocha overlay1 muted secondary text (`#7f849c`).
pub const MUTED: Color = Color::Rgb(0x7f, 0x84, 0x9c);

/// Semantic alias for [`GREEN`] (optimal pruning / healthy state).
pub const GOOD: Color = GREEN;
/// Semantic alias for [`YELLOW`] (moderate overlap / warning state).
pub const WARN: Color = YELLOW;
/// Semantic alias for [`RED`] (critical pathology / full scan).
pub const BAD: Color = RED;

/// Maps a `0..=100` coverage percentage to a Catppuccin Mocha heatmap color.
pub const fn coverage_color(pct: u8) -> Color {
    match pct {
        0 => BORDER,
        1..=25 => Color::Rgb(0x58, 0x7b, 0xb8),
        26..=60 => ACCENT,
        61..=90 => TEAL,
        _ => GREEN,
    }
}
