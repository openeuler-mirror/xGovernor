//! Layout shared by terminal clients and tool progress views.
use std::collections::VecDeque;
use unicode_width::UnicodeWidthChar;

pub const REFRESH: std::time::Duration = std::time::Duration::from_secs(2);

pub struct Settings {
    pub height: usize,
    pub width: usize,
}

fn positive(name: &str, default: usize) -> Result<usize, String> {
    match std::env::var(name) {
        Ok(s) => s
            .parse::<usize>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| format!("{name} must be a positive integer")),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(e) => Err(format!("{name}: {e}")),
    }
}

impl Settings {
    pub fn from_env() -> Result<Self, String> {
        Ok(Self {
            height: positive("XG_FOLLOW_HEIGHT", 8)?,
            width: positive("XG_FOLLOW_WIDTH", 100)?,
        })
    }

    pub fn rows(&self, text: &str) -> Vec<String> {
        let mut rows = Vec::new();
        for line in text.split('\n') {
            let mut row = String::new();
            let mut columns = 0;
            for ch in line.chars().filter(|c| !c.is_control()) {
                let width = ch.width().unwrap_or(0);
                if columns > 0 && columns + width > self.width {
                    rows.push(std::mem::take(&mut row));
                    columns = 0;
                }
                row.push(ch);
                columns += width;
            }
            rows.push(row);
        }
        rows
    }

    pub fn frame(&self, state: &str, tail: &VecDeque<String>) -> String {
        let end = tail.len();
        let mut rows = vec![state.to_owned()];
        rows.extend(tail.range(end.saturating_sub(self.height)..end).cloned());
        rows.resize(self.height.saturating_add(1), String::new());
        rows.join("\n")
    }
}
