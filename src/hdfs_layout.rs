//! Shared local-calendar naming/rotation policy for native and WebHDFS stores.
use crate::legacy_file::{period_seconds, LegacyFileConfig};
use chrono::{Datelike, Local, Timelike};
pub struct RemoteFile {
    pub name: String,
    pub size: u64,
    pub events: u64,
    pub opened: chrono::DateTime<Local>,
}
pub fn due(file: &RemoteFile, cfg: &LegacyFileConfig) -> bool {
    let now = Local::now();
    if cfg.max_size > 0 && file.size > cfg.max_size {
        return true;
    }
    match cfg.rotate_period.as_str() {
        "never" => false,
        "hourly" => {
            (now.date_naive(), now.hour()) != (file.opened.date_naive(), file.opened.hour())
                && now.minute() >= cfg.rotate_minute
        }
        "daily" => {
            now.date_naive() != file.opened.date_naive()
                && now.hour() >= cfg.rotate_hour
                && now.minute() >= cfg.rotate_minute // Both separately, as in the original.
        }
        _ => {
            now.timestamp() - file.opened.timestamp()
                >= period_seconds(&cfg.rotate_period)
                    .ok()
                    .flatten()
                    .unwrap_or(i64::MAX)
        }
    }
}
pub fn select(cfg: &LegacyFileConfig, files: &[(String, u64)], rotate: bool) -> RemoteFile {
    let now = Local::now();
    let base = if cfg.rotate_period == "never" {
        cfg.base_filename.clone()
    } else {
        format!(
            "{}-{:04}-{:02}-{:02}",
            cfg.base_filename,
            now.year(),
            now.month(),
            now.day()
        )
    };
    let prefix = format!("{base}_");
    let newest = files
        .iter()
        .filter_map(|(name, size)| {
            name.strip_prefix(&prefix)
                .and_then(|s| s.parse::<u64>().ok())
                .map(|n| (n, *size))
        })
        .max_by_key(|(n, _)| *n);
    let (n, size) = match newest {
        Some((n, _)) if rotate || cfg.rotate_on_reopen => (n + 1, 0),
        Some(existing) => existing,
        None => (
            if cfg.rotate_period == "hourly" {
                now.hour() as u64
            } else {
                0
            },
            0,
        ),
    };
    RemoteFile {
        name: format!("{base}_{n:05}"),
        size,
        events: 0,
        opened: now,
    }
}
pub fn owned(cfg: &LegacyFileConfig, name: &str) -> bool {
    let Some((base, suffix)) = name.rsplit_once('_') else {
        return false;
    };
    if suffix.len() < 5 || !suffix.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    base == cfg.base_filename
        || base
            .strip_prefix(&format!("{}-", cfg.base_filename))
            .is_some_and(|date| chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok())
}

pub fn meta(path: &str, next: &RemoteFile, newlines: bool) -> Vec<u8> {
    format!(
        "scribe_meta<new_logfile>: {}/{}{}",
        path.trim_end_matches('/'),
        next.name,
        if newlines { "\n" } else { "" }
    )
    .into_bytes()
}
pub fn stats(path: &str, old: &RemoteFile) -> Vec<u8> {
    format!(
        "{} wrote <{}> bytes in <{}> events to file <{}/{}>\n",
        Local::now().format("%Y-%m-%d-%H:%M"),
        old.size,
        old.events,
        path.trim_end_matches('/'),
        old.name
    )
    .into_bytes()
}
