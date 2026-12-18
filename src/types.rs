//! Core domain types, validated newtypes, and naming helpers for SwanLab.

use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use url::Url;

/// Default SwanLab Cloud REST API host.
pub const DEFAULT_API_HOST: &str = "https://api.swanlab.cn";
/// Default SwanLab Cloud web dashboard host.
pub const DEFAULT_WEB_HOST: &str = "https://swanlab.cn";

/// Redacted API key newtype (never prints the raw secret in `Debug` or `Display`).
#[derive(Clone, PartialEq, Eq)]
pub struct ApiKey(String);

impl ApiKey {
    /// Validates and constructs an [`ApiKey`] from a raw string.
    pub fn new(raw: impl Into<String>) -> Result<Self> {
        let trimmed = raw.into().trim().to_owned();
        if trimmed.is_empty() {
            return Err(Error::MissingApiKey);
        }
        Ok(Self(trimmed))
    }

    /// Returns the raw API key string for HTTP header injection.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = self.0.as_str();
        if s.len() <= 8 {
            write!(f, "ApiKey(****)")
        } else {
            write!(f, "ApiKey({}...{})", &s[..4], &s[s.len() - 4..])
        }
    }
}

/// Validated and normalized HTTP(S) host (`scheme://host[:port]`, no trailing slash or path).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct HostUrl(String);

impl HostUrl {
    /// Parses and normalizes a raw host URL, prepending `https://` when scheme is omitted.
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(Error::InvalidConfig {
                field: "host",
                reason: "host URL must not be empty".into(),
            });
        }
        let candidate = if trimmed.contains("://") {
            trimmed.to_owned()
        } else {
            format!("https://{trimmed}")
        };
        let parsed = Url::parse(&candidate).map_err(|e| Error::InvalidConfig {
            field: "host",
            reason: format!("invalid URL `{raw}`: {e}"),
        })?;
        let scheme = parsed.scheme();
        if scheme != "http" && scheme != "https" {
            return Err(Error::InvalidConfig {
                field: "host",
                reason: format!("unsupported scheme `{scheme}` (expected http or https)"),
            });
        }
        let host = parsed.host_str().ok_or_else(|| Error::InvalidConfig {
            field: "host",
            reason: format!("URL `{raw}` is missing a host"),
        })?;
        let normalized = match parsed.port() {
            Some(port) => format!("{scheme}://{host}:{port}"),
            None => format!("{scheme}://{host}"),
        };
        Ok(Self(normalized))
    }

    /// Returns the normalized host without trailing slash.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the hostname component (used for `.netrc` matching).
    #[must_use]
    pub fn host_only(&self) -> &str {
        self.0
            .split_once("://")
            .map_or(self.0.as_str(), |(_, rest)| rest)
            .split(':')
            .next()
            .unwrap_or(self.0.as_str())
    }
}

impl fmt::Display for HostUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Operating mode for a SwanLab run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum RunMode {
    /// Upload metrics, config, and heartbeats to SwanLab Cloud or a self-hosted server.
    #[default]
    Cloud,
    /// Write metrics and metadata to local JSONL files under `log_dir` without network I/O.
    Offline,
    /// No-op mode: no network calls and no disk writes.
    Disabled,
}

impl FromStr for RunMode {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "cloud" | "online" => Ok(Self::Cloud),
            "offline" | "local" => Ok(Self::Offline),
            "disabled" | "off" | "none" => Ok(Self::Disabled),
            other => Err(Error::InvalidConfig {
                field: "mode",
                reason: format!(
                    "unsupported mode `{other}` (expected cloud, offline, local, or disabled)"
                ),
            }),
        }
    }
}

/// Experiment resume policy when `run_id` is provided.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum ResumeMode {
    /// Always create a new experiment.
    #[default]
    Never,
    /// Reuse existing experiment if found, otherwise create a new one.
    Allow,
    /// Require the experiment to already exist on the server.
    Must,
}

impl ResumeMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Never => "never",
            Self::Allow => "allow",
            Self::Must => "must",
        }
    }
}

/// Terminal state reported when an experiment ends.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
#[non_exhaustive]
pub enum RunState {
    #[default]
    Finished,
    Crashed,
    Aborted,
}

impl RunState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Finished => "FINISHED",
            Self::Crashed => "CRASHED",
            Self::Aborted => "ABORTED",
        }
    }
}

/// Console log severity uploaded to SwanLab.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
#[non_exhaustive]
pub enum LogLevel {
    Info,
    Error,
}

impl LogLevel {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Info => "INFO",
            Self::Error => "ERROR",
        }
    }
}

/// Metric column type registered via `/api/projects/{owner}/{project}/series`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
#[non_exhaustive]
pub enum ColumnType {
    Float,
    System,
    Image,
    Audio,
    Video,
    Text,
    Histogram,
}

impl ColumnType {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Float => "FLOAT",
            Self::System => "SYSTEM",
            Self::Image => "IMAGE",
            Self::Audio => "AUDIO",
            Self::Video => "VIDEO",
            Self::Text => "TEXT",
            Self::Histogram => "HISTOGRAM",
        }
    }
}

/// Metadata identifying an initialized SwanLab run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunInfo {
    /// Operating mode of this run.
    pub mode: RunMode,
    /// Workspace / username owning the project.
    pub username: String,
    /// Project name.
    pub project: String,
    /// Server-assigned project CUID (empty in offline/disabled modes).
    pub project_id: String,
    /// Server-assigned or locally generated experiment CUID.
    pub experiment_id: String,
    /// Experiment display name.
    pub experiment_name: String,
    /// Experiment URL slug (may equal `experiment_id`).
    pub slug: String,
    /// ISO-8601 UTC creation timestamp.
    pub created_at: String,
    /// Direct web dashboard URL when running in `Cloud` mode.
    pub web_url: Option<String>,
}

/// Official SwanLab 16-color experiment palette (aligned with `builder/naming.go`).
const PRESET_COLORS: [&str; 16] = [
    "#528d59", "#587ad2", "#c24d46", "#9cbe5d", "#6ebad3", "#dfb142", "#6d4ba4", "#8cc5b7",
    "#892d58", "#40877c", "#d0703c", "#d47694", "#e3b292", "#b15fbb", "#905f4a", "#989fa3",
];

/// Official SwanLab 20-animal naming table (aligned with `builder/naming.go`).
const PRESET_ANIMALS: [&str; 20] = [
    "swan", "rat", "ox", "tiger", "rabbit", "dragon", "snake", "horse", "goat", "monkey",
    "rooster", "dog", "pig", "cat", "elephant", "penguin", "kangaroo", "panda", "lion", "zebra",
];

/// Official SwanLab 20-adjective naming table (aligned with `builder/naming.go`).
const PRESET_ADJECTIVES: [&str; 20] = [
    "quick", "slow", "small", "large", "young", "old", "quiet", "loud", "happy", "calm", "busy",
    "lazy", "clever", "simple", "steady", "brave", "shy", "warm", "cool", "fresh",
];

/// Returns the default SwanLab hex color for an experiment index.
#[must_use]
pub fn default_color(experiment_count: usize) -> &'static str {
    PRESET_COLORS[experiment_count % PRESET_COLORS.len()]
}

/// Returns the default SwanLab experiment name for an experiment index (e.g. `old-dragon-5`).
#[must_use]
pub fn default_experiment_name(experiment_count: usize) -> String {
    let idx = experiment_count % PRESET_ANIMALS.len();
    format!(
        "{}-{}-{experiment_count}",
        PRESET_ADJECTIVES[idx], PRESET_ANIMALS[idx]
    )
}

/// Derives the SwanLab chart section name from a `/` delimited metric key.
///
/// Mirrors `BuildAutoColumn` (`section_rule = 0`): `"reward/foot_pos"` -> `Some("reward")`,
/// `"loss"` -> `None`.
#[must_use]
pub fn auto_section_name(key: &str) -> Option<String> {
    let (prefix, _rest) = key.split_once('/')?;
    if prefix.is_empty() {
        None
    } else {
        Some(prefix.to_owned())
    }
}

/// Formats a UTC timestamp matching SwanLab's wire protocol (`YYYY-MM-DDTHH:MM:SS[.ffffff]Z`).
#[must_use]
pub fn format_utc_timestamp(now: chrono::DateTime<chrono::Utc>) -> String {
    let micros = now.timestamp_subsec_micros();
    if micros == 0 {
        now.format("%Y-%m-%dT%H:%M:%SZ").to_string()
    } else {
        format!("{}.{micros:06}Z", now.format("%Y-%m-%dT%H:%M:%S"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_url_normalizes_scheme_and_strips_path() {
        assert_eq!(
            HostUrl::parse("api.swanlab.cn/api/v1").unwrap().as_str(),
            "https://api.swanlab.cn"
        );
        assert_eq!(
            HostUrl::parse("http://127.0.0.1:8080/foo").unwrap().as_str(),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            HostUrl::parse("https://api.swanlab.cn/").unwrap().host_only(),
            "api.swanlab.cn"
        );
    }

    #[test]
    fn api_key_debug_is_redacted() {
        let key = ApiKey::new("abcd12345678wxyz").unwrap();
        let dbg = format!("{key:?}");
        assert!(dbg.contains("abcd...wxyz"));
        assert!(!dbg.contains("12345678"));
    }

    #[test]
    fn default_naming_matches_upstream() {
        assert_eq!(default_experiment_name(5), "old-dragon-5");
        assert_eq!(default_experiment_name(128), "happy-goat-128");
        assert_eq!(default_color(0), "#528d59");
    }

    #[test]
    fn auto_section_splits_first_segment() {
        assert_eq!(auto_section_name("reward/foot_pos").as_deref(), Some("reward"));
        assert_eq!(auto_section_name("train/loss/actor").as_deref(), Some("train"));
        assert_eq!(auto_section_name("loss"), None);
    }
}
