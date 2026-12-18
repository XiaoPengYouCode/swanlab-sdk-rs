//! Credential and environment configuration discovery for SwanLab.
//!
//! Resolution order for API keys:
//! 1. Explicit key provided via [`crate::InitBuilder::api_key`]
//! 2. `SWANLAB_API_KEY` environment variable
//! 3. `~/.swanlab/.netrc` matching `api_host` (or default entry)
//! 4. `~/.netrc` matching `api_host`

use crate::error::{Error, Result};
use crate::types::{ApiKey, DEFAULT_API_HOST, DEFAULT_WEB_HOST, HostUrl, RunMode};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

/// Resolves the API host from explicit input, `SWANLAB_API_HOST`, or default cloud host.
pub fn resolve_api_host(explicit: Option<&str>) -> Result<HostUrl> {
    if let Some(raw) = explicit {
        return HostUrl::parse(raw);
    }
    if let Ok(env_val) = env::var("SWANLAB_API_HOST")
        && !env_val.trim().is_empty()
    {
        return HostUrl::parse(&env_val);
    }
    HostUrl::parse(DEFAULT_API_HOST)
}

/// Resolves the web dashboard host from explicit input, `SWANLAB_WEB_HOST`, or default cloud host.
pub fn resolve_web_host(explicit: Option<&str>) -> Result<HostUrl> {
    if let Some(raw) = explicit {
        return HostUrl::parse(raw);
    }
    if let Ok(env_val) = env::var("SWANLAB_WEB_HOST")
        && !env_val.trim().is_empty()
    {
        return HostUrl::parse(&env_val);
    }
    HostUrl::parse(DEFAULT_WEB_HOST)
}

/// Resolves the run mode from explicit input, `SWANLAB_MODE`, or default `RunMode::Cloud`.
pub fn resolve_mode(explicit: Option<RunMode>) -> Result<RunMode> {
    if let Some(mode) = explicit {
        return Ok(mode);
    }
    if let Ok(env_val) = env::var("SWANLAB_MODE")
        && !env_val.trim().is_empty()
    {
        return env_val.parse();
    }
    Ok(RunMode::Cloud)
}

/// Resolves the API key from explicit value, `SWANLAB_API_KEY`, `~/.swanlab/.netrc`, or `~/.netrc`.
pub fn resolve_api_key(explicit: Option<ApiKey>, api_host: &HostUrl) -> Result<ApiKey> {
    if let Some(key) = explicit {
        return Ok(key);
    }
    if let Ok(env_key) = env::var("SWANLAB_API_KEY")
        && !env_key.trim().is_empty()
    {
        return ApiKey::new(env_key);
    }
    for path in netrc_candidates() {
        if let Some(key) = lookup_netrc(&path, api_host)? {
            return Ok(key);
        }
    }
    Err(Error::MissingApiKey)
}

fn home_dir() -> Option<PathBuf> {
    env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}

fn netrc_candidates() -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(custom) = env::var("SWANLAB_SAVE_DIR")
        && !custom.trim().is_empty()
    {
        out.push(PathBuf::from(custom).join(".netrc"));
    }
    if let Some(home) = home_dir() {
        out.push(home.join(".swanlab").join(".netrc"));
        out.push(home.join(".netrc"));
    }
    out
}

fn lookup_netrc(path: &Path, api_host: &HostUrl) -> Result<Option<ApiKey>> {
    if !path.is_file() {
        return Ok(None);
    }
    let text = fs::read_to_string(path).map_err(|source| Error::Io {
        path: path.to_owned(),
        source,
    })?;
    Ok(parse_netrc_for_host(&text, api_host))
}

/// Parses `.netrc` content and extracts the `password` for the matching host.
///
/// SwanLab writes `machine https://api.swanlab.cn` (or `machine api.swanlab.cn`) followed by
/// `login <web_host>` and `password <api_key>`.
pub(crate) fn parse_netrc_for_host(text: &str, api_host: &HostUrl) -> Option<ApiKey> {
    let target_full = api_host.as_str();
    let target_host = api_host.host_only();

    let mut tokens = Vec::new();
    for line in text.lines() {
        let stripped = line.trim();
        if stripped.is_empty() || stripped.starts_with('#') {
            continue;
        }
        tokens.extend(stripped.split_whitespace());
    }

    let mut i = 0;
    let mut in_matching_entry = false;
    let mut fallback_password: Option<String> = None;

    while i < tokens.len() {
        match tokens[i] {
            "machine" => {
                if let Some(&machine) = tokens.get(i + 1) {
                    let normalized = HostUrl::parse(machine).ok();
                    let matches = machine == target_full
                        || machine == target_host
                        || normalized
                            .as_ref()
                            .is_some_and(|u| u.as_str() == target_full || u.host_only() == target_host);
                    in_matching_entry = matches;
                    i += 2;
                } else {
                    break;
                }
            }
            "default" => {
                in_matching_entry = false;
                i += 1;
            }
            "password" => {
                if let Some(&pw) = tokens.get(i + 1) {
                    if in_matching_entry {
                        return ApiKey::new(pw).ok();
                    }
                    if fallback_password.is_none() {
                        fallback_password = Some(pw.to_owned());
                    }
                    i += 2;
                } else {
                    break;
                }
            }
            "login" | "account" => {
                i += 2;
            }
            _ => {
                i += 1;
            }
        }
    }

    // If this is a SwanLab-specific netrc with only a single default host entry, allow fallback
    // only when matching the default SwanLab Cloud host.
    if target_host == "api.swanlab.cn" {
        fallback_password.and_then(|pw| ApiKey::new(pw).ok())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_swanlab_netrc_with_scheme_or_hostname() {
        let content = r#"
# SwanLab credentials
machine https://api.swanlab.cn
  login https://swanlab.cn
  password test_key_cloud_123456

machine https://selfhosted.example.com:8000
  login https://selfhosted.example.com
  password test_key_self_999999
"#;
        let cloud = HostUrl::parse("https://api.swanlab.cn").unwrap();
        assert_eq!(
            parse_netrc_for_host(content, &cloud).unwrap().as_str(),
            "test_key_cloud_123456"
        );

        let self_hosted = HostUrl::parse("https://selfhosted.example.com:8000").unwrap();
        assert_eq!(
            parse_netrc_for_host(content, &self_hosted).unwrap().as_str(),
            "test_key_self_999999"
        );
    }
}
