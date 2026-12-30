//! Local User-Agent. The regional worker does not read this module.
//!
//! Personal and LAN fetches do not sign requests, apply a per-host rate, or
//! fetch robots.txt. Keys for those settings in `local.toml` are ignored.
//! A browser identity is sent only when this process is asked for it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

const DEFAULT_UA: &str = "oxcrawl_local";

const CHROME_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

const FIREFOX_UA: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:133.0) Gecko/20100101 Firefox/133.0";

/// Resolved local policy for one local process or one call.
#[derive(Debug, Clone, PartialEq)]
pub struct LocalPolicy {
    pub user_agent: String,
    pub user_agent_explicit: bool,
    pub allow_private_ips: bool,
}

/// Per-call or CLI overrides. Absent keeps the file and environment value.
#[derive(Debug, Clone, Default)]
pub struct Overrides {
    pub user_agent: Option<String>,
    pub allow_private_ips: Option<bool>,
}

#[derive(Debug, Default)]
struct PartialPolicy {
    user_agent: Option<String>,
    allow_private_ips: Option<bool>,
}

impl LocalPolicy {
    pub fn defaults() -> Self {
        Self {
            user_agent: DEFAULT_UA.to_owned(),
            user_agent_explicit: false,
            allow_private_ips: false,
        }
    }

    pub fn with_call(&self, user_agent: Option<String>) -> Result<Self, String> {
        let mut policy = self.clone();
        apply(
            &mut policy,
            PartialPolicy {
                user_agent,
                allow_private_ips: None,
            },
        )?;
        Ok(policy)
    }

    /// File, then environment, then `overrides`. Worker signing and `OXCRAWL_RPS` are ignored.
    pub async fn load(overrides: Overrides) -> Result<Self, String> {
        let text = match config_path() {
            Some(path) if path.is_file() => {
                let bytes = compio::fs::read(&path)
                    .await
                    .map_err(|error| format!("reading {}: {error}", path.display()))?;
                String::from_utf8(bytes)
                    .map_err(|error| format!("reading {}: {error}", path.display()))?
            }
            _ => String::new(),
        };
        let mut env = HashMap::new();
        for key in [
            "OXCRAWL_LOCAL_USER_AGENT",
            "OXCRAWL_LOCAL_ALLOW_PRIVATE_IPS",
        ] {
            if let Ok(value) = std::env::var(key) {
                env.insert(key.to_owned(), value);
            }
        }
        resolve(&text, &env, overrides)
    }
}

pub fn config_path() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        let root = std::env::var_os("APPDATA")?;
        Some(PathBuf::from(root).join("oxcrawl").join("local.toml"))
    }
    #[cfg(not(windows))]
    {
        let home = std::env::var_os("HOME")?;
        let base = std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .unwrap_or_else(|| Path::new(&home).join(".config"));
        Some(base.join("oxcrawl").join("local.toml"))
    }
}

fn resolve(
    file: &str,
    env: &HashMap<String, String>,
    overrides: Overrides,
) -> Result<LocalPolicy, String> {
    let mut policy = LocalPolicy::defaults();
    apply(&mut policy, parse_file(file)?)?;
    apply(&mut policy, parse_env(env)?)?;
    apply(
        &mut policy,
        PartialPolicy {
            user_agent: overrides.user_agent,
            allow_private_ips: overrides.allow_private_ips,
        },
    )?;
    Ok(policy)
}

fn apply(policy: &mut LocalPolicy, partial: PartialPolicy) -> Result<(), String> {
    if let Some(value) = partial.user_agent {
        let explicit = !value.trim().is_empty();
        policy.user_agent = resolve_user_agent(&value)?;
        policy.user_agent_explicit = explicit;
    }
    if let Some(allow_private_ips) = partial.allow_private_ips {
        policy.allow_private_ips = allow_private_ips;
    }
    Ok(())
}

pub fn resolve_user_agent(value: &str) -> Result<String, String> {
    let trimmed = value.trim();
    match trimmed.to_ascii_lowercase().as_str() {
        "" | "oxcrawl_local" => Ok(DEFAULT_UA.to_owned()),
        "chrome" => Ok(CHROME_UA.to_owned()),
        "firefox" => Ok(FIREFOX_UA.to_owned()),
        _ if header_value(trimmed) => Ok(trimmed.to_owned()),
        _ => Err(
            "user agent must be oxcrawl_local, chrome, firefox, or a printable ASCII string".into(),
        ),
    }
}

fn header_value(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii() && byte >= 0x20 && byte != 0x7f)
}

fn parse_file(text: &str) -> Result<PartialPolicy, String> {
    let mut partial = PartialPolicy::default();
    for (index, line) in text.lines().enumerate() {
        let line = strip_comment(line).trim();
        if line.is_empty() {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            return Err(format!("local.toml line {} is not key = value", index + 1));
        };
        let key = key.trim();
        let value = unquote(value.trim());
        if key == "user_agent" {
            partial.user_agent = Some(value);
        } else if key == "allow_private_ips" {
            partial.allow_private_ips = Some(parse_bool(&value).ok_or_else(|| {
                format!(
                    "local.toml line {}: allow_private_ips must be true or false",
                    index + 1
                )
            })?);
        }
    }
    Ok(partial)
}

fn parse_env(env: &HashMap<String, String>) -> Result<PartialPolicy, String> {
    let mut partial = PartialPolicy::default();
    if let Some(value) = env.get("OXCRAWL_LOCAL_USER_AGENT") {
        partial.user_agent = Some(value.clone());
    }
    if let Some(value) = env.get("OXCRAWL_LOCAL_ALLOW_PRIVATE_IPS") {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            partial.allow_private_ips = Some(parse_bool(trimmed).ok_or_else(|| {
                "OXCRAWL_LOCAL_ALLOW_PRIVATE_IPS must be true/false or 1/0".to_owned()
            })?);
        }
    }
    Ok(partial)
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Some(true),
        "0" | "false" | "no" => Some(false),
        _ => None,
    }
}

fn strip_comment(line: &str) -> &str {
    let mut quote = false;
    for (index, byte) in line.bytes().enumerate() {
        match byte {
            b'"' => quote = !quote,
            b'#' if !quote => return &line[..index],
            _ => {}
        }
    }
    line
}

fn unquote(value: &str) -> String {
    let value = value.trim().trim_end_matches(',');
    if value.len() >= 2 && value.starts_with('"') && value.ends_with('"') {
        value[1..value.len() - 1].replace("\\\"", "\"")
    } else {
        value.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_named_oxcrawl_local() {
        let policy = LocalPolicy::defaults();
        assert_eq!(policy.user_agent, "oxcrawl_local");
    }

    #[test]
    fn chrome_and_firefox_presets_are_opt_in() {
        assert_eq!(resolve_user_agent("chrome").unwrap(), CHROME_UA);
        assert!(resolve_user_agent("firefox").unwrap().contains("Firefox/"));
        assert_eq!(
            resolve_user_agent("oxcrawl_local").unwrap(),
            "oxcrawl_local"
        );
        assert_eq!(
            resolve_user_agent("CustomCrawler/1").unwrap(),
            "CustomCrawler/1"
        );
        assert!(resolve_user_agent("bad\nagent").is_err());
    }

    #[test]
    fn file_then_env_then_call_and_worker_limits_are_ignored() {
        let mut env = HashMap::new();
        env.insert("OXCRAWL_LOCAL_USER_AGENT".into(), "firefox".into());
        env.insert("OXCRAWL_LOCAL_ROBOTS".into(), "true".into());
        env.insert("OXCRAWL_LOCAL_RPS".into(), "2".into());
        env.insert("OXCRAWL_REQUEST_SIGNING_REQUIRED".into(), "1".into());
        env.insert("OXCRAWL_RPS".into(), "1".into());
        let policy = resolve(
            "user_agent = \"chrome\"\nrespect_robots = false\nmax_rps = 2\n",
            &env,
            Overrides {
                user_agent: Some("CustomCrawler/1".into()),
                allow_private_ips: None,
            },
        )
        .unwrap();
        assert_eq!(policy.user_agent, "CustomCrawler/1");
        assert!(!format!("{policy:?}").contains("sign"));
        assert!(!format!("{policy:?}").contains("robots"));
        assert!(!format!("{policy:?}").contains("rps"));
    }
}
