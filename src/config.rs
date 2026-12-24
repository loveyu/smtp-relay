use std::collections::BTreeMap;
use std::env;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

/// 顶层服务配置，支持从 YAML 文件加载并通过 `SMTP_RELAY_*` 环境变量覆盖。
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct Config {
    pub node: String,
    pub smtp: SmtpConfig,
    pub spool: SpoolConfig,
    pub upstream: UpstreamConfig,
    pub health: Option<HealthConfig>,
    pub accounts: Vec<AccountConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct SmtpConfig {
    pub listen_addr: String,
    pub hostname: String,
    pub auth_required: bool,
    pub max_message_bytes: usize,
    pub max_recipients: usize,
    pub max_connections: usize,
    pub io_timeout_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct SpoolConfig {
    pub dir: PathBuf,
    pub scan_interval_secs: u64,
    pub max_attempts: u32,
    pub initial_backoff_secs: u64,
    pub max_backoff_secs: u64,
    pub workers: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct UpstreamConfig {
    pub url: String,
    pub timeout_secs: u64,
    pub headers: BTreeMap<String, String>,
    pub success_json_field: Option<String>,
    pub success_json_equals: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HealthConfig {
    pub listen_addr: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AccountConfig {
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub route: Option<String>,
    #[serde(default)]
    pub upstream_url: Option<String>,
    #[serde(default)]
    pub upstream_headers: Option<BTreeMap<String, String>>,
}

/// 认证通过后的路由与上游覆盖信息，不包含密码。
#[derive(Debug, Clone)]
pub struct AuthenticatedRoute {
    pub username: String,
    pub route: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            node: "default".to_string(),
            smtp: SmtpConfig::default(),
            spool: SpoolConfig::default(),
            upstream: UpstreamConfig::default(),
            health: None,
            accounts: Vec::new(),
        }
    }
}

impl Default for SmtpConfig {
    fn default() -> Self {
        Self {
            listen_addr: "127.0.0.1:1025".to_string(),
            hostname: "smtp-relay.local".to_string(),
            auth_required: true,
            max_message_bytes: 10 * 1024 * 1024,
            max_recipients: 100,
            max_connections: 64,
            io_timeout_secs: 30,
        }
    }
}

impl Default for SpoolConfig {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("./spool"),
            scan_interval_secs: 5,
            max_attempts: 10,
            initial_backoff_secs: 5,
            max_backoff_secs: 1800,
            workers: 2,
        }
    }
}

impl Default for UpstreamConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            timeout_secs: 15,
            headers: BTreeMap::new(),
            success_json_field: None,
            success_json_equals: None,
        }
    }
}

impl Config {
    /// 从可选 YAML 文件加载配置，并用环境变量覆盖，最后执行边界校验。
    pub fn load(config_path: Option<&Path>) -> Result<Self> {
        let env_path = env::var("SMTP_RELAY_CONFIG")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from);
        let path = config_path.map(Path::to_path_buf).or(env_path);

        let mut cfg = if let Some(p) = path {
            let content = std::fs::read_to_string(&p)
                .with_context(|| format!("failed to read config file: {}", p.display()))?;
            serde_yaml::from_str::<Config>(&content)
                .with_context(|| format!("failed to parse YAML config: {}", p.display()))?
        } else {
            Config::default()
        };

        cfg.apply_env_overrides(&env::vars().collect())?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// 供测试和启动阶段复用：从键值映射应用 `SMTP_RELAY_*` 环境变量覆盖。
    pub fn apply_env_overrides(&mut self, vars: &BTreeMap<String, String>) -> Result<()> {
        if let Some(v) = non_empty(vars, "SMTP_RELAY_NODE") {
            self.node = v;
        }
        if let Some(v) = non_empty(vars, "SMTP_RELAY_SMTP_LISTEN_ADDR") {
            self.smtp.listen_addr = v;
        }
        if let Some(v) = non_empty(vars, "SMTP_RELAY_SMTP_HOSTNAME") {
            self.smtp.hostname = v;
        }
        if let Some(v) = parse_bool(vars, "SMTP_RELAY_SMTP_AUTH_REQUIRED")? {
            self.smtp.auth_required = v;
        }
        if let Some(v) = parse_num::<usize>(vars, "SMTP_RELAY_SMTP_MAX_MESSAGE_BYTES")? {
            self.smtp.max_message_bytes = v;
        }
        if let Some(v) = parse_num::<usize>(vars, "SMTP_RELAY_SMTP_MAX_RECIPIENTS")? {
            self.smtp.max_recipients = v;
        }
        if let Some(v) = parse_num::<usize>(vars, "SMTP_RELAY_SMTP_MAX_CONNECTIONS")? {
            self.smtp.max_connections = v;
        }
        if let Some(v) = parse_num::<u64>(vars, "SMTP_RELAY_SMTP_IO_TIMEOUT_SECS")? {
            self.smtp.io_timeout_secs = v;
        }

        if let Some(v) = non_empty(vars, "SMTP_RELAY_SPOOL_DIR") {
            self.spool.dir = PathBuf::from(v);
        }
        if let Some(v) = parse_num::<u64>(vars, "SMTP_RELAY_SPOOL_SCAN_INTERVAL_SECS")? {
            self.spool.scan_interval_secs = v;
        }
        if let Some(v) = parse_num::<u32>(vars, "SMTP_RELAY_SPOOL_MAX_ATTEMPTS")? {
            self.spool.max_attempts = v;
        }
        if let Some(v) = parse_num::<u64>(vars, "SMTP_RELAY_SPOOL_INITIAL_BACKOFF_SECS")? {
            self.spool.initial_backoff_secs = v;
        }
        if let Some(v) = parse_num::<u64>(vars, "SMTP_RELAY_SPOOL_MAX_BACKOFF_SECS")? {
            self.spool.max_backoff_secs = v;
        }
        if let Some(v) = parse_num::<usize>(vars, "SMTP_RELAY_SPOOL_WORKERS")? {
            self.spool.workers = v;
        }

        if let Some(v) = non_empty(vars, "SMTP_RELAY_UPSTREAM_URL") {
            self.upstream.url = v;
        }
        if let Some(v) = parse_num::<u64>(vars, "SMTP_RELAY_UPSTREAM_TIMEOUT_SECS")? {
            self.upstream.timeout_secs = v;
        }
        if let Some(v) = vars.get("SMTP_RELAY_UPSTREAM_SUCCESS_JSON_FIELD") {
            let trimmed = v.trim();
            self.upstream.success_json_field = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            };
        }
        if let Some(v) = vars.get("SMTP_RELAY_UPSTREAM_SUCCESS_JSON_EQUALS") {
            let trimmed = v.trim();
            self.upstream.success_json_equals = if trimmed.is_empty() {
                None
            } else {
                // 优先按 JSON 标量解析（如 0 / true / "ok"），回退为纯字符串。
                Some(
                    serde_json::from_str::<serde_json::Value>(trimmed)
                        .unwrap_or_else(|_| serde_json::Value::String(trimmed.to_string())),
                )
            };
        }
        if let Some(raw_headers) = non_empty(vars, "SMTP_RELAY_UPSTREAM_HEADERS") {
            let parsed: BTreeMap<String, String> = serde_json::from_str(&raw_headers)
                .context("SMTP_RELAY_UPSTREAM_HEADERS must be a valid JSON object")?;
            for (k, v) in parsed {
                self.upstream.headers.insert(k, v);
            }
        }
        // 支持 SMTP_RELAY_UPSTREAM_HEADER_X_AUTH_TOKEN=... 快捷注入单个请求头。
        const HEADER_PREFIX: &str = "SMTP_RELAY_UPSTREAM_HEADER_";
        for (k, v) in vars {
            if let Some(suffix) = k.strip_prefix(HEADER_PREFIX) {
                if !suffix.is_empty() && !v.is_empty() {
                    let header_name = suffix.to_ascii_lowercase().replace('_', "-");
                    self.upstream.headers.insert(header_name, v.clone());
                }
            }
        }

        if let Some(v) = vars.get("SMTP_RELAY_HEALTH_LISTEN_ADDR") {
            let trimmed = v.trim();
            self.health = if trimmed.is_empty() {
                None
            } else {
                Some(HealthConfig {
                    listen_addr: trimmed.to_string(),
                })
            };
        }

        if let Some(raw_accounts) = non_empty(vars, "SMTP_RELAY_ACCOUNTS") {
            let parsed: Vec<AccountConfig> = serde_json::from_str(&raw_accounts)
                .context("SMTP_RELAY_ACCOUNTS must be a valid JSON array")?;
            self.accounts = parsed;
        } else if let (Some(user), Some(pass)) = (
            non_empty(vars, "SMTP_RELAY_SMTP_USER"),
            non_empty(vars, "SMTP_RELAY_SMTP_PASS"),
        ) {
            // 快捷单账号环境变量：覆盖或追加同名账号，适合纯环境变量启动。
            let route = non_empty(vars, "SMTP_RELAY_SMTP_ROUTE");
            if let Some(existing) = self.accounts.iter_mut().find(|a| a.username == user) {
                existing.password = pass;
                if route.is_some() {
                    existing.route = route;
                }
            } else {
                self.accounts.push(AccountConfig {
                    username: user,
                    password: pass,
                    route,
                    upstream_url: None,
                    upstream_headers: None,
                });
            }
        }

        Ok(())
    }

    /// 校验配置完整性与安全边界。
    pub fn validate(&self) -> Result<()> {
        if self.node.trim().is_empty() {
            bail!("node must not be empty");
        }
        if self.smtp.listen_addr.trim().is_empty() {
            bail!("smtp.listen_addr must not be empty");
        }
        if self.smtp.max_message_bytes == 0 {
            bail!("smtp.max_message_bytes must be > 0");
        }
        if self.smtp.max_recipients == 0 {
            bail!("smtp.max_recipients must be > 0");
        }
        if self.smtp.max_connections == 0 {
            bail!("smtp.max_connections must be > 0");
        }
        if self.spool.max_attempts == 0 {
            bail!("spool.max_attempts must be > 0");
        }
        if self.spool.workers == 0 {
            bail!("spool.workers must be > 0");
        }
        if self.smtp.auth_required && self.accounts.is_empty() {
            bail!("smtp.auth_required is true, but no accounts are configured");
        }

        let mut seen_users = std::collections::HashSet::new();
        for acc in &self.accounts {
            if acc.username.trim().is_empty() || acc.password.is_empty() {
                bail!("account username and password must not be empty");
            }
            if !seen_users.insert(acc.username.as_str()) {
                bail!("duplicate account username: {}", acc.username);
            }
            if let Some(url) = &acc.upstream_url {
                validate_http_url(url)?;
            }
        }

        let has_global_upstream = !self.upstream.url.trim().is_empty();
        if has_global_upstream {
            validate_http_url(&self.upstream.url)?;
        } else if self.accounts.is_empty() || self.accounts.iter().any(|a| a.upstream_url.is_none())
        {
            bail!("upstream.url must be configured unless every account defines upstream_url");
        }

        if self.upstream.success_json_field.is_some() != self.upstream.success_json_equals.is_some()
        {
            bail!(
                "upstream.success_json_field and upstream.success_json_equals must be set together"
            );
        }

        Ok(())
    }

    /// 使用常量时间比对校验 SMTP 账号密码，防止时序泄露。
    pub fn authenticate(&self, username: &str, password: &str) -> Option<AuthenticatedRoute> {
        for acc in &self.accounts {
            let user_ok = acc.username.as_bytes().ct_eq(username.as_bytes());
            let pass_ok = acc.password.as_bytes().ct_eq(password.as_bytes());
            if bool::from(user_ok & pass_ok) {
                let route = acc
                    .route
                    .as_deref()
                    .filter(|r| !r.trim().is_empty())
                    .unwrap_or(&acc.username)
                    .to_string();
                return Some(AuthenticatedRoute {
                    username: acc.username.clone(),
                    route,
                });
            }
        }
        None
    }

    /// 按发件认证账号解析生效的上游 URL 与合并后的请求头。
    pub fn resolve_upstream(&self, auth_user: Option<&str>) -> (&str, BTreeMap<String, String>) {
        let mut headers = self.upstream.headers.clone();
        if let Some(user) = auth_user {
            if let Some(acc) = self.accounts.iter().find(|a| a.username == user) {
                if let Some(override_headers) = &acc.upstream_headers {
                    for (k, v) in override_headers {
                        headers.insert(k.clone(), v.clone());
                    }
                }
                if let Some(url) = &acc.upstream_url {
                    return (url.as_str(), headers);
                }
            }
        }
        (self.upstream.url.as_str(), headers)
    }
}

fn validate_http_url(url: &str) -> Result<()> {
    let trimmed = url.trim();
    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
        bail!("upstream URL must start with http:// or https://: {trimmed}");
    }
    Ok(())
}

fn non_empty(vars: &BTreeMap<String, String>, key: &str) -> Option<String> {
    vars.get(key)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn parse_bool(vars: &BTreeMap<String, String>, key: &str) -> Result<Option<bool>> {
    let Some(raw) = non_empty(vars, key) else {
        return Ok(None);
    };
    match raw.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(Some(true)),
        "0" | "false" | "no" | "off" => Ok(Some(false)),
        _ => bail!("invalid boolean value for {key}: {raw}"),
    }
}

fn parse_num<T: std::str::FromStr>(vars: &BTreeMap<String, String>, key: &str) -> Result<Option<T>>
where
    T::Err: std::fmt::Display,
{
    let Some(raw) = non_empty(vars, key) else {
        return Ok(None);
    };
    let parsed = raw
        .parse::<T>()
        .map_err(|e| anyhow::anyhow!("invalid numeric value for {key}: {raw} ({e})"))?;
    Ok(Some(parsed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yaml_and_env_override_work_together() {
        let yaml = r#"
node: "node-a"
smtp:
  listen_addr: "127.0.0.1:2025"
upstream:
  url: "https://old.example.com/relay"
  headers:
    x-auth-token: "yaml-token"
accounts:
  - username: "blog"
    password: "yaml-password"
    route: "blog-route"
"#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        let mut vars = BTreeMap::new();
        vars.insert("SMTP_RELAY_NODE".into(), "node-b".into());
        vars.insert(
            "SMTP_RELAY_UPSTREAM_URL".into(),
            "https://new.example.com/relay".into(),
        );
        vars.insert(
            "SMTP_RELAY_UPSTREAM_HEADER_X_AUTH_TOKEN".into(),
            "env-token".into(),
        );
        vars.insert(
            "SMTP_RELAY_UPSTREAM_SUCCESS_JSON_FIELD".into(),
            "code".into(),
        );
        vars.insert("SMTP_RELAY_UPSTREAM_SUCCESS_JSON_EQUALS".into(), "0".into());

        cfg.apply_env_overrides(&vars).unwrap();
        cfg.validate().unwrap();

        assert_eq!(cfg.node, "node-b");
        assert_eq!(cfg.smtp.listen_addr, "127.0.0.1:2025");
        let (url, headers) = cfg.resolve_upstream(Some("blog"));
        assert_eq!(url, "https://new.example.com/relay");
        assert_eq!(
            headers.get("x-auth-token").map(String::as_str),
            Some("env-token")
        );
        assert_eq!(cfg.upstream.success_json_field.as_deref(), Some("code"));
        assert_eq!(cfg.upstream.success_json_equals, Some(serde_json::json!(0)));
        assert!(cfg.authenticate("blog", "yaml-password").is_some());
        assert!(cfg.authenticate("blog", "wrong").is_none());
    }

    #[test]
    fn pure_env_single_account_config_is_valid() {
        let mut cfg = Config::default();
        let mut vars = BTreeMap::new();
        vars.insert(
            "SMTP_RELAY_UPSTREAM_URL".into(),
            "https://api.example.com/hook".into(),
        );
        vars.insert("SMTP_RELAY_SMTP_USER".into(), "app".into());
        vars.insert("SMTP_RELAY_SMTP_PASS".into(), "secret".into());
        vars.insert("SMTP_RELAY_SMTP_ROUTE".into(), "main-app".into());

        cfg.apply_env_overrides(&vars).unwrap();
        cfg.validate().unwrap();

        let authed = cfg.authenticate("app", "secret").unwrap();
        assert_eq!(authed.route, "main-app");
    }
}
