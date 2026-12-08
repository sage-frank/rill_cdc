use anyhow::{Result, bail};
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct Config {
    pub source_id: String,
    pub url_env: String,
    pub server_id: u32,
    pub row_image: RowImage,
    pub state_file: String,
    pub bootstrap_file: String,
    pub gtid_file: String,
    pub selection: Selection,
    pub output: OutputConfig,
    pub start: StartConfig,
    pub runtime: RuntimeConfig,
    pub metrics: MetricsConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            source_id: "demo".into(),
            url_env: "RILLCDC_MYSQL_URL".into(),
            server_id: 901001,
            row_image: RowImage::Full,
            state_file: "state/demo-state.json".into(),
            bootstrap_file: "state/demo-bootstrap.json".into(),
            gtid_file: "state/demo-gtid.json".into(),
            selection: Selection::default(),
            output: OutputConfig::default(),
            start: StartConfig::default(),
            runtime: RuntimeConfig::default(),
            metrics: MetricsConfig::default(),
        }
    }
}

impl Config {
    pub fn read(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let mut config: Config = toml::from_str(&text)?;
        let base = path.parent().unwrap_or_else(|| Path::new("."));
        config.state_file = resolve_path(base, &config.state_file);
        config.bootstrap_file = resolve_path(base, &config.bootstrap_file);
        config.gtid_file = resolve_path(base, &config.gtid_file);
        config.output.file = resolve_path(base, &config.output.file);
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.source_id.is_empty() {
            bail!("source_id must not be empty");
        }
        if self.url_env.is_empty() {
            bail!("url_env must not be empty");
        }
        if self.server_id == 0 {
            bail!("server_id must be nonzero");
        }
        if self.selection.schemas().is_empty() {
            bail!("selection.schemas must not be empty");
        }
        if self.output.file.is_empty() {
            bail!("output.file must not be empty");
        }
        if self.runtime.read_timeout_secs == 0 {
            bail!("runtime.read_timeout_secs must be greater than zero");
        }
        if self.runtime.reconnect_backoff_ms == 0 {
            bail!("runtime.reconnect_backoff_ms must be greater than zero");
        }
        if self.runtime.reconnect_max_backoff_ms < self.runtime.reconnect_backoff_ms {
            bail!("runtime.reconnect_max_backoff_ms must be >= reconnect_backoff_ms");
        }
        if self.runtime.max_pending_events == 0 || self.runtime.max_pending_bytes == 0 {
            bail!("runtime.max_pending_events and max_pending_bytes must be greater than zero");
        }
        Ok(())
    }

    pub fn mysql_url(&self) -> Result<String> {
        std::env::var(&self.url_env)
            .map_err(|_| anyhow::anyhow!("environment variable {} is not set", self.url_env))
    }

    pub fn accepts(&self, schema: &str, table: &str) -> bool {
        let schema = normalize_identifier(schema);
        let table = normalize_identifier(table);
        if !self
            .selection
            .schemas()
            .iter()
            .any(|s| normalize_identifier(s) == schema)
        {
            return false;
        }
        match &self.selection {
            Selection::All { .. } => true,
            Selection::Include { tables, .. } => tables.iter().any(|t| {
                normalize_identifier(&t.schema) == schema && normalize_identifier(&t.table) == table
            }),
        }
    }
}

pub fn normalize_identifier(value: &str) -> String {
    value.trim_matches('`').to_lowercase()
}

fn resolve_path(base: &Path, value: &str) -> String {
    let path = Path::new(value);
    if path.is_absolute() {
        value.to_string()
    } else {
        base.join(path).to_string_lossy().into_owned()
    }
}

/// 运行时韧性参数：重连退避、空闲读超时、大事务缓冲阈值。
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct RuntimeConfig {
    /// 连接读超时秒数；超时按空闲处理并重连。必须小于 MySQL 的 wait_timeout。
    pub read_timeout_secs: u64,
    /// 初始重连退避毫秒数。
    pub reconnect_backoff_ms: u64,
    /// 重连退避上限毫秒数。
    pub reconnect_max_backoff_ms: u64,
    /// 单次事务最多在内存保留多少事件，超过后 spill 到临时文件。
    pub max_pending_events: usize,
    /// 单次事务事件序列化后最多在内存保留多少字节，超过后 spill。
    pub max_pending_bytes: u64,
    /// spill 临时目录；空字符串表示系统临时目录。
    pub spill_dir: String,
    /// 空闲心跳日志间隔秒数；0 表示关闭。
    pub heartbeat_secs: u64,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            // 必须大于底层 crate 内置的 30 秒心跳周期，否则空闲时 socket 先超时，
            // 会把正常心跳误判为断线而反复重连。
            read_timeout_secs: 60,
            reconnect_backoff_ms: 1000,
            reconnect_max_backoff_ms: 30_000,
            max_pending_events: 50_000,
            max_pending_bytes: 64 * 1024 * 1024,
            spill_dir: String::new(),
            heartbeat_secs: 30,
        }
    }
}

/// Prometheus 指标端点配置。
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct MetricsConfig {
    pub enabled: bool,
    /// 监听地址，如 127.0.0.1:9098。
    pub listen: String,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen: "127.0.0.1:9098".into(),
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum RowImage {
    #[default]
    Minimal,
    Full,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "mode", rename_all = "lowercase")]
pub enum Selection {
    All {
        schemas: Vec<String>,
        #[serde(default)]
        include_non_transactional: bool,
    },
    Include {
        #[serde(default)]
        schemas: Vec<String>,
        tables: Vec<TableSelector>,
    },
}

impl Default for Selection {
    fn default() -> Self {
        Self::All {
            schemas: vec!["demo".into()],
            include_non_transactional: false,
        }
    }
}

impl Selection {
    pub fn schemas(&self) -> &[String] {
        match self {
            Self::All { schemas, .. } | Self::Include { schemas, .. } => schemas,
        }
    }

    pub fn include_non_transactional(&self) -> bool {
        matches!(
            self,
            Self::All {
                include_non_transactional: true,
                ..
            }
        )
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct TableSelector {
    pub schema: String,
    pub table: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct OutputConfig {
    pub file: String,
    pub flush: FlushPolicy,
    pub sync_data: bool,
    pub max_size_mb: u64,
    /// 精确字节阈值，优先于 max_size_mb；0 表示按 max_size_mb。
    #[serde(default)]
    pub max_size_bytes: u64,
}

impl Default for OutputConfig {
    fn default() -> Self {
        Self {
            file: "out/events.jsonl".into(),
            flush: FlushPolicy::PerTx,
            sync_data: false,
            max_size_mb: 512,
            max_size_bytes: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FlushPolicy {
    #[default]
    PerTx,
    PerEvent,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct StartConfig {
    pub mode: StartMode,
    pub file: Option<String>,
    pub pos: Option<u64>,
    pub gtid: Option<String>,
}

impl Default for StartConfig {
    fn default() -> Self {
        Self {
            mode: StartMode::Saved,
            file: None,
            pos: None,
            gtid: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StartMode {
    #[default]
    Saved,
    Manual,
    End,
    Snapshot,
    Gtid,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn include_mode_filters_tables() {
        let config = Config {
            selection: Selection::Include {
                schemas: vec!["demo".into()],
                tables: vec![TableSelector {
                    schema: "demo".into(),
                    table: "t_order".into(),
                }],
            },
            ..Config::default()
        };
        assert!(config.accepts("demo", "t_order"));
        assert!(!config.accepts("demo", "t_user"));
    }

    #[test]
    fn all_mode_accepts_schema_tables() {
        let config = Config::default();
        assert!(config.accepts("demo", "anything"));
        assert!(!config.accepts("other", "anything"));
    }

    #[test]
    fn parses_runtime_and_metrics_sections() {
        let text = r#"
source_id = "src"
url_env = "URL"
server_id = 42
state_file = "s.json"
bootstrap_file = "b.json"
gtid_file = "g.json"

[selection]
mode = "all"
schemas = ["db"]

[output]
file = "o.jsonl"

[runtime]
read_timeout_secs = 7
reconnect_backoff_ms = 250
reconnect_max_backoff_ms = 5000
max_pending_events = 100
max_pending_bytes = 4096
spill_dir = "/tmp/spill"
heartbeat_secs = 15

[metrics]
enabled = true
listen = "127.0.0.1:9999"
"#;
        let config: Config = toml::from_str(text).unwrap();
        assert_eq!(config.runtime.read_timeout_secs, 7);
        assert_eq!(config.runtime.reconnect_backoff_ms, 250);
        assert_eq!(config.runtime.max_pending_events, 100);
        assert_eq!(config.runtime.spill_dir, "/tmp/spill");
        assert_eq!(config.runtime.heartbeat_secs, 15);
        assert!(config.metrics.enabled);
        assert_eq!(config.metrics.listen, "127.0.0.1:9999");
    }

    #[test]
    fn defaults_are_production_sane() {
        let config = Config::default();
        // 默认读超时必须大于底层 30 秒心跳，避免空闲误报重连。
        assert!(config.runtime.read_timeout_secs > 30);
        assert_eq!(config.runtime.max_pending_events, 50_000);
        assert_eq!(config.runtime.max_pending_bytes, 64 * 1024 * 1024);
        assert_eq!(config.row_image, RowImage::Full);
        assert!(!config.metrics.enabled);
    }
}
