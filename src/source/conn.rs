//! MySQL 连接层查询：会话变量、master status、binlog 列表，以及 sqlx 行取值辅助。
//!
//! `decode_*` 是 sqlx 的怪癖封装：`SHOW` 语句返回的列类型在不同版本/驱动下可能是
//! 字符串、二进制或数值，逐个 `try_get` 降级比按列名取更稳。

use crate::config::Config;
use crate::config::normalize_identifier;
use anyhow::{Context, Result};
use sqlx::ConnectOptions;
use sqlx::mysql::{MySqlConnectOptions, MySqlSslMode};
use sqlx::{Executor, MySql, Row};
use std::collections::HashMap;
use std::time::Duration;

/// 构造 sqlx 连接参数：URL + 加密配置。
///
/// 所有走 sqlx 的地方（preflight / snapshot / 元数据）都必须经这里，
/// 否则同一次运行里会出现一部分查询加密、一部分明文的割裂状态。
pub fn connect_options(config: &Config) -> Result<MySqlConnectOptions> {
    let url = config.mysql_url()?;
    let mode = crate::source::tls::sqlx_ssl_mode(&config.tls);
    let parsed = url::Url::parse(&url)
        .with_context(|| format!("parse MySQL URL from {}", config.url_env))?;
    let mut options = MySqlConnectOptions::from_url(&parsed)
        .with_context(|| format!("invalid MySQL URL in {}", config.url_env))?
        .ssl_mode(mode);

    if !matches!(mode, MySqlSslMode::Disabled) {
        if !config.tls.ca_file.is_empty() {
            options = options.ssl_ca(&config.tls.ca_file);
        }
        if !config.tls.cert_file.is_empty() {
            options = options
                .ssl_client_cert(&config.tls.cert_file)
                .ssl_client_key(&config.tls.key_file);
        }
    }
    Ok(options)
}

/// 建立 binlog 流用的阻塞连接。
///
/// `mysql-replication` 自带的 `stream::connect` 只接受一个 CA 路径，无法表达
/// `required`（不校验）与客户端证书。这里自己建 `Conn` 再交给
/// `ReplicationStream::from_connection`，TLS 语义与 sqlx 侧由同一份配置决定。
///
/// 超时与 `max_allowed_packet` 必须和上游 crate 的取值一致：包上限决定了单个
/// binlog 事件能否完整读取，调小会在遇到大事务时截断事件。
pub fn connect_binlog(config: &Config) -> Result<mysql::Conn> {
    crate::source::tls::prepare(&config.tls)?;
    let url = config.mysql_url()?;
    let opts = mysql::Opts::from_url(&url)
        .map_err(|e| anyhow::anyhow!("parse MySQL URL from {}: {e}", config.url_env))?;
    let packet_limit = opts
        .get_max_allowed_packet()
        .unwrap_or(mysql_replication::MAX_EVENT_BYTES + 1)
        .min(mysql_replication::MAX_EVENT_BYTES + 1);
    let mut builder = mysql::OptsBuilder::from_opts(opts)
        .max_allowed_packet(Some(packet_limit))
        .tcp_connect_timeout(Some(Duration::from_secs(10)))
        .read_timeout(Some(Duration::from_secs(config.runtime.read_timeout_secs)));
    if let Some(ssl) = crate::source::tls::ssl_opts(&config.tls)? {
        builder = builder.ssl_opts(ssl);
    }
    mysql::Conn::new(builder).map_err(|e| anyhow::anyhow!("connect to MySQL: {e}"))
}

pub(crate) fn decode_text(row: &sqlx::mysql::MySqlRow, index: usize) -> Result<String> {
    if let Ok(value) = row.try_get::<String, _>(index) {
        return Ok(value);
    }
    let bytes: Vec<u8> = row.try_get(index)?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

pub(crate) fn decode_opt_text(row: &sqlx::mysql::MySqlRow, index: usize) -> Result<Option<String>> {
    if let Ok(value) = row.try_get::<Option<String>, _>(index) {
        return Ok(value);
    }
    let bytes: Option<Vec<u8>> = row.try_get(index)?;
    Ok(bytes.map(|b| String::from_utf8_lossy(&b).into_owned()))
}

pub(crate) fn decode_u64(row: &sqlx::mysql::MySqlRow, index: usize) -> Result<u64> {
    if let Ok(value) = row.try_get::<u64, _>(index) {
        return Ok(value);
    }
    let value: i64 = row.try_get(index)?;
    value.try_into().context("negative value decoded as u64")
}

pub(crate) fn decode_opt_u64(row: &sqlx::mysql::MySqlRow, index: usize) -> Result<Option<u64>> {
    if let Ok(value) = row.try_get::<Option<u64>, _>(index) {
        return Ok(value);
    }
    let value: Option<i64> = row.try_get(index)?;
    value
        .map(|v| v.try_into().context("negative value decoded as u64"))
        .transpose()
}

pub(crate) fn decode_opt_u32(row: &sqlx::mysql::MySqlRow, index: usize) -> Result<Option<u32>> {
    if let Ok(value) = row.try_get::<Option<u32>, _>(index) {
        return Ok(value);
    }
    let value: Option<i64> = row.try_get(index)?;
    value
        .map(|v| u32::try_from(v).context("value overflows u32"))
        .transpose()
}

pub async fn fetch_variables<'c, E>(executor: E) -> Result<HashMap<String, String>>
where
    E: Executor<'c, Database = MySql>,
{
    let rows = sqlx::query(
        "SHOW VARIABLES WHERE Variable_name IN (\
           'log_bin','binlog_format','binlog_row_image','gtid_mode',\
           'binlog_transaction_compression','binlog_row_value_options',\
           'binlog_row_metadata','require_secure_transport',\
           'binlog_expire_logs_seconds','server_id')",
    )
    .fetch_all(executor)
    .await
    .context("query MySQL variables")?;
    let mut out = HashMap::new();
    for row in rows {
        let name = decode_text(&row, 0)?;
        let value = decode_text(&row, 1)?;
        out.insert(normalize_identifier(&name), value);
    }
    Ok(out)
}

pub async fn fetch_master_status<'c, E>(executor: E) -> Result<(String, u64)>
where
    E: Executor<'c, Database = MySql>,
{
    let row = sqlx::query("SHOW MASTER STATUS")
        .fetch_optional(executor)
        .await
        .context("query SHOW MASTER STATUS")?
        .ok_or_else(|| anyhow::anyhow!("SHOW MASTER STATUS is empty; check binlog grants"))?;
    let file = decode_text(&row, 0)?;
    let pos = decode_u64(&row, 1)?;
    Ok((file, pos))
}

pub async fn fetch_binary_logs<'c, E>(executor: E) -> Result<Vec<(String, u64)>>
where
    E: Executor<'c, Database = MySql>,
{
    let rows = sqlx::query("SHOW BINARY LOGS")
        .fetch_all(executor)
        .await
        .context("query SHOW BINARY LOGS")?;
    let mut out = Vec::new();
    for row in rows {
        let name = decode_text(&row, 0)?;
        let size = decode_u64(&row, 1)?;
        out.push((name, size));
    }
    Ok(out)
}
