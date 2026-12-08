//! MySQL 连接层查询：会话变量、master status、binlog 列表，以及 sqlx 行取值辅助。
//!
//! `decode_*` 是 sqlx 的怪癖封装：`SHOW` 语句返回的列类型在不同版本/驱动下可能是
//! 字符串、二进制或数值，逐个 `try_get` 降级比按列名取更稳。

use crate::config::normalize_identifier;
use anyhow::{Context, Result};
use sqlx::{Executor, MySql, Row};
use std::collections::HashMap;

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
