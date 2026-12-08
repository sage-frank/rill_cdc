use crate::checkpoint::column_meta;
use crate::config::Config;
use crate::config::normalize_identifier;
use anyhow::{Context, Result, bail};
use mysql_canal::TableMeta;
use sqlx::{Column, Executor, MySql, Row};
use std::collections::HashMap;

fn decode_text(row: &sqlx::mysql::MySqlRow, index: usize) -> Result<String> {
    if let Ok(value) = row.try_get::<String, _>(index) {
        return Ok(value);
    }
    let bytes: Vec<u8> = row.try_get(index)?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn decode_opt_text(row: &sqlx::mysql::MySqlRow, index: usize) -> Result<Option<String>> {
    if let Ok(value) = row.try_get::<Option<String>, _>(index) {
        return Ok(value);
    }
    let bytes: Option<Vec<u8>> = row.try_get(index)?;
    Ok(bytes.map(|b| String::from_utf8_lossy(&b).into_owned()))
}

fn decode_u64(row: &sqlx::mysql::MySqlRow, index: usize) -> Result<u64> {
    if let Ok(value) = row.try_get::<u64, _>(index) {
        return Ok(value);
    }
    let value: i64 = row.try_get(index)?;
    value
        .try_into()
        .context("negative value decoded as u64")
}

fn decode_opt_u64(row: &sqlx::mysql::MySqlRow, index: usize) -> Result<Option<u64>> {
    if let Ok(value) = row.try_get::<Option<u64>, _>(index) {
        return Ok(value);
    }
    let value: Option<i64> = row.try_get(index)?;
    value
        .map(|v| v.try_into().context("negative value decoded as u64"))
        .transpose()
}

fn decode_opt_u32(row: &sqlx::mysql::MySqlRow, index: usize) -> Result<Option<u32>> {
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
        "SHOW VARIABLES WHERE Variable_name IN ('log_bin','binlog_format','binlog_row_image','gtid_mode')",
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

/// 按列名定位 SHOW 结果集里的列下标（大小写不敏感）。SHOW 语句的列顺序在不同
/// MySQL 版本间可能略有差异，按名取值比硬编码下标更稳。
fn column_index(row: &sqlx::mysql::MySqlRow, name: &str) -> Option<usize> {
    row.columns()
        .iter()
        .position(|c| c.name().eq_ignore_ascii_case(name))
}

/// 宽松地把一列取成文本：兼容字符串列、二进制列和数值列（SHOW 结果多为 VAR_STRING）。
fn cell_text(row: &sqlx::mysql::MySqlRow, index: Option<usize>) -> Option<String> {
    let index = index?;
    if let Ok(value) = row.try_get::<String, _>(index) {
        return Some(value);
    }
    if let Ok(bytes) = row.try_get::<Vec<u8>, _>(index) {
        return Some(String::from_utf8_lossy(&bytes).into_owned());
    }
    if let Ok(value) = row.try_get::<u64, _>(index) {
        return Some(value.to_string());
    }
    if let Ok(value) = row.try_get::<i64, _>(index) {
        return Some(value.to_string());
    }
    None
}

/// 宽松地把一列取成 u64：数值列直接取，文本列按十进制解析。
fn cell_u64(row: &sqlx::mysql::MySqlRow, index: Option<usize>) -> Option<u64> {
    let index = index?;
    if let Ok(value) = row.try_get::<u64, _>(index) {
        return Some(value);
    }
    if let Ok(value) = row.try_get::<i64, _>(index) {
        return u64::try_from(value).ok();
    }
    cell_text(row, Some(index))?.trim().parse().ok()
}

/// 判断一行 GTID 文本是否精确包含目标 (uuid, gno)。
///
/// 注意不能用 `info.contains("uuid:1")`：那会把 `uuid:10`、`uuid:100` 误判为命中
/// `uuid:1`，导致从错误的事务起点重放（漏事务）。这里按 `uuid:gno` / `uuid:start-end`
/// 解析后做数值区间比较，且 uuid 大小写不敏感。
fn gtid_info_contains(info: &str, uuid: &str, gno: u64) -> bool {
    for part in info.split(',') {
        let part = part.trim();
        let Some((part_uuid, range)) = part.rsplit_once(':') else {
            continue;
        };
        if !part_uuid.trim().eq_ignore_ascii_case(uuid) {
            continue;
        }
        let bounds: Vec<&str> = range.split('-').collect();
        match bounds.as_slice() {
            [single] => {
                if single.trim().parse::<u64>().ok() == Some(gno) {
                    return true;
                }
            }
            [start, end] => {
                if let (Ok(start), Ok(end)) =
                    (start.trim().parse::<u64>(), end.trim().parse::<u64>())
                {
                    if gno >= start && gno <= end {
                        return true;
                    }
                }
            }
            _ => {}
        }
    }
    false
}

/// 通过 SHOW BINLOG EVENTS 把单个 GTID(uuid:gno) 映射到 binlog (file, pos)。
/// 目标 GTID 事件的起始位置即事务起点；返回紧接着该 GTID 事件的下一个事件位置，
/// 这样重放会从该事务的行事件开始，避免重复 GTID 事件本身。
/// 若 GTID 尚未产生（在最新位点之后），返回 None，调用方可用最新位点启动。
pub async fn gtid_to_position<'c, E>(
    executor: E,
    gtid: &str,
) -> Result<Option<(String, u64)>>
where
    E: Executor<'c, Database = MySql> + Copy,
{
    let (uuid, gno) = gtid
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("invalid GTID '{gtid}', expected uuid:gno"))?;
    let gno: u64 = gno
        .parse()
        .with_context(|| format!("invalid GTID gno in '{gtid}'"))?;

    let logs = fetch_binary_logs(executor).await?;
    // 从最新到最旧扫描，通常目标 GTID 在较新的 binlog 中。
    for (file, _) in logs.iter().rev() {
        let sql = format!("SHOW BINLOG EVENTS IN {}", quote_string(file));
        let rows = sqlx::query(&sql)
            .fetch_all(executor)
            .await
            .with_context(|| format!("SHOW BINLOG EVENTS IN {file}"))?;
        let mut found = false;
        for row in &rows {
            let event_type =
                cell_text(row, column_index(row, "Event_type")).unwrap_or_default();
            let info = cell_text(row, column_index(row, "Info")).unwrap_or_default();
            if event_type.eq_ignore_ascii_case("Gtid") && gtid_info_contains(&info, uuid, gno) {
                found = true;
            }
            if found
                && (event_type.eq_ignore_ascii_case("Query")
                    || event_type.eq_ignore_ascii_case("WriteRows")
                    || event_type.eq_ignore_ascii_case("UpdateRows")
                    || event_type.eq_ignore_ascii_case("DeleteRows")
                    || event_type.eq_ignore_ascii_case("Xid"))
            {
                let Some(pos) = cell_u64(row, column_index(row, "Pos")) else {
                    bail!("SHOW BINLOG EVENTS IN {file}: cannot read Pos column");
                };
                return Ok(Some((file.clone(), pos)));
            }
        }
    }
    Ok(None)
}

pub async fn fetch_tables_in_scope<'c, E>(
    executor: E,
    config: &Config,
) -> Result<Vec<(String, String)>>
where
    E: Executor<'c, Database = MySql>,
{
    let schemas = config.selection.schemas();
    let placeholders = vec!["?"; schemas.len()].join(", ");
    let engine_filter = if config.selection.include_non_transactional() {
        "1=1"
    } else {
        "ENGINE = 'InnoDB'"
    };
    let sql = format!(
        "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA IN ({placeholders}) AND {engine_filter} \
         ORDER BY TABLE_SCHEMA, TABLE_NAME"
    );
    let mut query = sqlx::query(&sql);
    for schema in schemas {
        query = query.bind(schema);
    }
    let rows = query
        .fetch_all(executor)
        .await
        .context("list tables in selected schemas")?;
    let mut out = Vec::new();
    for row in rows {
        let schema = decode_text(&row, 0)?;
        let table = decode_text(&row, 1)?;
        if config.accepts(&schema, &table) {
            out.push((schema, table));
        }
    }
    Ok(out)
}

pub async fn fetch_table_meta<'c, E>(
    executor: E,
    schema: &str,
    table: &str,
) -> Result<TableMeta>
where
    E: Executor<'c, Database = MySql>,
{
    let rows = sqlx::query(
        "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY, \
         CHARACTER_SET_NAME, CHARACTER_OCTET_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, \
         DATETIME_PRECISION, EXTRA \
         FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(executor)
    .await
    .with_context(|| format!("fetch metadata for {schema}.{table}"))?;
    if rows.is_empty() {
        bail!("table {schema}.{table} does not exist or has no columns");
    }
    let mut columns = Vec::new();
    for row in rows {
        let name = decode_text(&row, 0)?;
        let data_type = decode_text(&row, 1)?;
        let column_type = decode_text(&row, 2)?;
        let nullable = decode_text(&row, 3)?;
        let column_key = decode_text(&row, 4)?;
        let charset = decode_opt_text(&row, 5)?;
        let octet_length = decode_opt_u64(&row, 6)?;
        let numeric_precision = decode_opt_u32(&row, 7)?;
        let numeric_scale = decode_opt_u32(&row, 8)?;
        let datetime_precision = decode_opt_u32(&row, 9)?;
        let extra = decode_text(&row, 10)?;
        columns.push(column_meta(
            name,
            data_type,
            column_type,
            nullable == "YES",
            column_key == "PRI",
            charset,
            octet_length,
            numeric_precision,
            numeric_scale,
            datetime_precision,
            extra,
        ));
    }
    let primary_keys: Vec<_> = columns.iter().filter(|c| c.primary_key).collect();
    if primary_keys.len() != 1 {
        bail!(
            "table {schema}.{table} must have exactly one primary key column, found {}",
            primary_keys.len()
        );
    }
    Ok(TableMeta {
        schema: schema.into(),
        table: table.into(),
        columns,
    })
}

pub fn primary_key_name(meta: &TableMeta) -> &str {
    meta.columns
        .iter()
        .find(|c| c.primary_key)
        .map(|c| c.name.as_str())
        .expect("table meta has exactly one primary key")
}

pub fn quote_ident(name: &str) -> Result<String> {
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
    {
        bail!("unsafe identifier: {name}");
    }
    Ok(format!("`{name}`"))
}

pub fn quote_string(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

pub fn json_object_sql(meta: &TableMeta) -> Result<String> {
    let pairs: Vec<String> = meta
        .columns
        .iter()
        .map(|c| {
            format!(
                "{}, {}",
                quote_string(&c.name),
                quote_ident(&c.name).unwrap_or_else(|_| format!("`{}`", c.name))
            )
        })
        .collect();
    Ok(format!("JSON_OBJECT({})", pairs.join(", ")))
}

#[cfg(test)]
mod tests {
    use super::*;

    const UUID: &str = "3e11ea9c-8f48-11eb-aabc-0242ac120100";

    #[test]
    fn gtid_info_matches_exact_gno() {
        assert!(gtid_info_contains(&format!("{UUID}:1"), UUID, 1));
        assert!(!gtid_info_contains(&format!("{UUID}:1"), UUID, 2));
    }

    #[test]
    fn gtid_info_does_not_prefix_match() {
        // 关键回归：uuid:1 不能被误判为包含 uuid:10 / uuid:100。
        assert!(!gtid_info_contains(&format!("{UUID}:10"), UUID, 1));
        assert!(!gtid_info_contains(&format!("{UUID}:100"), UUID, 1));
        assert!(gtid_info_contains(&format!("{UUID}:10"), UUID, 10));
    }

    #[test]
    fn gtid_info_handles_ranges_and_multi_sets() {
        assert!(gtid_info_contains(&format!("{UUID}:1-5"), UUID, 3));
        assert!(!gtid_info_contains(&format!("{UUID}:1-5"), UUID, 6));
        let multi = format!("other-uuid-0000:1,{UUID}:7");
        assert!(gtid_info_contains(&multi, UUID, 7));
        assert!(!gtid_info_contains(&multi, UUID, 1));
    }

    #[test]
    fn gtid_info_uuid_is_case_insensitive() {
        assert!(gtid_info_contains(&format!("{}:2", UUID.to_uppercase()), UUID, 2));
    }
}
