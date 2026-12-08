//! 表结构元数据查询与 SQL 片段拼装（JSON_OBJECT 快照列、标识符/字符串转义）。

use crate::config::Config;
use crate::source::conn::{decode_opt_text, decode_opt_u32, decode_opt_u64, decode_text};
use crate::state::column_meta;
use anyhow::{Context, Result, bail};
use mysql_canal::TableMeta;
use sqlx::{Executor, MySql};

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

pub async fn fetch_table_meta<'c, E>(executor: E, schema: &str, table: &str) -> Result<TableMeta>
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
    let primary_keys = columns.iter().filter(|c| c.primary_key).count();
    if primary_keys == 0 {
        // 无主键表无法生成稳定的 dedup_key，也无法做 keyset 分页，只能拒绝。
        bail!("table {schema}.{table} has no primary key");
    }
    Ok(TableMeta {
        schema: schema.into(),
        table: table.into(),
        columns,
    })
}

/// 主键列名，按 `PRIMARY KEY` 里的定义顺序（`STATISTICS.SEQ_IN_INDEX`）。
///
/// `information_schema.COLUMNS` 只能回答「是不是主键」，回答不了复合主键的列顺序；
/// 而 keyset 分页必须按索引顺序比较才能真正走到索引上——顺序错了会退化成全表扫描。
pub async fn fetch_primary_key_columns<'c, E>(
    executor: E,
    schema: &str,
    table: &str,
) -> Result<Vec<String>>
where
    E: Executor<'c, Database = MySql>,
{
    let rows = sqlx::query(
        "SELECT COLUMN_NAME FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' \
         ORDER BY SEQ_IN_INDEX",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(executor)
    .await
    .with_context(|| format!("fetch primary key of {schema}.{table}"))?;
    let mut names = Vec::with_capacity(rows.len());
    for row in rows {
        names.push(decode_text(&row, 0)?);
    }
    if names.is_empty() {
        bail!("table {schema}.{table} has no primary key");
    }
    Ok(names)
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
