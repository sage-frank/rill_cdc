use crate::config::Config;
use crate::source::conn::fetch_variables;
use crate::source::metadata::{fetch_table_meta, fetch_tables_in_scope};
use anyhow::{Result, bail};
use mysql_canal::TableMeta;
use sqlx::mysql::MySqlPool;
use sqlx::mysql::MySqlPoolOptions;
use std::time::Duration;

pub async fn connect(config: &Config) -> Result<MySqlPool> {
    let url = config.mysql_url()?;
    let pool = MySqlPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&url)
        .await?;
    Ok(pool)
}

pub async fn run_preflight(config: &Config, pool: &MySqlPool) -> Result<()> {
    let vars = fetch_variables(pool).await?;
    let log_bin = vars.get("log_bin").map(String::as_str).unwrap_or("OFF");
    if !matches!(log_bin.to_ascii_uppercase().as_str(), "ON" | "1") {
        bail!("log_bin is {log_bin}; enable binary logging with binlog_format=ROW");
    }
    let format = vars.get("binlog_format").map(String::as_str).unwrap_or("");
    if !format.eq_ignore_ascii_case("ROW") {
        bail!("binlog_format is {format}; ROW is required");
    }
    let image = vars
        .get("binlog_row_image")
        .map(String::as_str)
        .unwrap_or("");
    let expected = match config.row_image {
        crate::config::RowImage::Minimal => "MINIMAL",
        crate::config::RowImage::Full => "FULL",
    };
    if !image.eq_ignore_ascii_case(expected) {
        bail!("binlog_row_image is {image}, config expects {expected}");
    }
    if let Some(server_id) = vars.get("server_id")
        && server_id.parse::<u32>().ok() == Some(config.server_id)
    {
        bail!(
            "server_id {} conflicts with upstream server",
            config.server_id
        );
    }

    let tables = fetch_tables_in_scope(pool, config).await?;
    if tables.is_empty() {
        bail!("no tables selected; check selection config");
    }
    let include_mode = matches!(config.selection, crate::config::Selection::Include { .. });
    for (schema, table) in &tables {
        if let Err(error) = fetch_table_meta(pool, schema, table).await {
            if include_mode {
                return Err(error);
            }
            tracing::warn!(
                target: "rill_cdc::preflight",
                table = %format!("{schema}.{table}"),
                %error,
                "skip table without supported primary key in all mode"
            );
        }
    }
    tracing::info!(
        target: "rill_cdc::preflight",
        source_id = %config.source_id,
        tables = tables.len(),
        "preflight passed"
    );
    Ok(())
}

pub async fn table_metadata(
    pool: &MySqlPool,
    config: &Config,
) -> Result<Vec<(String, String, TableMeta)>> {
    let tables = fetch_tables_in_scope(pool, config).await?;
    let mut out = Vec::new();
    let include_mode = matches!(config.selection, crate::config::Selection::Include { .. });
    for (schema, table) in tables {
        match fetch_table_meta(pool, &schema, &table).await {
            Ok(meta) => out.push((schema, table, meta)),
            Err(error) if !include_mode => {
                tracing::warn!(
                    target: "rill_cdc::metadata",
                    table = %format!("{schema}.{table}"),
                    %error,
                    "skip table without supported primary key"
                );
            }
            Err(error) => return Err(error),
        }
    }
    Ok(out)
}
