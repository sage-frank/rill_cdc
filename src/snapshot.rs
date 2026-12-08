use crate::source::conn::{fetch_master_status};
use crate::source::metadata::{
    fetch_table_meta, fetch_tables_in_scope, json_object_sql, primary_key_name, quote_ident,
};
use crate::state::{
    BootstrapState, load_bootstrap, load_state, new_state, save_bootstrap, save_state,
};
use crate::config::Config;
use crate::model::{
    CdcEvent, row_dedup_key, snapshot_event_id, value_to_pk_string, version_of,
};
use crate::sink::JsonlSink;
use anyhow::{Context, Result};
use mysql_canal::TableMeta;
use sqlx::{Connection, MySqlConnection, Row};
use uuid::Uuid;

pub async fn run_snapshot(config: &Config, sink: &mut JsonlSink) -> Result<()> {
    let url = config.mysql_url()?;
    let mut conn = MySqlConnection::connect(&url).await?;

    sqlx::raw_sql("FLUSH TABLES WITH READ LOCK")
        .execute(&mut conn)
        .await
        .context("acquire global read lock")?;
    // 一旦拿到全局读锁，后续任一步失败都必须先解锁，否则会把源库写入一直锁住
    // 直到连接被丢弃（fetch 若卡在长超时上，影响尤其严重）。
    if let Err(error) = sqlx::raw_sql("START TRANSACTION WITH CONSISTENT SNAPSHOT")
        .execute(&mut conn)
        .await
    {
        let _ = sqlx::raw_sql("UNLOCK TABLES").execute(&mut conn).await;
        return Err::<(), _>(error).context("start consistent snapshot");
    }
    let status = fetch_master_status(&mut conn).await;
    // 无论取水位成功与否，立即释放全局读锁。
    let unlock = sqlx::raw_sql("UNLOCK TABLES").execute(&mut conn).await;
    let (watermark_file, watermark_pos) = status.context("read master status under lock")?;
    unlock.context("release global read lock")?;

    let tables = fetch_tables_in_scope(&mut conn, config).await?;
    let mut bootstrap = match load_bootstrap(&config.bootstrap_file)? {
        Some(state) if state.source_id == config.source_id => state,
        _ => BootstrapState {
            source_id: config.source_id.clone(),
            snapshot_id: Uuid::new_v4().to_string(),
            watermark_file: watermark_file.clone(),
            watermark_pos,
            tables: Vec::new(),
        },
    };
    bootstrap.watermark_file = watermark_file.clone();
    bootstrap.watermark_pos = watermark_pos;
    bootstrap.tables = tables
        .iter()
        .map(|(schema, table)| format!("{schema}.{table}"))
        .collect();
    save_bootstrap(&bootstrap, &config.bootstrap_file)?;

    let mut all_meta: Vec<TableMeta> = Vec::new();
    for (schema, table) in tables {
        let meta = match fetch_table_meta(&mut conn, &schema, &table).await {
            Ok(meta) => meta,
            Err(error)
                if !matches!(
                    config.selection,
                    crate::config::Selection::Include { .. }
                ) =>
            {
                tracing::warn!(
                    target: "rill_cdc::snapshot",
                    table = %format!("{schema}.{table}"),
                    %error,
                    "skip table without supported primary key"
                );
                continue;
            }
            Err(error) => return Err(error),
        };
        let pk_name = primary_key_name(&meta).to_string();
        let json_sql = json_object_sql(&meta)?;
        let table_ref = format!("{}.{}", quote_ident(&schema)?, quote_ident(&table)?);
        let pk_ref = quote_ident(&pk_name)?;
        let mut last_pk: Option<String> = None;

        loop {
            let (sql, bound_pk) = match &last_pk {
                None => (
                    format!("SELECT {json_sql} AS row_json FROM {table_ref} ORDER BY {pk_ref} LIMIT ?"),
                    None,
                ),
                Some(pk) => (
                    format!(
                        "SELECT {json_sql} AS row_json FROM {table_ref} WHERE {pk_ref} > ? ORDER BY {pk_ref} LIMIT ?"
                    ),
                    Some(pk.clone()),
                ),
            };
            let mut query = sqlx::query(&sql);
            if let Some(pk) = bound_pk {
                query = query.bind(pk);
            }
            query = query.bind(1000i64);
            let rows = query
                .fetch_all(&mut conn)
                .await
                .with_context(|| format!("snapshot page for {schema}.{table}"))?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                let value: serde_json::Value = row.try_get("row_json")?;
                let pk_value = crate::model::object_get(&value, &pk_name)
                    .cloned()
                    .unwrap_or(serde_json::Value::Null);
                let pk_string = value_to_pk_string(&pk_value);
                let event = CdcEvent {
                    event_id: snapshot_event_id(
                        &config.source_id,
                        &bootstrap.snapshot_id,
                        &schema,
                        &table,
                        &pk_string,
                    ),
                    dedup_key: row_dedup_key(&config.source_id, &schema, &table, &pk_string),
                    version: version_of(&watermark_file, watermark_pos),
                    source_id: config.source_id.clone(),
                    schema: schema.clone(),
                    table: Some(table.clone()),
                    op: "snapshot".into(),
                    phase: "snapshot".into(),
                    binlog_file: watermark_file.clone(),
                    binlog_pos: watermark_pos,
                    event_time: CdcEvent::event_time_now(),
                    pk: Some(pk_value.clone()),
                    after: Some(value),
                    ..Default::default()
                };
                sink.write_event(&event, false)?;
                last_pk = Some(pk_string);
            }
            sink.flush()?;
        }
        all_meta.push(meta);
    }

    let mut state = match load_state(&config.state_file)? {
        Some(mut state) => {
            state.file = watermark_file.clone();
            state.position = watermark_pos;
            state.tables = all_meta.clone();
            state
        }
        None => new_state(config, &watermark_file, watermark_pos, all_meta.clone()),
    };
    if state.source_id != config.source_id {
        state.source_id = config.source_id.clone();
    }
    save_state(&state, &config.state_file)?;
    sink.flush()?;

    sqlx::raw_sql("COMMIT")
        .execute(&mut conn)
        .await
        .context("commit snapshot transaction")?;
    tracing::info!(
        target: "rill_cdc::snapshot",
        file = %watermark_file,
        pos = watermark_pos,
        "snapshot completed"
    );
    Ok(())
}
