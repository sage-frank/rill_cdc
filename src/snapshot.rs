use crate::config::{Config, Selection};
use crate::model::{CdcEvent, row_dedup_key, snapshot_event_id, value_to_pk_string, version_of};
use crate::sink::JsonlSink;
use crate::source::conn::fetch_master_status;
use crate::source::metadata::{
    fetch_primary_key_columns, fetch_table_meta, fetch_tables_in_scope, json_object_sql,
    quote_ident,
};
use crate::state::{
    BootstrapState, TableProgress, load_bootstrap, load_state, new_state, save_bootstrap,
    save_state, split_table_key,
};
use anyhow::{Context, Result};
use mysql_canal::TableMeta;
use sqlx::{Connection, MySqlConnection, Row};
use std::time::{Duration, Instant};
use uuid::Uuid;

/// 进度落盘节流：每导出这么多页强制保存一次，避免每 1000 行就 fsync 一次。
const PROGRESS_SAVE_PAGES: u32 = 5;
/// 与页数无关的时间兜底：小表批量多但慢时也要有进度。
const PROGRESS_SAVE_INTERVAL: Duration = Duration::from_secs(5);
/// keyset 分页大小。
const PAGE_SIZE: i64 = 1000;

pub async fn run_snapshot(config: &Config, sink: &mut JsonlSink, restart: bool) -> Result<()> {
    let options = crate::source::conn::connect_options(config)?;
    let mut conn = MySqlConnection::connect_with(&options)
        .await
        .with_context(|| format!("connect to MySQL (tls.mode = {:?})", config.tls.mode))?;

    // 一致性视图：拿到全局读锁后开启快照事务并取水位，随即释放锁。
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
    let (view_file, view_pos) = status.context("read master status under lock")?;
    unlock.context("release global read lock")?;

    let existing = load_bootstrap(&config.bootstrap_file)?;
    let mut bootstrap = match existing {
        Some(state)
            if !restart
                && state.source_id == config.source_id
                && !state.tables.is_empty()
                && !state.is_complete() =>
        {
            // 续传的前提是原水位仍能衔接增量：若那之后的 binlog 已被 purge，
            // 续出来的存量与后续增量之间会有缺口，只能重来。
            if watermark_available(&mut conn, &state.watermark_file, state.watermark_pos).await? {
                let done = state.progress.values().filter(|p| p.done).count();
                tracing::info!(
                    target: "rill_cdc::snapshot",
                    snapshot_id = %state.snapshot_id,
                    tables_done = done,
                    tables_total = state.tables.len(),
                    watermark = %format!("{}:{}", state.watermark_file, state.watermark_pos),
                    current_view = %format!("{view_file}:{view_pos}"),
                    "resuming unfinished snapshot; rows exported before the interruption will be \
                     re-emitted for the incomplete tables and deduplicated downstream"
                );
                state
            } else {
                tracing::warn!(
                    target: "rill_cdc::snapshot",
                    watermark = %format!("{}:{}", state.watermark_file, state.watermark_pos),
                    "previous snapshot watermark is no longer in the binlog index; \
                     restarting the snapshot from scratch"
                );
                new_bootstrap(config, &mut conn, &view_file, view_pos).await?
            }
        }
        _ => new_bootstrap(config, &mut conn, &view_file, view_pos).await?,
    };
    save_bootstrap(&bootstrap, &config.bootstrap_file)?;

    let mut all_meta: Vec<TableMeta> = Vec::new();
    let mut pages_since_save: u32 = 0;
    let mut last_save = Instant::now();
    let include_mode = matches!(config.selection, Selection::Include { .. });

    // 遍历 bootstrap 里的表清单而不是重新查询：续传期间源库新增的表不属于当前快照视图，
    // 混进来会让「快照 + 增量」的边界说不清，要纳入新表应当 --restart-snapshot。
    for key in bootstrap.tables.clone() {
        let Some((schema, table)) = split_table_key(&key) else {
            tracing::warn!(target: "rill_cdc::snapshot", entry = %key, "malformed table entry, skipped");
            continue;
        };
        let mut progress = bootstrap.progress_of(&key);

        let meta = match fetch_table_meta(&mut conn, &schema, &table).await {
            Ok(meta) => meta,
            Err(error) => {
                // 续传时表可能已被删除或改了主键，跳过而不是让整个快照无法完成。
                if progress.done || !include_mode {
                    tracing::warn!(
                        target: "rill_cdc::snapshot",
                        table = %key,
                        %error,
                        "table is not exportable; marked as done and skipped"
                    );
                    progress.done = true;
                    bootstrap.progress.insert(key.clone(), progress);
                    save_bootstrap(&bootstrap, &config.bootstrap_file)?;
                    continue;
                }
                return Err(error);
            }
        };

        if progress.done {
            all_meta.push(meta);
            continue;
        }

        // 主键列顺序取决于索引定义：复合主键的 keyset 比较必须按这个顺序，
        // 否则 MySQL 无法把元组比较映射到索引上，每页都会退化成全表扫描。
        let pk_names = fetch_primary_key_columns(&mut conn, &schema, &table).await?;
        let json_sql = json_object_sql(&meta)?;
        let table_ref = format!("{}.{}", quote_ident(&schema)?, quote_ident(&table)?);
        let pk_cols_sql = pk_names
            .iter()
            .map(|name| quote_ident(name))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let mut last_pk = progress.last_pk.clone();
        let mut rows_done = progress.rows;
        // 游标按 pk_names 顺序存成 JSON 数组；旧版单值游标按单列处理。
        let mut cursor = match last_pk.as_deref() {
            Some(raw) => Some(parse_cursor(raw)?),
            None => None,
        };
        if let Some(values) = &cursor {
            tracing::info!(
                target: "rill_cdc::snapshot",
                table = %key,
                rows = rows_done,
                after_pk = %values.join(","),
                "resuming table from saved cursor"
            );
        }

        loop {
            // 单列时退化成 `c > ?`，多列时用行构造器 `(a,b) > (?,?)`——两者都能走索引。
            let (sql, bound) = match &cursor {
                None => (
                    format!(
                        "SELECT {json_sql} AS row_json FROM {table_ref} \
                         ORDER BY {pk_cols_sql} LIMIT ?"
                    ),
                    Vec::new(),
                ),
                Some(values) => (
                    format!(
                        "SELECT {json_sql} AS row_json FROM {table_ref} \
                         WHERE ({pk_cols_sql}) > ({placeholders}) \
                         ORDER BY {pk_cols_sql} LIMIT ?",
                        placeholders = vec!["?"; values.len()].join(", ")
                    ),
                    values.clone(),
                ),
            };
            let mut query = sqlx::query(&sql);
            for value in bound {
                query = query.bind(value);
            }
            query = query.bind(PAGE_SIZE);
            let rows = query
                .fetch_all(&mut conn)
                .await
                .with_context(|| format!("snapshot page for {schema}.{table}"))?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                let value: serde_json::Value = row.try_get("row_json")?;
                let mut pk_object = serde_json::Map::with_capacity(pk_names.len());
                let mut cursor_values = Vec::with_capacity(pk_names.len());
                for name in &pk_names {
                    let part = crate::model::object_get(&value, name)
                        .cloned()
                        .with_context(|| {
                            format!("snapshot row of {key} is missing primary key column `{name}`")
                        })?;
                    cursor_values.push(cursor_to_string(&part));
                    pk_object.insert(name.clone(), part);
                }
                let pk_value = serde_json::Value::Object(pk_object);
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
                    version: version_of(&bootstrap.watermark_file, bootstrap.watermark_pos),
                    source_id: config.source_id.clone(),
                    schema: schema.clone(),
                    table: Some(table.clone()),
                    op: "snapshot".into(),
                    phase: "snapshot".into(),
                    binlog_file: bootstrap.watermark_file.clone(),
                    binlog_pos: bootstrap.watermark_pos,
                    event_time: CdcEvent::event_time_now(),
                    pk: Some(pk_value.clone()),
                    after: Some(value),
                    ..Default::default()
                };
                sink.write_event(&event, false)?;
                last_pk = Some(serde_json::to_string(&cursor_values)?);
                cursor = Some(cursor_values);
                rows_done += 1;
            }

            // 先落事件再落进度：顺序反了会在崩溃后漏掉「已记录但未写出」的行。
            progress = TableProgress {
                last_pk: last_pk.clone(),
                rows: rows_done,
                done: false,
            };
            bootstrap.progress.insert(key.clone(), progress.clone());
            pages_since_save += 1;
            if pages_since_save >= PROGRESS_SAVE_PAGES
                || last_save.elapsed() >= PROGRESS_SAVE_INTERVAL
            {
                sink.flush()?;
                save_bootstrap(&bootstrap, &config.bootstrap_file)?;
                pages_since_save = 0;
                last_save = Instant::now();
            }
        }

        progress.done = true;
        bootstrap.progress.insert(key.clone(), progress);
        sink.flush()?;
        save_bootstrap(&bootstrap, &config.bootstrap_file)?;
        all_meta.push(meta);
        tracing::info!(
            target: "rill_cdc::snapshot",
            table = %key,
            rows = rows_done,
            "table snapshot finished"
        );
    }

    // 位点必须用 bootstrap 里的 watermark，而不是本次视图的位点：
    // 续传时视图比 watermark 新，若从视图位点开始增量，完成较早的那些表
    // 在两次位点之间的变更就再也没有事件可以补上。
    let mut state = match load_state(&config.state_file)? {
        Some(mut state) => {
            state.file = bootstrap.watermark_file.clone();
            state.position = bootstrap.watermark_pos;
            state.tables = all_meta.clone();
            state
        }
        None => new_state(
            config,
            &bootstrap.watermark_file,
            bootstrap.watermark_pos,
            all_meta.clone(),
        ),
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
        snapshot_id = %bootstrap.snapshot_id,
        file = %bootstrap.watermark_file,
        pos = bootstrap.watermark_pos,
        tables = all_meta.len(),
        "snapshot completed"
    );
    Ok(())
}

/// 新建一次快照：新 snapshot_id、新水位、按当前表清单重置进度。
async fn new_bootstrap(
    config: &Config,
    conn: &mut MySqlConnection,
    view_file: &str,
    view_pos: u64,
) -> Result<BootstrapState> {
    let tables = fetch_tables_in_scope(conn, config).await?;
    Ok(BootstrapState {
        source_id: config.source_id.clone(),
        snapshot_id: Uuid::new_v4().to_string(),
        watermark_file: view_file.to_string(),
        watermark_pos: view_pos,
        tables: tables
            .iter()
            .map(|(schema, table)| format!("{schema}.{table}"))
            .collect(),
        progress: Default::default(),
    })
}

/// 原水位是否仍能被增量衔接：文件在 `SHOW BINARY LOGS` 里且位点未越过文件末尾。
async fn watermark_available(conn: &mut MySqlConnection, file: &str, pos: u64) -> Result<bool> {
    let logs = crate::source::conn::fetch_binary_logs(conn).await?;
    Ok(crate::state::check_position(&logs, file, pos).is_ok())
}

/// 游标按主键列顺序存成 JSON 字符串数组；兼容旧版的裸标量游标。
fn parse_cursor(raw: &str) -> Result<Vec<String>> {
    match serde_json::from_str::<serde_json::Value>(raw) {
        Ok(serde_json::Value::Array(items)) => Ok(items.iter().map(cursor_to_string).collect()),
        _ => Ok(vec![raw.to_string()]),
    }
}

/// 游标里统一用字符串保存：MySQL 会按列类型隐式转换常量，索引依然可用。
fn cursor_to_string(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}
