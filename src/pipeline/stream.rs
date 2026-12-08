//! binlog 读循环（阻塞线程内运行，由 [`crate::pipeline::run`] 通过 spawn_blocking 驱动）。
//!
//! 循环体维护五份可变状态：位点 state、GTID state、事务缓冲 pending、输出 sink、
//! 当前的 binlog 文件与 GTID。它们需要一起被 DDL/COMMIT/ROWS 各分支修改，
//! 因此这里保持单函数 + 局部宏的写法；拆分函数需要把五份状态全部以 &mut 穿参。

use crate::config::Config;
use crate::ddl::decide::{QueryKind, classify_query, decide_ddl};
use crate::decode::value::decode_name;
use crate::metrics::Metrics;
use crate::model::{
    CdcEvent, ddl_event_id, row_event_id, txn_id_of, value_to_pk_string, version_of,
};
use crate::pipeline::errors::{is_binlog_purged, purged_position_error};
use crate::pipeline::rows::decode_rows;
use crate::pipeline::txn::TxnBuffer;
use crate::pipeline::unhandled::{TAGGED_GTID_LOG_EVENT, Unhandled, classify};
use crate::pipeline::{StreamOutcome, TableKey, commit_gtid};
use crate::sink::JsonlSink;
use crate::state::BinlogState;
use crate::state::save_state;
use anyhow::{Result, bail};
use base64::Engine;
use mysql_canal::TableMeta;

use mysql_replication::config::{Config as ReplicationConfig, RowImageMode};
use mysql_replication::events::EventData;
use mysql_replication::stream::ReplicationStream;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// 建立 binlog 流。
///
/// 连接与订阅拆成两步：连接参数（含 TLS）由 [`crate::source::conn::connect_binlog`]
/// 统一构造，这里只负责把连接交给 `mysql-replication` 的订阅构造器。
fn open_stream<M: mysql_replication::events::BinlogMode>(
    config: &Config,
    subscription: mysql_replication::stream::ReplicationConfig,
) -> Result<ReplicationStream<M>> {
    let conn = crate::source::conn::connect_binlog(config)?;
    ReplicationStream::<M>::from_connection(conn, subscription)
        .map_err(|e| anyhow::Error::new(e).context("open binlog stream"))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_blocking(
    config: Config,
    mut state: BinlogState,
    mut gtid_state: crate::decode::gtid_set::GtidState,
    metas: HashMap<TableKey, TableMeta>,
    // 每表主键列顺序：复合主键的 dedup_key 依赖它，且顺序必须与索引一致。
    pk_columns: HashMap<TableKey, Vec<String>>,
    mut sink: JsonlSink,
    once: bool,
    stop: Arc<AtomicBool>,
    metrics: Arc<Metrics>,
) -> Result<StreamOutcome> {
    let env_name = config.url_env.clone();
    if std::env::var(&env_name).is_err() {
        bail!("environment variable {env_name} is not set");
    }
    let mut replication = ReplicationConfig::new(config.url_env.clone(), config.server_id);
    replication.read_timeout_secs = config.runtime.read_timeout_secs;
    replication.row_image = match config.row_image {
        crate::config::RowImage::Minimal => RowImageMode::Minimal,
        crate::config::RowImage::Full => RowImageMode::Full,
    };

    let mut current_file = state.file.clone();
    let mut current_gtid: Option<String> = gtid_state.last_gtid.clone();
    let mut refresh = None;
    let mut ended = false;
    let base_backoff = config.runtime.reconnect_backoff_ms;
    let max_backoff = config.runtime.reconnect_max_backoff_ms;
    let heartbeat_secs = config.runtime.heartbeat_secs;
    let mut last_heartbeat = std::time::Instant::now();
    // 已告警过的事件类型码。未知事件可能成千上万条，只对每种类型告警一次，
    // 但计数照常累加（指标里能看到总量），避免日志被刷爆却又不失可观测性。
    let mut warned: std::collections::HashSet<u8> = std::collections::HashSet::new();

    macro_rules! save_ckpt {
        () => {{
            save_state(&state, &config.state_file)?;
            metrics.set_checkpoint(&state.file, state.position);
        }};
    }

    macro_rules! run_mode {
        ($mode:ty) => {{
            let mut pending = TxnBuffer::new(&config.runtime);
            let mut backoff = base_backoff;
            'reconnect: loop {
                if stop.load(Ordering::Relaxed) {
                    break 'reconnect;
                }
                let mut subscription = replication
                    .replication_config(&state.file, state.position)
                    .map_err(|e| anyhow::anyhow!("replication position: {e}"))?;
                subscription.non_blocking = once;
                let mut stream = match open_stream::<$mode>(&config, subscription.clone()) {
                    Ok(stream) => stream,
                    Err(e) => {
                        // purge 是致命错误：位点已不存在，重连永远不会成功。
                        // 立即停止并给出重建快照的引导，避免无限退避。
                        if is_binlog_purged(e.as_ref()) {
                            return Err(purged_position_error(
                                &state.file,
                                state.position,
                                e.as_ref(),
                            ));
                        }
                        metrics.inc_reconnect();
                        tracing::warn!(
                            target: "rill_cdc::reconnect",
                            error = %e,
                            file = %state.file,
                            pos = state.position,
                            "connect failed; retrying"
                        );
                        if once {
                            return Err(anyhow::anyhow!("connect binlog stream: {e}"));
                        }
                        std::thread::sleep(Duration::from_millis(backoff));
                        backoff = backoff.saturating_mul(2).min(max_backoff);
                        continue 'reconnect;
                    }
                };
                backoff = base_backoff;
                'events: loop {
                    if stop.load(Ordering::Relaxed) {
                        // 未提交事务按 ROLLBACK 处理，下次从 state 位点续传。
                        pending.clear()?;
                        sink.flush()?;
                        break 'reconnect;
                    }
                    if heartbeat_secs > 0
                        && last_heartbeat.elapsed() >= Duration::from_secs(heartbeat_secs)
                    {
                        tracing::info!(
                            target: "rill_cdc::heartbeat",
                            file = %state.file,
                            pos = state.position,
                            "heartbeat: consumer alive"
                        );
                        last_heartbeat = std::time::Instant::now();
                    }
                    let event = match stream.next_event() {
                        Ok(Some(event)) => event,
                        Ok(None) => {
                            ended = true;
                            break 'reconnect;
                        }
                        Err(e) => {
                            // 运行中位点被 purge：流读会返回 1236，重连同样无法恢复。
                            if is_binlog_purged(&e) {
                                pending.clear()?;
                                return Err(purged_position_error(&state.file, state.position, &e));
                            }
                            metrics.inc_reconnect();
                            tracing::warn!(
                                target: "rill_cdc::reconnect",
                                error = %e,
                                file = %state.file,
                                pos = state.position,
                                "binlog stream interrupted; reconnecting from checkpoint"
                            );
                            pending.clear()?;
                            break 'events;
                        }
                    };
                    let header = event.header;
                    match &event.event {
                        EventData::Gtid(gtid) => {
                            let text = crate::decode::gtid_set::format_gtid(gtid);
                            current_gtid = Some(text.clone());
                            gtid_state.last_gtid = Some(text);
                        }
                        EventData::AnonymousGtid(_) => {
                            // gtid_mode=OFF 时的匿名 GTID 无实际意义，不记录。
                            current_gtid = None;
                        }
                        EventData::Rotate(rotate) => {
                            let next_file = decode_name(&rotate.next_file);
                            if !next_file.is_empty() {
                                current_file = next_file;
                                state.file = current_file.clone();
                                state.position = rotate.position;
                                save_ckpt!();
                            }
                        }
                        EventData::Query(query) => {
                            let sql = String::from_utf8_lossy(&query.query).to_string();
                            let query_schema = decode_name(&query.schema);
                            let schema = if query_schema.is_empty() {
                                config.selection.schemas().first().cloned().unwrap_or_default()
                            } else {
                                query_schema
                            };
                            match classify_query(&sql) {
                                QueryKind::Begin => {
                                    pending.clear()?;
                                    // 事务身份以 BEGIN 为界：GTID 优先，否则用起始位点。
                                    pending.begin(txn_id_of(
                                        current_gtid.as_deref(),
                                        &current_file,
                                        u64::from(header.log_pos),
                                    ));
                                }
                                QueryKind::Commit => {
                                    pending.drain(|e| {
                                        sink.write_event(e, false)?;
                                        metrics.inc_event(&e.op);
                                        Ok(())
                                    })?;
                                    sink.flush()?;
                                    state.file = current_file.clone();
                                    state.position = u64::from(header.log_pos);
                                    save_ckpt!();
                                    commit_gtid(&mut gtid_state, &current_gtid, &config.gtid_file)?;
                                    metrics.set_last_event(i64::from(header.timestamp));
                                    sink.rotate_if_needed()?;
                                }
                                QueryKind::Rollback => {
                                    pending.clear()?;
                                }
                                QueryKind::Ddl(parsed) => {
                                    if !pending.is_empty() {
                                        pending.drain(|e| {
                                            sink.write_event(e, false)?;
                                            metrics.inc_event(&e.op);
                                            Ok(())
                                        })?;
                                        sink.flush()?;
                                    }
                                    let ddl_type = parsed.ddl_type.clone();
                                    let table = parsed.table.clone();
                                    // RENAME TABLE 的旧表：库名未限定时沿用 QueryEvent 的 schema。
                                    let old_table = parsed.old_table.as_ref().map(|(old_schema, old_table)| {
                                        (
                                            old_schema.clone().unwrap_or_else(|| schema.clone()),
                                            old_table.clone(),
                                        )
                                    });
                                    // DDL 里带限定库名时优先采用，否则用 QueryEvent 的 schema。
                                    let ddl_schema = parsed.schema.clone().unwrap_or_else(|| schema.clone());
                                    let decision = decide_ddl(&config, &ddl_schema, &ddl_type, &table, old_table);
                                    if decision.emit_event {
                                        let raw_sql = String::from_utf8(query.query.to_vec());
                                        let mut event = CdcEvent {
                                            event_id: ddl_event_id(
                                                &config.source_id,
                                                &current_file,
                                                u64::from(header.log_pos),
                                                &sql,
                                            ),
                                            // DDL 是追加日志而非状态 upsert，每条都应有唯一键。
                                            // 带上 binlog 位点，避免下游按 dedup_key 去重时把
                                            // 同一库的多条 DDL 压成一条（旧实现是固定常量）。
                                            version: version_of(&current_file, u64::from(header.log_pos)),
                                            dedup_key: format!(
                                                "{}::{}.ddl@{}",
                                                config.source_id, ddl_schema,
                                                version_of(&current_file, u64::from(header.log_pos))
                                            ),
                                            source_id: config.source_id.clone(),
                                            schema: ddl_schema.clone(),
                                            table: table.clone(),
                                            op: "ddl".into(),
                                            phase: "incremental".into(),
                                            binlog_file: current_file.clone(),
                                            binlog_pos: u64::from(header.log_pos),
                                            gtid: current_gtid.clone(),
                                            event_time: CdcEvent::event_time_from_timestamp(header.timestamp),
                                            ddl_type: Some(ddl_type.clone()),
                                            // DDL 在 MySQL 里是隐式单语句事务，自成一组。
                                            txn_id: Some(txn_id_of(
                                                current_gtid.as_deref(),
                                                &current_file,
                                                u64::from(header.log_pos),
                                            )),
                                            txn_seq: Some(0),
                                            txn_size: Some(1),
                                            ..Default::default()
                                        };
                                        match raw_sql {
                                            Ok(sql) => event.raw_sql = Some(sql),
                                            Err(_) => {
                                                event.raw_sql_base64 = Some(
                                                    base64::engine::general_purpose::STANDARD
                                                        .encode(&query.query),
                                                );
                                                event.encoding = Some("base64".into());
                                            }
                                        }
                                        sink.write_event(&event, true)?;
                                        metrics.inc_event("ddl");
                                        metrics.set_last_event(i64::from(header.timestamp));
                                    }
                                    state.file = current_file.clone();
                                    state.position = u64::from(header.log_pos);
                                    save_ckpt!();
                                    commit_gtid(&mut gtid_state, &current_gtid, &config.gtid_file)?;
                                    sink.rotate_if_needed()?;
                                    // 只有白名单内且解析出表名的 DDL 才需要刷新元数据。
                                    // 这里退出 worker，让 run() 在异步侧刷新 state.tables 后重建流；
                                    // 其它 DDL 必须留在事件循环里继续消费，绝不能终止常驻进程。
                                    if decision.refresh.is_some() {
                                        refresh = decision.refresh;
                                        break 'reconnect;
                                    }
                                }
                                QueryKind::Other => {}
                            }
                        }
                        EventData::Xid(_) => {
                            pending.drain(|e| {
                                sink.write_event(e, false)?;
                                metrics.inc_event(&e.op);
                                Ok(())
                            })?;
                            sink.flush()?;
                            state.file = current_file.clone();
                            state.position = u64::from(header.log_pos);
                            save_ckpt!();
                            commit_gtid(&mut gtid_state, &current_gtid, &config.gtid_file)?;
                            metrics.set_last_event(i64::from(header.timestamp));
                            sink.rotate_if_needed()?;
                        }
                        EventData::TableMap(_) => {}
                        EventData::Rows(rows) => {
                            if rows.is_statement_end() {
                                continue;
                            }
                            let table_def = rows
                                .table()
                                .map_err(|e| anyhow::anyhow!("bind TABLE_MAP: {e}"))?;
                            let schema = decode_name(&table_def.schema);
                            let table = decode_name(&table_def.table);
                            if !config.accepts(&schema, &table) {
                                continue;
                            }
                            let table_key = (schema.clone(), table.clone());
                            let Some(meta) = metas.get(&table_key) else {
                                // 元数据缺失：典型原因是该表在快照后被 DDL 改动、刷新失败
                                // （如改成复合主键）或 DDL 未被识别。
                                // 常驻服务绝不能因此退出——否则一条 DDL 就能打挂整个 CDC。
                                // 这里跳过无法解码的行，用指标 + 告警暴露数据缺口，交由运维修复
                                // （重跑 snapshot 或纠正表结构）。include 模式也一视同仁。
                                metrics.inc_skipped_row();
                                tracing::warn!(
                                    target: "rill_cdc::metadata",
                                    schema = %schema,
                                    table = %table,
                                    "skip row event: table metadata missing (data gap); \
                                     re-run snapshot or fix the table schema"
                                );
                                continue;
                            };
                            // 少数场景（如上游过滤掉 BEGIN 所在的库）没有显式 BEGIN：
                            // 以首个行事件的位置兜底开启事务，避免这些事件丢失分组信息。
                            if !pending.has_txn() {
                                pending.begin(txn_id_of(
                                    current_gtid.as_deref(),
                                    &current_file,
                                    u64::from(header.log_pos),
                                ));
                            }
                            let pk = match pk_columns.get(&table_key) {
                                Some(cols) => cols.as_slice(),
                                None => {
                                    tracing::warn!(
                                        target: "rill_cdc::pipeline",
                                        schema = %schema,
                                        table = %table,
                                        "no primary key metadata; skipping rows of this table"
                                    );
                                    continue;
                                }
                            };
                            let mut events = decode_rows::<$mode>(
                                rows.rows().map_err(|e| anyhow::anyhow!("decode rows: {e}"))?,
                                &config,
                                meta,
                                pk,
                                &schema,
                                &table,
                                &current_file,
                                header.timestamp,
                            )?;
                            for (i, event) in events.iter_mut().enumerate() {
                                let pk = value_to_pk_string(event.pk.as_ref().unwrap_or(&Value::Null));
                                event.gtid = current_gtid.clone();
                                event.event_id = row_event_id(
                                    &config.source_id,
                                    "incremental",
                                    &current_file,
                                    u64::from(header.log_pos),
                                    i as u64,
                                    &event.op,
                                    &pk,
                                );
                                event.version = version_of(&current_file, u64::from(header.log_pos));
                                event.binlog_pos = u64::from(header.log_pos);
                                if pending.push(event)? {
                                    metrics.inc_spill();
                                    tracing::warn!(
                                        target: "rill_cdc::big_tx",
                                        file = %current_file,
                                        pos = u64::from(header.log_pos),
                                        "transaction buffer spilled to disk"
                                    );
                                }
                            }
                        }
                        EventData::FormatDescription(_) | EventData::RowsStatementEnd(_) => {}
                        EventData::PreviousGtids(_) | EventData::TaggedPreviousGtids(_) => {}
                        EventData::Heartbeat(_) => {}
                        EventData::TaggedGtid(_) => {
                            // MySQL 8.4+ 的带 tag GTID：本构建不解析 tag，GTID 集合会遗漏
                            // 该事务（file/pos 位点不受影响）。计数 + 告警，不静默丢弃。
                            metrics.inc_unhandled(TAGGED_GTID_LOG_EVENT);
                            if warned.insert(TAGGED_GTID_LOG_EVENT) {
                                tracing::warn!(
                                    target: "rill_cdc::stream",
                                    file = %current_file,
                                    pos = u64::from(header.log_pos),
                                    "tagged GTID is not supported; GTID checkpoint will omit this \
                                     transaction (file/pos checkpoint is unaffected)"
                                );
                            }
                        }
                        EventData::Raw(raw) => match classify(header.event_type) {
                            Unhandled::Ignorable(_) => {}
                            Unhandled::TxnBoundary(name) => {
                                // XA PREPARE 已在 prepare 阶段把事务写入 binlog，它就是事务
                                // 结束标记。这里不刷缓冲的话，这批行事件会一直滞留，直到下一个
                                // BEGIN 被 clear() 清掉 —— 整批静默丢失。
                                pending.drain(|e| {
                                    sink.write_event(e, false)?;
                                    metrics.inc_event(&e.op);
                                    Ok(())
                                })?;
                                sink.flush()?;
                                state.file = current_file.clone();
                                state.position = u64::from(header.log_pos);
                                save_ckpt!();
                                commit_gtid(&mut gtid_state, &current_gtid, &config.gtid_file)?;
                                metrics.set_last_event(i64::from(header.timestamp));
                                sink.rotate_if_needed()?;
                                if warned.insert(header.event_type) {
                                    tracing::warn!(
                                        target: "rill_cdc::stream",
                                        kind = name,
                                        file = %current_file,
                                        pos = u64::from(header.log_pos),
                                        "XA transaction flushed as a transaction boundary; \
                                         XA semantics are not tracked"
                                    );
                                }
                            }
                            Unhandled::Fatal { name, reason } => {
                                // 位点一旦越过这些事件，行变更就永久缺失且无法检测，
                                // 因此立即终止并引导修复源库配置。
                                pending.clear()?;
                                bail!(
                                    "unsupported binlog event `{name}` (type {}) at {}:{}: {reason} \
                                     The CDC worker has stopped instead of skipping events, \
                                     because skipping would create an undetectable data gap.",
                                    header.event_type,
                                    current_file,
                                    header.log_pos
                                );
                            }
                            Unhandled::Unknown => {
                                metrics.inc_unhandled(header.event_type);
                                if warned.insert(header.event_type) {
                                    tracing::warn!(
                                        target: "rill_cdc::stream",
                                        event_type = header.event_type,
                                        file = %current_file,
                                        pos = u64::from(header.log_pos),
                                        payload_len = raw.data.len(),
                                        "unrecognized binlog event skipped; report this event type \
                                         if the affected table seems out of sync"
                                    );
                                }
                            }
                        },
                        // `EventData` 标了 `#[non_exhaustive]`：上游新增变体时走到这里。
                        // 保留告警而不是静默跳过，避免升级 crate 后悄悄丢事件。
                        _ => {
                            metrics.inc_unhandled(header.event_type);
                            if warned.insert(header.event_type) {
                                tracing::warn!(
                                    target: "rill_cdc::stream",
                                    event_type = header.event_type,
                                    file = %current_file,
                                    pos = u64::from(header.log_pos),
                                    "new EventData variant not handled by this build; \
                                     upgrade rill_cdc or verify data completeness"
                                );
                            }
                        }
                    }
                }
                if once {
                    break 'reconnect;
                }
                std::thread::sleep(Duration::from_millis(backoff));
                backoff = backoff.saturating_mul(2).min(max_backoff);
            }
        }};
    }

    match config.row_image {
        crate::config::RowImage::Minimal => run_mode!(mysql_replication::Minimal),
        crate::config::RowImage::Full => run_mode!(mysql_replication::Full),
    }

    Ok(StreamOutcome {
        sink,
        state,
        gtid: gtid_state,
        refresh,
        ended,
    })
}
