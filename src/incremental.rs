use crate::checkpoint::save_state;
use crate::config::Config;
use crate::metrics::Metrics;
use crate::model::{
    CdcEvent, ddl_event_id, row_dedup_key, row_event_id, value_to_pk_string, version_of,
};
use crate::sink::JsonlSink;
use crate::txn_buffer::TxnBuffer;
use anyhow::{Context, Result, bail};
use base64::Engine;
use mysql_canal::engine::checkpoint::State;
use mysql_canal::TableMeta;
use mysql_replication::config::{Config as ReplicationConfig, RowImageMode};
use mysql_replication::events::{
    CompleteImage, EventData, Field, RowOperation, RowValue, Rows, SparseImage,
};
use mysql_replication::stream::ReplicationStream;
use mysql_replication::BinlogMode;

/// MySQL `ER_MASTER_FATAL_ERROR_READING_BINLOG` (1236)：请求的 binlog 位点已被清理，
/// 或文件不在索引中。这是不可通过重连恢复的致命错误，必须提示重建快照。
const ER_MASTER_FATAL_ERROR_READING_BINLOG: u16 = 1236;

/// 从任意错误链中提取 MySQL server 错误码。
/// mysql-replication 把底层 `mysql::Error::MySqlError` 透传在 `Error::Mysql` 里；
/// 同时兼容 sqlx 风格的 server error，避免遗漏不同来源的 1236。
fn mysql_server_code(error: &(dyn std::error::Error + 'static)) -> Option<u16> {
    fn walk(err: &(dyn std::error::Error + 'static), depth: u32) -> Option<u16> {
        if depth > 16 {
            return None;
        }
        if let Some(mysql_err) = err.downcast_ref::<mysql::Error>() {
            if let mysql::Error::MySqlError(server) = mysql_err {
                return Some(server.code);
            }
        }
        err.source().and_then(|src| walk(src, depth + 1))
    }
    walk(error, 0)
}

/// 判断错误是否表示「请求的 binlog 位点已失效」（purge / 文件不在索引中）。
fn is_binlog_purged(error: &(dyn std::error::Error + 'static)) -> bool {
    mysql_server_code(error) == Some(ER_MASTER_FATAL_ERROR_READING_BINLOG)
        || error.to_string().contains("Could not find first log file name")
        || error.to_string().contains("binlog has been purged")
}

/// 生成 binlog purge 的致命错误，附带明确的恢复引导。
fn purged_position_error(file: &str, pos: u64, cause: &(dyn std::error::Error + 'static)) -> anyhow::Error {
    anyhow::anyhow!(
        "checkpoint binlog {file}:{pos} is no longer available (purged or rotated): {cause}. \
         The CDC worker has stopped to avoid an infinite reconnect loop. \
         Re-run `rillcdc snapshot` to rebuild from a full snapshot, \
         or pass `--from-pos <file>:<pos>` with a known valid position."
    )
}
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

pub type TableKey = (String, String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshRequest {
    pub schema: String,
    pub table: String,
    pub ddl_type: String,
    /// RENAME TABLE 的旧表（库名, 表名），刷新时一并从元数据中移除。
    pub old_table: Option<(String, String)>,
}

pub struct StreamOutcome {
    pub sink: JsonlSink,
    pub state: State,
    pub gtid: crate::gtid::GtidState,
    pub refresh: Option<RefreshRequest>,
    pub ended: bool,
}

trait ImageExt {
    fn fields_json(&self, meta: &TableMeta) -> Result<BTreeMap<String, Value>>;
}

impl<'a> ImageExt for SparseImage<'a> {
    fn fields_json(&self, meta: &TableMeta) -> Result<BTreeMap<String, Value>> {
        collect_fields(self.fields(), meta)
    }
}

impl<'a> ImageExt for CompleteImage<'a> {
    fn fields_json(&self, meta: &TableMeta) -> Result<BTreeMap<String, Value>> {
        collect_fields(self.fields(), meta)
    }
}

fn collect_fields<'m, 'e>(
    fields: impl Iterator<Item = mysql_replication::Result<Field<'m, 'e>>>,
    meta: &TableMeta,
) -> Result<BTreeMap<String, Value>> {
    let mut map = BTreeMap::new();
    for field in fields {
        let field = field?;
        let index = usize::from(field.column.index);
        let name = field
            .column
            .name
            .as_ref()
            .map(|s| s.to_string())
            .or_else(|| meta.columns.get(index).map(|c| c.name.clone()))
            .unwrap_or_else(|| format!("col_{index}"));
        let unsigned = field.column.unsigned.unwrap_or(false);
        let wire = field.column.definition.wire_type();
        let metadata = field.column.definition.metadata();
        // enum/set 的取值定义（如 enum('a','b')）来自列的 column_type，用于把下标还原成标签。
        let column_type = meta
            .columns
            .get(index)
            .map(|c| c.column_type.as_str())
            .unwrap_or("");
        map.insert(
            name,
            row_value_json(field.value, unsigned, wire, metadata, column_type),
        );
    }
    Ok(map)
}

fn row_value_json(
    value: RowValue<'_>,
    unsigned: bool,
    wire: mysql_replication::events::ColumnType,
    metadata: &[u8],
    column_type: &str,
) -> Value {
    match value {
        RowValue::Null => Value::Null,
        RowValue::Integer(v) => {
            if unsigned {
                Value::from(v.unsigned())
            } else {
                Value::from(v.signed())
            }
        }
        RowValue::Float(v) => Value::from(v),
        RowValue::Double(v) => Value::from(v),
        RowValue::Decimal(v) => Value::String(v.to_string()),
        RowValue::Bytes(bytes) => {
            if is_binary_column(column_type) {
                // 二进制列固定输出 base64，避免"能按 UTF-8 解码就当字符串"导致的非确定性
                // （例如 0x00 会被误当成字符串、0xFF 才走 base64）。
                Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
            } else {
                // 文本列固定输出字符串；极端情况下非法 UTF-8 用有损替换，保证类型恒定。
                Value::String(String::from_utf8_lossy(bytes).into_owned())
            }
        }
        RowValue::Bit(v) => Value::from(v),
        // ENUM 在 binlog 里是 1-based 下标；还原为标签以与 snapshot（JSON_OBJECT）保持一致。
        RowValue::Enum(v) => match parse_enum_values(column_type) {
            Some(values) if v >= 1 && usize::from(v) <= values.len() => {
                Value::String(values[usize::from(v) - 1].clone())
            }
            _ => Value::from(v),
        },
        // SET 在 binlog 里是位掩码；还原为逗号分隔标签（与 snapshot 一致）。
        RowValue::Set(v) => match parse_enum_values(column_type) {
            Some(values) => {
                let picked: Vec<String> = values
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| v & (1u64 << i) != 0)
                    .map(|(_, label)| label.clone())
                    .collect();
                Value::String(picked.join(","))
            }
            None => Value::from(v),
        },
        RowValue::Year(v) => Value::from(v),
        RowValue::Encoded(bytes) => {
            if let Some(text) = crate::temporal::decode_temporal(wire, metadata, bytes) {
                Value::String(text)
            } else {
                Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
            }
        }
        _ => Value::Null,
    }
}

/// 列是否属于二进制类型（BLOB 家族 / BINARY / VARBINARY）。二进制列输出 base64。
fn is_binary_column(column_type: &str) -> bool {
    let ct = column_type.trim().to_ascii_lowercase();
    const PREFIXES: [&str; 6] = [
        "blob",
        "tinyblob",
        "mediumblob",
        "longblob",
        "binary",
        "varbinary",
    ];
    PREFIXES.iter().any(|p| ct.starts_with(p))
}

/// 从 column_type 解析 enum/set 的取值列表，例如 `enum('a','b','c')` -> ["a","b","c"]。
/// 处理单引号内的转义（`''` 表示一个单引号）。非 enum/set 返回 None。
fn parse_enum_values(column_type: &str) -> Option<Vec<String>> {
    let ct = column_type.trim();
    let lower = ct.to_ascii_lowercase();
    if !(lower.starts_with("enum(") || lower.starts_with("set(")) {
        return None;
    }
    let open = ct.find('(')?;
    let close = ct.rfind(')')?;
    if close <= open {
        return None;
    }
    let inner = &ct[open + 1..close];
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quote = false;
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if in_quote {
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    cur.push('\'');
                    chars.next();
                } else {
                    in_quote = false;
                }
            } else {
                cur.push(c);
            }
        } else if c == '\'' {
            in_quote = true;
        } else if c == ',' {
            out.push(std::mem::take(&mut cur));
        }
    }
    out.push(cur);
    Some(out)
}

fn decode_name(bytes: &[u8]) -> String {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end]).into_owned()
}

fn changed_columns(before: &BTreeMap<String, Value>, after: &BTreeMap<String, Value>) -> Vec<String> {
    after
        .keys()
        .filter(|k| before.get(*k) != after.get(*k))
        .cloned()
        .collect()
}

fn decode_rows<M>(
    rows: Rows<'_, M>,
    config: &Config,
    meta: &TableMeta,
    schema: &str,
    table: &str,
    file: &str,
    timestamp: u32,
) -> Result<Vec<CdcEvent>>
where
    M: BinlogMode,
    for<'a> M::Image<'a>: ImageExt,
{
    let pk_name = crate::schema::primary_key_name(meta);
    let mut events = Vec::new();
    for row in rows {
        let row = row?;
        let (op, before_map, after_map) = match row.operation {
            RowOperation::Insert { after } => {
                ("insert", BTreeMap::new(), after.fields_json(meta)?)
            }
            RowOperation::Update { before, after } => {
                ("update", before.fields_json(meta)?, after.fields_json(meta)?)
            }
            RowOperation::Delete { before } => {
                let before_map = before.fields_json(meta)?;
                ("delete", before_map.clone(), before_map)
            }
        };
        let pk_value = after_map
            .get(pk_name)
            .or_else(|| before_map.get(pk_name))
            .cloned()
            .unwrap_or(Value::Null);
        let pk_string = value_to_pk_string(&pk_value);
        let changed = if op == "delete" {
            before_map.keys().cloned().collect()
        } else {
            changed_columns(&before_map, &after_map)
        };
        events.push(CdcEvent {
            event_id: String::new(),
            dedup_key: row_dedup_key(&config.source_id, schema, table, &pk_string),
            version: String::new(),
            source_id: config.source_id.clone(),
            schema: schema.into(),
            table: Some(table.into()),
            op: op.into(),
            phase: "incremental".into(),
            binlog_file: file.into(),
            binlog_pos: 0,
            event_time: CdcEvent::event_time_from_timestamp(timestamp),
            pk: Some(pk_value),
            changed: Some(changed),
            before: if op == "insert" {
                None
            } else {
                Some(serde_json::to_value(&before_map)?)
            },
            after: if op == "delete" {
                None
            } else {
                Some(serde_json::to_value(&after_map)?)
            },
            ..Default::default()
        });
    }
    Ok(events)
}

#[derive(Debug, PartialEq, Eq)]
enum QueryKind {
    Begin,
    Commit,
    Rollback,
    Ddl(crate::ddl::DdlParse),
    Other,
}

fn classify_query(sql: &str) -> QueryKind {
    let cleaned = crate::ddl::strip_comments(sql);
    let upper = cleaned.trim_start().to_ascii_uppercase();
    if upper.starts_with("BEGIN") || upper.starts_with("START TRANSACTION") {
        return QueryKind::Begin;
    }
    if upper.starts_with("COMMIT") {
        return QueryKind::Commit;
    }
    if upper.starts_with("ROLLBACK") {
        return QueryKind::Rollback;
    }
    if let Some(parsed) = crate::ddl::parse_ddl(sql) {
        return QueryKind::Ddl(parsed);
    }
    QueryKind::Other
}

/// DDL 处理决策：是否输出 raw SQL 事件，以及是否需要重建 worker 刷新元数据。
///
/// 关键不变量：只有「表在同步范围内且成功解析出表名」才需要刷新元数据。
/// 非白名单表的 DDL、或表名解析失败的 DDL，必须继续消费后续事件——
/// 否则一条无关 DDL 就会让常驻进程静默退出（退出码 0，且无 error 日志）。
#[derive(Debug, PartialEq, Eq)]
struct DdlDecision {
    emit_event: bool,
    refresh: Option<RefreshRequest>,
}

fn decide_ddl(
    config: &Config,
    ddl_schema: &str,
    ddl_type: &str,
    table: &Option<String>,
    old_table: Option<(String, String)>,
) -> DdlDecision {
    // 表名解析失败时保守输出 raw SQL，但无需（也无法）刷新具体表的元数据。
    let emit_event = table.is_none() || config.accepts(ddl_schema, table.as_deref().unwrap_or(""));
    let refresh = if emit_event {
        table.as_ref().map(|table| RefreshRequest {
            schema: ddl_schema.to_string(),
            table: table.clone(),
            ddl_type: ddl_type.to_string(),
            old_table,
        })
    } else {
        None
    };
    DdlDecision { emit_event, refresh }
}

fn commit_gtid(
    gtid_state: &mut crate::gtid::GtidState,
    current_gtid: &Option<String>,
    gtid_file: &str,
) -> Result<()> {
    if let Some(gtid) = current_gtid {
        if let Some((uuid, gno)) = gtid.rsplit_once(':') {
            if let Ok(gno) = gno.parse::<i64>() {
                gtid_state.executed_set =
                    crate::gtid::append_gtid(&gtid_state.executed_set, uuid, gno);
                gtid_state.last_gtid = Some(gtid.clone());
                crate::gtid::save_gtid_state(gtid_state, gtid_file)?;
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_blocking(
    config: Config,
    mut state: State,
    mut gtid_state: crate::gtid::GtidState,
    metas: HashMap<TableKey, TableMeta>,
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
    let connection = replication
        .connection_config()
        .map_err(|e| anyhow::anyhow!("replication config: {e}"))?;

    let mut current_file = state.file.clone();
    let mut current_gtid: Option<String> = gtid_state.last_gtid.clone();
    let mut refresh = None;
    let mut ended = false;
    let base_backoff = config.runtime.reconnect_backoff_ms;
    let max_backoff = config.runtime.reconnect_max_backoff_ms;
    let heartbeat_secs = config.runtime.heartbeat_secs;
    let mut last_heartbeat = std::time::Instant::now();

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
                let mut stream = match ReplicationStream::<$mode>::connect(
                    &connection,
                    subscription.clone(),
                ) {
                    Ok(stream) => stream,
                    Err(e) => {
                        // purge 是致命错误：位点已不存在，重连永远不会成功。
                        // 立即停止并给出重建快照的引导，避免无限退避。
                        if is_binlog_purged(&e) {
                            return Err(purged_position_error(&state.file, state.position, &e));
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
                            let text = crate::gtid::format_gtid(gtid);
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
                            let Some(meta) = metas.get(&(schema.clone(), table.clone())) else {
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
                            let mut events = decode_rows::<$mode>(
                                rows.rows().map_err(|e| anyhow::anyhow!("decode rows: {e}"))?,
                                &config,
                                meta,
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
                        _ => {}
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

pub async fn run(
    config: &Config,
    state: State,
    gtid_state: crate::gtid::GtidState,
    mut sink: JsonlSink,
    pool: &sqlx::mysql::MySqlPool,
    once: bool,
    stop: Arc<AtomicBool>,
    metrics: Arc<Metrics>,
) -> Result<()> {
    let mut state = state;
    let mut gtid_state = gtid_state;
    let mut refresh: Option<RefreshRequest>;
    loop {
        let metas: HashMap<TableKey, TableMeta> = state
            .tables
            .iter()
            .map(|t| ((t.schema.clone(), t.table.clone()), t.clone()))
            .collect();
        let run_config = config.clone();
        let run_state = state.clone();
        let run_gtid = gtid_state.clone();
        let run_stop = Arc::clone(&stop);
        let run_metrics = Arc::clone(&metrics);
        let outcome = tokio::task::spawn_blocking(move || {
            run_blocking(run_config, run_state, run_gtid, metas, sink, once, run_stop, run_metrics)
        })
        .await
        .context("binlog worker task failed")??;
        sink = outcome.sink;
        state = outcome.state;
        gtid_state = outcome.gtid;
        refresh = outcome.refresh;
        if let Some(req) = refresh.take() {
            // 先移除旧元数据：即使刷新失败也不能让旧 schema 继续错误解码新行。
            state.tables.retain(|t| !(t.schema == req.schema && t.table == req.table));
            // RENAME TABLE：旧表已不存在，一并移除其元数据，避免残留导致错乱。
            if let Some((old_schema, old_table)) = &req.old_table {
                state
                    .tables
                    .retain(|t| !(t.schema == *old_schema && t.table == *old_table));
            }
            if req.ddl_type != "drop_table" {
                match crate::schema::fetch_table_meta(pool, &req.schema, &req.table).await {
                    Ok(meta) => state.tables.push(meta),
                    Err(error) => {
                        // 典型场景：include 模式下新建的表没有单列主键，无法生成稳定 dedup_key。
                        // 只警告并跳过该表，绝不能终止常驻进程（否则一条 DDL 就能打挂 CDC）。
                        tracing::warn!(
                            target: "rill_cdc::ddl",
                            schema = %req.schema,
                            table = %req.table,
                            ddl_type = %req.ddl_type,
                            %error,
                            "metadata refresh failed after DDL; table will not be decoded until it is fixed"
                        );
                    }
                }
            }
            save_state(&state, &config.state_file)?;
            tracing::info!(
                target: "rill_cdc::ddl",
                schema = %req.schema,
                table = %req.table,
                ddl_type = %req.ddl_type,
                "metadata refresh completed after DDL"
            );
            continue;
        }
        if outcome.ended || stop.load(Ordering::Relaxed) {
            break;
        }
        // worker 正常返回但既无刷新请求、也未结束/停止，属于非预期路径。
        // 明确记录，避免再次出现"进程静默退出却无从排查"。
        tracing::warn!(
            target: "rill_cdc::worker",
            "worker exited without refresh/end/stop; stopping consumer"
        );
        break;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_purged_binlog_error_by_server_code() {
        let server_err = mysql::Error::MySqlError(mysql::MySqlError {
            state: "HY000".into(),
            message: "Could not find first log file name in binary log index file".into(),
            code: ER_MASTER_FATAL_ERROR_READING_BINLOG,
        });
        assert_eq!(mysql_server_code(&server_err), Some(1236));
        assert!(is_binlog_purged(&server_err));
    }

    #[test]
    fn detects_purged_binlog_error_by_message() {
        // 某些连接层错误没有 server code，但消息里会带 MySQL 的原文提示。
        let io_err = std::io::Error::new(
            std::io::ErrorKind::Other,
            "Could not find first log file name in binary log index file",
        );
        assert!(is_binlog_purged(&io_err));
    }

    #[test]
    fn unrelated_error_is_not_purged() {
        let io_err = std::io::Error::new(std::io::ErrorKind::TimedOut, "connection timed out");
        assert!(!is_binlog_purged(&io_err));
    }

    #[test]
    fn classify_ddl_and_transactions() {
        assert_eq!(classify_query("BEGIN"), QueryKind::Begin);
        assert_eq!(classify_query("COMMIT"), QueryKind::Commit);
        assert_eq!(classify_query("ROLLBACK"), QueryKind::Rollback);
        match classify_query("ALTER TABLE `t_order` ADD COLUMN c INT") {
            QueryKind::Ddl(p) => {
                assert_eq!(p.ddl_type, "alter_table");
                assert_eq!(p.table.as_deref(), Some("t_order"));
            }
            other => panic!("expected Ddl, got {other:?}"),
        }
        match classify_query("/* hint */ CREATE TABLE IF NOT EXISTS `demo`.`t_order` (id INT)") {
            QueryKind::Ddl(p) => {
                assert_eq!(p.ddl_type, "create_table");
                assert_eq!(p.schema.as_deref(), Some("demo"));
                assert_eq!(p.table.as_deref(), Some("t_order"));
            }
            other => panic!("expected Ddl, got {other:?}"),
        }
        assert_eq!(classify_query("SELECT 1"), QueryKind::Other);
    }

    #[test]
    fn unrelated_ddl_keeps_worker_running() {
        let mut config = Config::default();
        config.selection = crate::config::Selection::Include {
            schemas: vec!["demo".into()],
            tables: vec![crate::config::TableSelector {
                schema: "demo".into(),
                table: "t_menus".into(),
            }],
        };

        // 非白名单表的 DDL：不输出、不刷新 → 不退出 worker
        let d = decide_ddl(&config, "demo", "alter_table", &Some("t_user".into()), None);
        assert_eq!(d, DdlDecision { emit_event: false, refresh: None });

        // 其他 schema 的 DDL：不输出、不刷新 → 不退出 worker
        let d = decide_ddl(&config, "other_db", "alter_table", &Some("t_menus".into()), None);
        assert_eq!(d, DdlDecision { emit_event: false, refresh: None });

        // 白名单表的 DDL：输出 + 刷新 → 退出 worker 以重建流
        let d = decide_ddl(&config, "demo", "alter_table", &Some("t_menus".into()), None);
        assert!(d.emit_event);
        assert_eq!(
            d.refresh,
            Some(RefreshRequest {
                schema: "demo".into(),
                table: "t_menus".into(),
                ddl_type: "alter_table".into(),
                old_table: None,
            })
        );

        // 表名解析失败（如 CREATE DATABASE）：保守输出 raw SQL，但不刷新 → 不退出 worker
        let d = decide_ddl(&config, "demo", "unknown", &None, None);
        assert_eq!(d, DdlDecision { emit_event: true, refresh: None });

        // RENAME TABLE：新表名必须在白名单内才会触发 refresh，且携带旧表供 run() 清理。
        let d = decide_ddl(
            &config,
            "demo",
            "rename_table",
            &Some("t_menus".into()),
            Some(("demo".into(), "t_old".into())),
        );
        assert!(d.emit_event);
        assert_eq!(
            d.refresh.unwrap().old_table,
            Some(("demo".into(), "t_old".into()))
        );
    }

    #[test]
    fn parses_enum_and_set_values() {
        assert_eq!(
            parse_enum_values("enum('a','b','c')"),
            Some(vec!["a".into(), "b".into(), "c".into()])
        );
        // 数字型枚举（如 ca_level enum('1','2','3','4')）
        assert_eq!(
            parse_enum_values("enum('1','2','3','4')"),
            Some(vec!["1".into(), "2".into(), "3".into(), "4".into()])
        );
        // set 与带空格
        assert_eq!(
            parse_enum_values("set('x', 'y')"),
            Some(vec!["x".into(), "y".into()])
        );
        // 含转义单引号 it''s
        assert_eq!(
            parse_enum_values("enum('it''s','ok')"),
            Some(vec!["it's".into(), "ok".into()])
        );
        // 非 enum/set
        assert_eq!(parse_enum_values("varchar(20)"), None);
    }

    #[test]
    fn enum_index_maps_to_label() {
        use mysql_replication::events::ColumnType;
        // enum('a','b','c') 第 2 项 -> "b"（与 snapshot 的 JSON_OBJECT 输出一致）
        let v = row_value_json(
            RowValue::Enum(2),
            false,
            ColumnType::MYSQL_TYPE_ENUM,
            &[],
            "enum('a','b','c')",
        );
        assert_eq!(v, Value::String("b".into()));
        // 越界下标回退为原始数值
        let v = row_value_json(
            RowValue::Enum(9),
            false,
            ColumnType::MYSQL_TYPE_ENUM,
            &[],
            "enum('a','b')",
        );
        assert_eq!(v, Value::from(9u16));
    }

    #[test]
    fn set_bitmask_maps_to_labels() {
        use mysql_replication::events::ColumnType;
        // set('a','b','c') 掩码 0b101 -> "a,c"
        let v = row_value_json(
            RowValue::Set(0b101),
            false,
            ColumnType::MYSQL_TYPE_SET,
            &[],
            "set('a','b','c')",
        );
        assert_eq!(v, Value::String("a,c".into()));
    }

    #[test]
    fn binary_column_is_always_base64() {
        use mysql_replication::events::ColumnType;
        // 回归：longblob 里的 0x00（合法 UTF-8）过去会被当成字符串 "\u{0}"，
        // 与含 0xFF 的行输出 base64 不一致。二进制列现在固定 base64。
        let v = row_value_json(
            RowValue::Bytes(&[0x00]),
            false,
            ColumnType::MYSQL_TYPE_BLOB,
            &[],
            "longblob",
        );
        assert_eq!(v, Value::String("AA==".into()));
        // 文本列固定字符串
        let v = row_value_json(
            RowValue::Bytes("测试".as_bytes()),
            false,
            ColumnType::MYSQL_TYPE_VAR_STRING,
            &[],
            "varchar(20)",
        );
        assert_eq!(v, Value::String("测试".into()));
    }
}
