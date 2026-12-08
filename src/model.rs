use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CdcEvent {
    pub event_id: String,
    pub dedup_key: String,
    pub version: String,
    pub source_id: String,
    pub schema: String,
    pub table: Option<String>,
    pub op: String,
    pub phase: String,
    pub binlog_file: String,
    pub binlog_pos: u64,
    pub gtid: Option<String>,
    pub event_time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pk: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changed: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ddl_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_sql: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_sql_base64: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encoding: Option<String>,
    /// 事务标识。同一事务内所有事件共享同一值，跨重放稳定，可用于下游分组。
    /// 快照事件没有事务语义，不输出该字段。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txn_id: Option<String>,
    /// 事务内序号，从 0 开始。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txn_seq: Option<u64>,
    /// 事务内事件总数。与 `txn_seq` 配合，下游可判断事务是否已收齐并原子应用。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txn_size: Option<u64>,
}

impl CdcEvent {
    pub fn event_time_from_timestamp(seconds: u32) -> String {
        let secs = i64::from(seconds);
        DateTime::<Utc>::from_timestamp(secs, 0)
            .unwrap_or_else(Utc::now)
            .to_rfc3339()
    }

    pub fn event_time_now() -> String {
        Utc::now().to_rfc3339()
    }
}

pub fn version_of(file: &str, pos: u64) -> String {
    format!("{file}:{pos}")
}

/// 生成事务标识。
///
/// 优先用 GTID：它在重放、重新快照后都保持不变，是事务最稳定的身份。
/// 源库 `gtid_mode=OFF` 时退化为「事务起始事件的 binlog 位点」——只要从事务边界
/// 开始读就同样确定；但若用 `--from-pos` 落在一个事务中间，后续事件会拿到不同的
/// 起始位点，此时同一事务的 `txn_id` 会与首次运行不一致（`txn_seq` 也会从 0 而非
/// 真实序号开始）。这是有意的取舍：宁可在异常入口下退化，也不引入随机 ID 让重放
/// 完全无法对齐。
///
/// 加 `gtid:` / `pos:` 前缀是为了让两种形态都自解释，不会与彼此混淆。
pub fn txn_id_of(gtid: Option<&str>, file: &str, pos: u64) -> String {
    match gtid {
        Some(gtid) if !gtid.is_empty() => format!("gtid:{gtid}"),
        _ => format!("pos:{file}:{pos}"),
    }
}

/// `event_id` 的 UUID v5 命名空间前缀。
///
/// 这个字符串参与 uuid v5 的哈希输入，是 `event_id` 与快照去重键的实际取值来源。
/// 语义变更（例如改动输入字段的拼接顺序）时应同时提升段号 `v1` → `v2`，
/// 让全部 ID 一次性切换；但一旦有数据落库就不能再改，否则重放数据无法与
/// 已有数据对齐，按 `event_id` 去重的下游会写入重复行。
const EVENT_ID_NAMESPACE: &str = "rill_cdc-v1";

pub fn row_event_id(
    source_id: &str,
    phase: &str,
    file: &str,
    pos: u64,
    row_seq: u64,
    op: &str,
    pk: &str,
) -> String {
    let input =
        format!("{EVENT_ID_NAMESPACE}|{source_id}|{phase}|{file}|{pos}|{row_seq}|{op}|{pk}");
    Uuid::new_v5(&Uuid::NAMESPACE_URL, input.as_bytes()).to_string()
}

pub fn ddl_event_id(source_id: &str, file: &str, pos: u64, sql: &str) -> String {
    let input = format!("{EVENT_ID_NAMESPACE}|{source_id}|ddl|{file}|{pos}|{sql}");
    Uuid::new_v5(&Uuid::NAMESPACE_URL, input.as_bytes()).to_string()
}

pub fn snapshot_event_id(
    source_id: &str,
    snapshot_id: &str,
    schema: &str,
    table: &str,
    pk: &str,
) -> String {
    let input =
        format!("{EVENT_ID_NAMESPACE}|{source_id}|snapshot|{snapshot_id}|{schema}|{table}|{pk}");
    Uuid::new_v5(&Uuid::NAMESPACE_URL, input.as_bytes()).to_string()
}

pub fn row_dedup_key(source_id: &str, schema: &str, table: &str, pk: &str) -> String {
    format!("{source_id}:{schema}.{table}:{pk}")
}

/// 把主键值序列化成 dedup_key / event_id 用的一段稳定字符串。
///
/// 主键在事件里是「列名 → 值」的对象（复合主键也能自描述）。对象按键名排序输出，
/// 因此同一行的键在重启、换机、重新快照后都一致——这是 event_id 可复现的前提。
pub fn value_to_pk_string(value: &Value) -> String {
    match value {
        Value::Object(map) => map
            .iter()
            .map(|(name, v)| format!("{name}={}", scalar_to_pk_string(v)))
            .collect::<Vec<_>>()
            .join("\u{1f}"),
        other => scalar_to_pk_string(other),
    }
}

fn scalar_to_pk_string(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null => "NULL".into(),
        other => other.to_string(),
    }
}

pub fn object_get<'a>(object: &'a Value, name: &str) -> Option<&'a Value> {
    object.as_object()?.get(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 复合主键序列化必须与键的书写顺序无关，否则重启后 event_id 会变。
    #[test]
    fn composite_pk_string_is_order_independent() {
        let a: Value = serde_json::from_str(r#"{"role_id":1,"menu_id":10}"#).unwrap();
        let b: Value = serde_json::from_str(r#"{"menu_id":10,"role_id":1}"#).unwrap();
        assert_eq!(value_to_pk_string(&a), value_to_pk_string(&b));
        assert_eq!(value_to_pk_string(&a), "menu_id=10\u{1f}role_id=1");
    }

    /// 单列主键也走对象形态，保证事件契约只有一种 pk 形状。
    #[test]
    fn single_column_pk_is_object_shaped() {
        let pk: Value = serde_json::from_str(r#"{"id":42}"#).unwrap();
        assert_eq!(value_to_pk_string(&pk), "id=42");
        assert_ne!(
            value_to_pk_string(&pk),
            value_to_pk_string(&serde_json::from_str(r#"{"id":43}"#).unwrap())
        );
    }

    /// GTID 优先：重放、重新快照后同一事务的 txn_id 不变。
    #[test]
    fn txn_id_prefers_gtid() {
        let id = txn_id_of(
            Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:42"),
            "binlog.000001",
            100,
        );
        assert_eq!(id, "gtid:3e11fa47-71ca-11e1-9e33-c80aa9429562:42");
        // 同样的 GTID 换个位点，仍是同一个事务。
        assert_eq!(
            id,
            txn_id_of(
                Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:42"),
                "binlog.000009",
                999,
            )
        );
    }

    /// 无 GTID 时退化为起始位点；带前缀以便与 gtid 形态区分。
    #[test]
    fn txn_id_falls_back_to_position() {
        assert_eq!(
            txn_id_of(None, "binlog.000007", 634518),
            "pos:binlog.000007:634518"
        );
        assert_eq!(
            txn_id_of(Some(""), "binlog.000007", 1),
            "pos:binlog.000007:1"
        );
    }

    #[test]
    fn event_id_is_deterministic() {
        let a = row_event_id(
            "src",
            "incremental",
            "binlog.000001",
            1234,
            2,
            "update",
            "42",
        );
        let b = row_event_id(
            "src",
            "incremental",
            "binlog.000001",
            1234,
            2,
            "update",
            "42",
        );
        assert_eq!(a, b);
        assert_ne!(
            a,
            row_event_id(
                "src",
                "incremental",
                "binlog.000001",
                1234,
                3,
                "update",
                "42"
            )
        );
    }
}
