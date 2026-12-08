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

/// `event_id` 的 UUID v5 命名空间前缀。
///
/// **不要改成 `rill_cdc-v1`**：这个字符串参与 uuid v5 的哈希输入，是 `event_id`
/// 与快照去重键的实际取值来源。一旦改动，同一条变更会生成新的 `event_id`，
/// 已经落地的下游数据无法与重放数据对齐，等价于破坏 at-least-once 的幂等契约。
/// 命名风格不一致是刻意保留的历史值，不是笔误。
const EVENT_ID_NAMESPACE: &str = "rillcdc-v1";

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

pub fn value_to_pk_string(value: &Value) -> String {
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
