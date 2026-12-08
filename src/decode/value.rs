//! binlog 原始值 → JSON 的纯解码层。
//!
//! 这里不出现 IO、不出现 async，也不读配置：输入是 binlog 字段与表结构元数据，
//! 输出是 `serde_json::Value`。因此可以脱离数据库直接单测。

use anyhow::Result;
use base64::Engine;
use mysql_canal::TableMeta;
use mysql_replication::events::{CompleteImage, Field, RowValue, SparseImage};
use serde_json::Value;
use std::collections::BTreeMap;

pub trait ImageExt {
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
            if let Some(text) = crate::decode::temporal::decode_temporal(wire, metadata, bytes) {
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

pub(crate) fn decode_name(bytes: &[u8]) -> String {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end]).into_owned()
}

pub(crate) fn changed_columns(
    before: &BTreeMap<String, Value>,
    after: &BTreeMap<String, Value>,
) -> Vec<String> {
    after
        .keys()
        .filter(|k| before.get(*k) != after.get(*k))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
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
