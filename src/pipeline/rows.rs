//! 把 binlog 的 `Rows` 事件解码为 CdcEvent 列表（尚未填充事件 ID 与位点）。

use crate::config::Config;
use crate::decode::value::{ImageExt, changed_columns};
use crate::model::{CdcEvent, row_dedup_key, value_to_pk_string};
use anyhow::{Context, Result};
use mysql_canal::TableMeta;
use mysql_replication::BinlogMode;
use mysql_replication::events::{RowOperation, Rows};
use serde_json::Value;
use std::collections::BTreeMap;

#[allow(clippy::too_many_arguments)]
pub(crate) fn decode_rows<M>(
    rows: Rows<'_, M>,
    config: &Config,
    meta: &TableMeta,
    // 主键列名，按 PRIMARY KEY 定义顺序。复合主键下顺序决定 dedup_key 的稳定性。
    pk_columns: &[String],
    schema: &str,
    table: &str,
    file: &str,
    timestamp: u32,
) -> Result<Vec<CdcEvent>>
where
    M: BinlogMode,
    for<'a> M::Image<'a>: ImageExt,
{
    let mut events = Vec::new();
    for row in rows {
        let row = row?;
        let (op, before_map, after_map) = match row.operation {
            RowOperation::Insert { after } => ("insert", BTreeMap::new(), after.fields_json(meta)?),
            RowOperation::Update { before, after } => (
                "update",
                before.fields_json(meta)?,
                after.fields_json(meta)?,
            ),
            RowOperation::Delete { before } => {
                let before_map = before.fields_json(meta)?;
                ("delete", before_map.clone(), before_map)
            }
        };
        // 主键值可能只出现在 before 或 after 之一（delete 只有 before）。
        // 任何一列取不到都说明行镜像不完整，宁可报错也不要写出无法去重的事件。
        let mut pk_object = serde_json::Map::with_capacity(pk_columns.len());
        for column in pk_columns {
            let value = after_map
                .get(column)
                .or_else(|| before_map.get(column))
                .with_context(|| {
                    format!(
                        "row image of {schema}.{table} is missing primary key column `{column}`; \
                         use binlog_row_image=FULL and binlog_row_metadata=FULL on the source"
                    )
                })?;
            pk_object.insert(column.clone(), value.clone());
        }
        let pk_value = Value::Object(pk_object);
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
