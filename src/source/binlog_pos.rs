//! GTID → binlog (file, pos) 的映射。
//!
//! 底层 crate 只支持 COM_BINLOG_DUMP，因此 GTID 起点必须先通过
//! `SHOW BINLOG EVENTS` 反查成位点。

use crate::source::conn::fetch_binary_logs;
use crate::source::metadata::quote_string;
use anyhow::{Context, Result, bail};
use sqlx::{Column, Executor, MySql, Row};

/// 按列名定位 SHOW 结果集里的列下标（大小写不敏感）。SHOW 语句的列顺序在不同
/// MySQL 版本间可能略有差异，按名取值比硬编码下标更稳。
fn column_index(row: &sqlx::mysql::MySqlRow, name: &str) -> Option<usize> {
    row.columns()
        .iter()
        .position(|c| c.name().eq_ignore_ascii_case(name))
}

/// 宽松地把一列取成文本：兼容字符串列、二进制列和数值列（SHOW 结果多为 VAR_STRING）。
fn cell_text(row: &sqlx::mysql::MySqlRow, index: Option<usize>) -> Option<String> {
    let index = index?;
    if let Ok(value) = row.try_get::<String, _>(index) {
        return Some(value);
    }
    if let Ok(bytes) = row.try_get::<Vec<u8>, _>(index) {
        return Some(String::from_utf8_lossy(&bytes).into_owned());
    }
    if let Ok(value) = row.try_get::<u64, _>(index) {
        return Some(value.to_string());
    }
    if let Ok(value) = row.try_get::<i64, _>(index) {
        return Some(value.to_string());
    }
    None
}

/// 宽松地把一列取成 u64：数值列直接取，文本列按十进制解析。
fn cell_u64(row: &sqlx::mysql::MySqlRow, index: Option<usize>) -> Option<u64> {
    let index = index?;
    if let Ok(value) = row.try_get::<u64, _>(index) {
        return Some(value);
    }
    if let Ok(value) = row.try_get::<i64, _>(index) {
        return u64::try_from(value).ok();
    }
    cell_text(row, Some(index))?.trim().parse().ok()
}

/// 判断一行 GTID 文本是否精确包含目标 (uuid, gno)。
///
/// 注意不能用 `info.contains("uuid:1")`：那会把 `uuid:10`、`uuid:100` 误判为命中
/// `uuid:1`，导致从错误的事务起点重放（漏事务）。这里按 `uuid:gno` / `uuid:start-end`
/// 解析后做数值区间比较，且 uuid 大小写不敏感。
fn gtid_info_contains(info: &str, uuid: &str, gno: u64) -> bool {
    for part in info.split(',') {
        let part = part.trim();
        let Some((part_uuid, range)) = part.rsplit_once(':') else {
            continue;
        };
        if !part_uuid.trim().eq_ignore_ascii_case(uuid) {
            continue;
        }
        let bounds: Vec<&str> = range.split('-').collect();
        match bounds.as_slice() {
            [single] => {
                if single.trim().parse::<u64>().ok() == Some(gno) {
                    return true;
                }
            }
            [start, end] => {
                if let (Ok(start), Ok(end)) =
                    (start.trim().parse::<u64>(), end.trim().parse::<u64>())
                    && gno >= start
                    && gno <= end
                {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

/// 通过 SHOW BINLOG EVENTS 把单个 GTID(uuid:gno) 映射到 binlog (file, pos)。
/// 目标 GTID 事件的起始位置即事务起点；返回紧接着该 GTID 事件的下一个事件位置，
/// 这样重放会从该事务的行事件开始，避免重复 GTID 事件本身。
/// 若 GTID 尚未产生（在最新位点之后），返回 None，调用方可用最新位点启动。
pub async fn gtid_to_position<'c, E>(executor: E, gtid: &str) -> Result<Option<(String, u64)>>
where
    E: Executor<'c, Database = MySql> + Copy,
{
    let (uuid, gno) = gtid
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("invalid GTID '{gtid}', expected uuid:gno"))?;
    let gno: u64 = gno
        .parse()
        .with_context(|| format!("invalid GTID gno in '{gtid}'"))?;

    let logs = fetch_binary_logs(executor).await?;
    // 从最新到最旧扫描，通常目标 GTID 在较新的 binlog 中。
    for (file, _) in logs.iter().rev() {
        let sql = format!("SHOW BINLOG EVENTS IN {}", quote_string(file));
        let rows = sqlx::query(&sql)
            .fetch_all(executor)
            .await
            .with_context(|| format!("SHOW BINLOG EVENTS IN {file}"))?;
        let mut found = false;
        for row in &rows {
            let event_type = cell_text(row, column_index(row, "Event_type")).unwrap_or_default();
            let info = cell_text(row, column_index(row, "Info")).unwrap_or_default();
            if event_type.eq_ignore_ascii_case("Gtid") && gtid_info_contains(&info, uuid, gno) {
                found = true;
            }
            if found
                && (event_type.eq_ignore_ascii_case("Query")
                    || event_type.eq_ignore_ascii_case("WriteRows")
                    || event_type.eq_ignore_ascii_case("UpdateRows")
                    || event_type.eq_ignore_ascii_case("DeleteRows")
                    || event_type.eq_ignore_ascii_case("Xid"))
            {
                let Some(pos) = cell_u64(row, column_index(row, "Pos")) else {
                    bail!("SHOW BINLOG EVENTS IN {file}: cannot read Pos column");
                };
                return Ok(Some((file.clone(), pos)));
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    const UUID: &str = "3e11ea9c-8f48-11eb-aabc-0242ac120100";

    #[test]
    fn gtid_info_matches_exact_gno() {
        assert!(gtid_info_contains(&format!("{UUID}:1"), UUID, 1));
        assert!(!gtid_info_contains(&format!("{UUID}:1"), UUID, 2));
    }

    #[test]
    fn gtid_info_does_not_prefix_match() {
        // 关键回归：uuid:1 不能被误判为包含 uuid:10 / uuid:100。
        assert!(!gtid_info_contains(&format!("{UUID}:10"), UUID, 1));
        assert!(!gtid_info_contains(&format!("{UUID}:100"), UUID, 1));
        assert!(gtid_info_contains(&format!("{UUID}:10"), UUID, 10));
    }

    #[test]
    fn gtid_info_handles_ranges_and_multi_sets() {
        assert!(gtid_info_contains(&format!("{UUID}:1-5"), UUID, 3));
        assert!(!gtid_info_contains(&format!("{UUID}:1-5"), UUID, 6));
        let multi = format!("other-uuid-0000:1,{UUID}:7");
        assert!(gtid_info_contains(&multi, UUID, 7));
        assert!(!gtid_info_contains(&multi, UUID, 1));
    }

    #[test]
    fn gtid_info_uuid_is_case_insensitive() {
        assert!(gtid_info_contains(
            &format!("{}:2", UUID.to_uppercase()),
            UUID,
            2
        ));
    }
}
