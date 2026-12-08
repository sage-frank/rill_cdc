//! GTID 辅助：sid([u8;16]) 与标准 UUID 文本互转，GTID set 解析/追加，
//! 以及通过 SHOW BINLOG EVENTS 把 GTID 映射到 binlog file/pos。
//! 注意：底层 mysql-replication 只支持 COM_BINLOG_DUMP(file/pos)，
//! 因此 --from-gtid 采用「GTID -> file/pos 映射 + 位点启动」的等价方案。
use anyhow::{Context, Result, bail};
use mysql_replication::events::GtidEvent;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

/// 把 binlog 的 16 字节 SID 格式化为标准 UUID 文本。
pub fn sid_to_uuid(sid: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        sid[0],
        sid[1],
        sid[2],
        sid[3],
        sid[4],
        sid[5],
        sid[6],
        sid[7],
        sid[8],
        sid[9],
        sid[10],
        sid[11],
        sid[12],
        sid[13],
        sid[14],
        sid[15]
    )
}

/// 单个 GTID：`uuid:gno`。
pub fn format_gtid(event: &GtidEvent) -> String {
    format!("{}:{}", sid_to_uuid(&event.sid), event.gno)
}

/// 校验 GTID set 字符串（逗号分隔的 uuid:gno 或 uuid:start-end）。
/// 返回规范化后的 GTID 列表（去空白、去重复、按字典序）。
pub fn normalize_gtid_set(raw: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let item = part.trim();
        if item.is_empty() {
            continue;
        }
        let (uuid, gno) = item.rsplit_once(':').with_context(|| {
            format!("invalid GTID '{item}', expected uuid:gno or uuid:start-end")
        })?;
        validate_uuid(uuid)?;
        let numbers: Vec<&str> = gno.split('-').collect();
        match numbers.len() {
            1 => {
                numbers[0]
                    .parse::<u64>()
                    .with_context(|| format!("invalid GTID number '{gno}'"))?;
            }
            2 => {
                let start = numbers[0]
                    .parse::<u64>()
                    .with_context(|| format!("invalid GTID range '{gno}'"))?;
                let end = numbers[1]
                    .parse::<u64>()
                    .with_context(|| format!("invalid GTID range '{gno}'"))?;
                if end < start {
                    bail!("GTID range end {end} < start {start}");
                }
            }
            _ => bail!("invalid GTID range '{gno}'"),
        }
        out.push(format!("{uuid}:{gno}"));
    }
    if out.is_empty() {
        bail!("empty GTID set");
    }
    out.sort();
    out.dedup();
    Ok(out)
}

fn validate_uuid(uuid: &str) -> Result<()> {
    let hex_len = uuid.len() - uuid.matches('-').count();
    if hex_len != 32 || !uuid.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
        bail!("invalid GTID UUID '{uuid}'");
    }
    Ok(())
}

/// 把单个 GTID（uuid:gno）追加进 GTID set 字符串，并把同一 uuid 下的连续编号
/// 合并为区间（如 `uuid:1,uuid:2,uuid:3` -> `uuid:1-3`）。
///
/// 这是生产必需：不合并的话，每事务产生一条记录，百万事务会让 gtid.json 膨胀到数十 MB，
/// 每次 checkpoint 写盘都要序列化整个集合，IO 与延迟都会随事务数线性增长。
pub fn append_gtid(set: &str, uuid: &str, gno: i64) -> String {
    if gno <= 0 {
        return set.to_string();
    }
    let gno = gno as u64;

    // 按 uuid 分组收集所有已覆盖的 gno 区间。
    let mut by_uuid: BTreeMap<String, Vec<(u64, u64)>> = BTreeMap::new();
    for part in set.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let Some((part_uuid, range)) = part.rsplit_once(':') else {
            continue;
        };
        let bounds: Vec<&str> = range.split('-').collect();
        let (start, end) = match bounds.as_slice() {
            [single] => match single.parse::<u64>() {
                Ok(n) => (n, n),
                Err(_) => continue,
            },
            [start, end] => match (start.parse::<u64>(), end.parse::<u64>()) {
                (Ok(s), Ok(e)) if s <= e => (s, e),
                _ => continue,
            },
            _ => continue,
        };
        by_uuid
            .entry(part_uuid.to_string())
            .or_default()
            .push((start, end));
    }
    by_uuid
        .entry(uuid.to_string())
        .or_default()
        .push((gno, gno));

    // 每个 uuid 内：排序 + 合并相邻/重叠区间。
    let mut out = Vec::new();
    for (part_uuid, mut ranges) in by_uuid {
        ranges.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::new();
        for (start, end) in ranges {
            match merged.last_mut() {
                // start <= last_end + 1 即可合并（+1 处理下一条紧邻的情况）。
                Some(last) if start <= last.1.saturating_add(1) => {
                    last.1 = last.1.max(end);
                }
                _ => merged.push((start, end)),
            }
        }
        for (start, end) in merged {
            if start == end {
                out.push(format!("{part_uuid}:{start}"));
            } else {
                out.push(format!("{part_uuid}:{start}-{end}"));
            }
        }
    }
    out.join(",")
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GtidState {
    /// 已处理事务的 GTID set（逗号分隔）。
    pub executed_set: String,
    /// 最近一条 GTID（uuid:gno），便于观测。
    pub last_gtid: Option<String>,
}

pub fn load_gtid_state(path: &str) -> Result<GtidState> {
    let path = Path::new(path);
    if !path.exists() {
        return Ok(GtidState::default());
    }
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("read GTID state file {}", path.display()))?;
    serde_json::from_str(&text).context("parse GTID state file")
}

pub fn save_gtid_state(state: &GtidState, path: &str) -> Result<()> {
    let path = Path::new(path);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("json.tmp");
    let mut file = std::fs::File::create(&tmp)?;
    serde_json::to_writer_pretty(&mut file, state)?;
    use std::io::Write;
    file.write_all(b"\n")?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sid_formats_as_uuid() {
        let sid = [
            0x3e, 0x11, 0xea, 0x9c, 0x8f, 0x48, 0x11, 0xeb, 0xaa, 0xbc, 0x02, 0x42, 0xac, 0x12,
            0x01, 0x00,
        ];
        assert_eq!(sid_to_uuid(&sid), "3e11ea9c-8f48-11eb-aabc-0242ac120100");
    }

    #[test]
    fn normalizes_gtid_set() {
        let set = normalize_gtid_set(
            " 3e11ea9c-8f48-11eb-aabc-0242ac120100:1-5, 3e11ea9c-8f48-11eb-aabc-0242ac120100:3 ",
        )
        .unwrap();
        assert_eq!(
            set,
            vec![
                "3e11ea9c-8f48-11eb-aabc-0242ac120100:1-5".to_string(),
                "3e11ea9c-8f48-11eb-aabc-0242ac120100:3".to_string()
            ]
        );
    }

    #[test]
    fn rejects_invalid_gtid() {
        assert!(normalize_gtid_set("not-a-uuid:1").is_err());
        assert!(normalize_gtid_set("3e11ea9c-8f48-11eb-aabc-0242ac120100:5-3").is_err());
    }

    #[test]
    fn appends_gtid_idempotently() {
        let uuid = "3e11ea9c-8f48-11eb-aabc-0242ac120100";
        let mut set = String::new();
        set = append_gtid(&set, uuid, 1);
        set = append_gtid(&set, uuid, 1);
        set = append_gtid(&set, uuid, 2);
        // 连续编号被合并为区间，幂等且紧凑。
        assert_eq!(set, format!("{uuid}:1-2"));
    }

    #[test]
    fn merges_consecutive_transactions_into_one_interval() {
        let uuid = "3e11ea9c-8f48-11eb-aabc-0242ac120100";
        let mut set = String::new();
        for gno in 1..=1000 {
            set = append_gtid(&set, uuid, gno);
        }
        // 1000 个事务压缩成一个区间，避免 gtid.json 线性膨胀。
        assert_eq!(set, format!("{uuid}:1-1000"));
    }

    #[test]
    fn keeps_disjoint_intervals_separate() {
        let uuid = "3e11ea9c-8f48-11eb-aabc-0242ac120100";
        let mut set = String::new();
        for gno in [1, 2, 3, 10, 11] {
            set = append_gtid(&set, uuid, gno);
        }
        assert_eq!(set, format!("{uuid}:1-3,{uuid}:10-11"));
    }

    #[test]
    fn merges_out_of_order_and_adjacent_intervals() {
        let uuid = "3e11ea9c-8f48-11eb-aabc-0242ac120100";
        let mut set = format!("{uuid}:5-9");
        set = append_gtid(&set, uuid, 3);
        set = append_gtid(&set, uuid, 4); // 紧邻 5，应合并成 3-9
        set = append_gtid(&set, uuid, 10); // 紧邻 9，应合并成 3-10
        assert_eq!(set, format!("{uuid}:3-10"));
    }
}
