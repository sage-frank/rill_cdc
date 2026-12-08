//! MySQL binlog temporal 类型（DATETIME2 / TIMESTAMP2 / TIME2 / DATE）的语义解码。
//! `mysql-replication` 只给出原始 packed 字节，这里按 MySQL 官方位布局还原为可读时间字符串。
//! 参考 go-mysql replication/row_event.go 与本仓库 crate 的 ColumnDefinition。
use mysql_replication::events::ColumnType;

const DATETIMEF_INT_OFS: i64 = 0x0080_0000_0000;
const TIMEF_INT_OFS: i64 = 0x0080_0000;
const TIMEF_OFS: i64 = 0x8000_0000_0000;

/// 大端定长整数（MySQL packed temporal 用大端）。
fn be_fixed(bytes: &[u8]) -> i64 {
    let mut value: i64 = 0;
    for &b in bytes {
        value = (value << 8) | i64::from(b);
    }
    value
}

/// 小端定长整数（MySQL `intNstore` 系列，用于 DATE/NEWDATE）。
fn le_fixed(bytes: &[u8]) -> i64 {
    let mut value: i64 = 0;
    for &b in bytes.iter().rev() {
        value = (value << 8) | i64::from(b);
    }
    value
}

/// 小数秒字节数 = (fsp + 1) / 2。
fn frac_len(fsp: u8) -> usize {
    usize::from(u16::from(fsp).div_ceil(2))
}

/// 从 packed 字节中提取微秒。offset 为整数部分之后的起始下标。
fn frac_micros(bytes: &[u8], fsp: u8, offset: usize) -> i64 {
    let len = frac_len(fsp);
    if offset + len > bytes.len() {
        return 0;
    }
    match fsp {
        0 => 0,
        1 | 2 => i64::from(bytes[offset]) * 10_000,
        3 | 4 => be_fixed(&bytes[offset..offset + 2]) * 100,
        5 | 6 => be_fixed(&bytes[offset..offset + 3]),
        _ => 0,
    }
}

/// 把 MySQL 位布局拆出的年月日时分秒拼成字符串。
///
/// 参数即 `DATETIME2` ／ `TIMESTAMP2` 的位段分解结果，逐个再包成结构体只会
/// 在调用点上多加一层无意义的包装，故此处放行 `too_many_arguments`。
#[allow(clippy::too_many_arguments)]
fn format_datetime(
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    minute: i64,
    second: i64,
    micros: i64,
    fsp: u8,
) -> String {
    let base = format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}");
    append_fraction(base, micros, fsp)
}

fn append_fraction(mut base: String, micros: i64, fsp: u8) -> String {
    if fsp == 0 {
        return base;
    }
    let digits = usize::from(fsp);
    let value = micros / 10_i64.pow((6 - digits) as u32);
    base.push_str(&format!(".{value:0digits$}"));
    base
}

/// DATETIME2：5 字节整数 + (fsp+1)/2 字节小数。
fn decode_datetime2(bytes: &[u8], fsp: u8) -> Option<String> {
    let int_len = 5;
    if bytes.len() < int_len + frac_len(fsp) {
        return None;
    }
    let int_part = be_fixed(&bytes[..int_len]) - DATETIMEF_INT_OFS;
    let frac = frac_micros(bytes, fsp, int_len);
    if int_part == 0 {
        return Some(append_fraction("0000-00-00 00:00:00".into(), frac, fsp));
    }
    let mut tmp = (int_part << 24) + frac;
    if tmp < 0 {
        tmp = -tmp;
    }
    let ymdhms = tmp >> 24;
    let ymd = ymdhms >> 17;
    let ym = ymd >> 5;
    let hms = ymdhms % (1 << 17);
    let day = ymd % (1 << 5);
    let month = ym % 13;
    let year = ym / 13;
    let second = hms % (1 << 6);
    let minute = (hms >> 6) % (1 << 6);
    let hour = hms >> 12;
    Some(format_datetime(
        year, month, day, hour, minute, second, frac, fsp,
    ))
}

/// TIMESTAMP2：4 字节 Unix 秒 + (fsp+1)/2 字节小数。
/// 输出与 DATETIME/DATE 一致的 `"YYYY-MM-DD HH:MM:SS[.ffffff]"`（UTC），
/// 与 snapshot（sqlx 会话 time_zone=+00:00，JSON_OBJECT 输出）保持一致，便于下游统一比较。
fn decode_timestamp2(bytes: &[u8], fsp: u8) -> Option<String> {
    let int_len = 4;
    if bytes.len() < int_len + frac_len(fsp) {
        return None;
    }
    let sec = be_fixed(&bytes[..int_len]);
    let usec = frac_micros(bytes, fsp, int_len);
    let base = if sec == 0 {
        "1970-01-01 00:00:00".to_string()
    } else {
        let dt = chrono::DateTime::<chrono::Utc>::from_timestamp(sec, 0)?;
        dt.format("%Y-%m-%d %H:%M:%S").to_string()
    };
    Some(append_fraction(base, usec, fsp))
}

/// TIME2：3 字节（或 6 字节 fsp5/6）packed。
fn decode_time2(bytes: &[u8], fsp: u8) -> Option<String> {
    let mut tmp: i64;
    match fsp {
        0 => {
            if bytes.len() < 3 {
                return None;
            }
            tmp = (be_fixed(&bytes[..3]) - TIMEF_INT_OFS) << 24;
        }
        1 | 2 => {
            if bytes.len() < 4 {
                return None;
            }
            let mut int_part = be_fixed(&bytes[..3]) - TIMEF_INT_OFS;
            let mut frac = i64::from(bytes[3]);
            if int_part < 0 && frac != 0 {
                int_part += 1;
                frac -= 0x100;
            }
            tmp = (int_part << 24) + frac * 10_000;
        }
        3 | 4 => {
            if bytes.len() < 5 {
                return None;
            }
            let mut int_part = be_fixed(&bytes[..3]) - TIMEF_INT_OFS;
            let mut frac = be_fixed(&bytes[3..5]);
            if int_part < 0 && frac != 0 {
                int_part += 1;
                frac -= 0x10000;
            }
            tmp = (int_part << 24) + frac * 100;
        }
        5 | 6 => {
            if bytes.len() < 6 {
                return None;
            }
            tmp = be_fixed(&bytes[..6]) - TIMEF_OFS;
        }
        _ => return None,
    }
    let sign = if tmp < 0 { "-" } else { "" };
    tmp = tmp.abs();
    let hms = tmp >> 24;
    let hour = (hms >> 12) % (1 << 10);
    let minute = (hms >> 6) % (1 << 6);
    let second = hms % (1 << 6);
    let micros = tmp % (1 << 24);
    let base = format!("{sign}{hour:02}:{minute:02}:{second:02}");
    Some(append_fraction(base, micros, fsp))
}

/// DATE / NEWDATE：3 字节 packed，bit[0..5]=day, bit[5..9]=month, bit[9..]=year。
/// 注意：MySQL 用 `int3store` 以 **little-endian** 写入，必须按 LE 还原。
fn decode_date(bytes: &[u8]) -> Option<String> {
    if bytes.len() < 3 {
        return None;
    }
    let packed = le_fixed(&bytes[..3]);
    if packed == 0 {
        return Some("0000-00-00".into());
    }
    let day = packed & 0x1F;
    let month = (packed >> 5) & 0x0F;
    let year = packed >> 9;
    Some(format!("{year:04}-{month:02}-{day:02}"))
}

/// 老式 DATETIME（MYSQL_TYPE_DATETIME=12）：8 字节 YYYYMMDDHHMMSS 打包整数。
fn decode_datetime_legacy(bytes: &[u8]) -> Option<String> {
    if bytes.len() < 8 {
        return None;
    }
    let packed = be_fixed(&bytes[..8]);
    if packed == 0 {
        return Some("0000-00-00 00:00:00".into());
    }
    let second = packed % 100;
    let minute = (packed / 100) % 100;
    let hour = (packed / 10_000) % 100;
    let day = (packed / 1_000_000) % 100;
    let month = (packed / 100_000_000) % 100;
    let year = packed / 10_000_000_000;
    Some(format_datetime(
        year, month, day, hour, minute, second, 0, 0,
    ))
}

/// 老式 TIMESTAMP（MYSQL_TYPE_TIMESTAMP=7）：4 字节 Unix 秒。
/// 输出空格格式（UTC），与新式 TIMESTAMP2 及 DATETIME 保持一致。
fn decode_timestamp_legacy(bytes: &[u8]) -> Option<String> {
    if bytes.len() < 4 {
        return None;
    }
    let sec = be_fixed(&bytes[..4]);
    if sec == 0 {
        return Some("1970-01-01 00:00:00".into());
    }
    let dt = chrono::DateTime::<chrono::Utc>::from_timestamp(sec, 0)?;
    Some(dt.format("%Y-%m-%d %H:%M:%S").to_string())
}

/// 老式 TIME（MYSQL_TYPE_TIME=11）：3 字节 HHMMSS 打包整数。
fn decode_time_legacy(bytes: &[u8]) -> Option<String> {
    if bytes.len() < 3 {
        return None;
    }
    let packed = be_fixed(&bytes[..3]);
    let second = packed % 100;
    let minute = (packed / 100) % 100;
    let hour = packed / 10_000;
    Some(format!("{hour:02}:{minute:02}:{second:02}"))
}

/// 根据 wire type 解码 temporal 原始字节；非 temporal 或无法解码时返回 None。
pub fn decode_temporal(wire: ColumnType, metadata: &[u8], bytes: &[u8]) -> Option<String> {
    let fsp = metadata.first().copied().unwrap_or(0);
    match wire {
        ColumnType::MYSQL_TYPE_DATETIME2 => decode_datetime2(bytes, fsp),
        ColumnType::MYSQL_TYPE_TIMESTAMP2 => decode_timestamp2(bytes, fsp),
        ColumnType::MYSQL_TYPE_TIME2 => decode_time2(bytes, fsp),
        ColumnType::MYSQL_TYPE_DATE | ColumnType::MYSQL_TYPE_NEWDATE => decode_date(bytes),
        ColumnType::MYSQL_TYPE_DATETIME => decode_datetime_legacy(bytes),
        ColumnType::MYSQL_TYPE_TIMESTAMP => decode_timestamp_legacy(bytes),
        ColumnType::MYSQL_TYPE_TIME => decode_time_legacy(bytes),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datetime2_2026_12_02_15_20_31() {
        // 用 MySQL 公式正向打包：int = ((year*13+month)<<22) | (day<<17) | (hour<<12) | (minute<<6) | second
        let year = 2026i64;
        let month = 12i64;
        let day = 2i64;
        let hour = 15i64;
        let minute = 20i64;
        let second = 31i64;
        let ym = year * 13 + month;
        let ymd = (ym << 5) | day;
        let ymdhms = (ymd << 17) | (hour << 12) | (minute << 6) | second;
        let int_part = ymdhms;
        let packed = (int_part + DATETIMEF_INT_OFS) as u64;
        let bytes = packed.to_be_bytes()[3..8].to_vec(); // 5 字节大端
        let decoded = decode_datetime2(&bytes, 0).unwrap();
        assert_eq!(decoded, "2026-12-02 15:20:31");
    }

    #[test]
    fn datetime2_epoch_boundary() {
        // go-mysql 注释：1970-01-01 00:00:00 的编码整数为 107420450816。
        // 反向验证：用该整数构造 packed 字节，解码应得到 1970-01-01 00:00:00。
        let int_part = 107_420_450_816i64;
        let packed = (int_part + DATETIMEF_INT_OFS) as u64;
        let bytes = packed.to_be_bytes()[3..8].to_vec();
        let decoded = decode_datetime2(&bytes, 0).unwrap();
        assert_eq!(decoded, "1970-01-01 00:00:00");
    }

    #[test]
    fn timestamp2_with_fsp() {
        // 2021-01-01T00:00:01Z = 1609459201 秒，fsp=3，微秒 123000。
        let sec = 1_609_459_201u32;
        // fsp=3 时 2 字节整数 * 100 = 微秒，1230 * 100 = 123000 微秒 = .123
        let frac = 1230u16;
        let mut bytes = sec.to_be_bytes().to_vec();
        bytes.extend_from_slice(&frac.to_be_bytes());
        let decoded = decode_timestamp2(&bytes, 3).unwrap();
        assert_eq!(decoded, "2021-01-01 00:00:01.123");
    }

    #[test]
    fn date_packed() {
        // 2026-12-02 -> (2026<<9) | (12<<5) | 2，MySQL 以 3 字节 little-endian 存储。
        let packed = (2026u64 << 9) | (12 << 5) | 2;
        let bytes = packed.to_le_bytes()[..3].to_vec();
        assert_eq!(decode_date(&bytes).unwrap(), "2026-12-02");
    }

    #[test]
    fn date_real_world_le() {
        // 回归：真实库 2026-01-31 曾被误读为 "8170-00-15"（把 LE 当 BE）。
        // packed = (2026<<9) | (1<<5) | 31 = 1037375 = 0x0FD43F，LE 字节 = 3F D4 0F。
        let packed = (2026u64 << 9) | (1u64 << 5) | 31;
        assert_eq!(packed, 1_037_375);
        let bytes = packed.to_le_bytes()[..3].to_vec();
        assert_eq!(bytes, vec![0x3F, 0xD4, 0x0F]);
        assert_eq!(decode_date(&bytes).unwrap(), "2026-01-31");
    }

    #[test]
    fn time2_basic() {
        // 12:34:56 -> int = (12<<12)|(34<<6)|56 = 51200 + 2176 + 56 = 53432
        let int_part = (12i64 << 12) | (34 << 6) | 56;
        let packed = (int_part + TIMEF_INT_OFS) as u64;
        let bytes = packed.to_be_bytes()[5..8].to_vec();
        assert_eq!(decode_time2(&bytes, 0).unwrap(), "12:34:56");
    }
}
