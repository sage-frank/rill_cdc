//! 时间类型解码的集成测试。回归重点：DATE 是 3 字节 little-endian，不是大端。

use mysql_replication::events::ColumnType;
use rill_cdc::decode::temporal::decode_temporal;

fn date_bytes(packed: u64) -> Vec<u8> {
    packed.to_le_bytes()[..3].to_vec()
}

#[test]
fn decodes_date_as_little_endian() {
    // 2026-01-31 -> packed = (2026<<9) | (1<<5) | 31 = 1037375 -> LE: 3F D4 0F
    let packed = (2026u64 << 9) | (1u64 << 5) | 31;
    let bytes = date_bytes(packed);
    assert_eq!(bytes, vec![0x3F, 0xD4, 0x0F]);
    assert_eq!(
        decode_temporal(ColumnType::MYSQL_TYPE_DATE, &[], &bytes).as_deref(),
        Some("2026-01-31")
    );
}

#[test]
fn non_temporal_wire_type_returns_none() {
    assert!(decode_temporal(ColumnType::MYSQL_TYPE_VAR_STRING, &[], &[1, 2, 3]).is_none());
}
