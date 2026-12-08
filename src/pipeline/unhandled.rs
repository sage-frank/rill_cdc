//! 未显式解码的 binlog 事件如何处置。
//!
//! 背景：`mysql-replication` 的 `EventData` 只覆盖常用事件，其余一律落到
//! `EventData::Raw`（仅保留裸字节，且**不携带事件类型**）。`RawEvent` 里的
//! `data` 无法用于还原语义，唯一可靠的判据是公共头里的 `header.event_type`。
//!
//! 三条处置策略，必须显式二选一，禁止静默 `_ => {}`：
//!
//! - [`Unhandled::Ignorable`]：该事件不含任何行变更语义（心跳、FDE），跳过即可。
//! - [`Unhandled::TxnBoundary`]：该事件标志事务结束但没有 `XID`。必须借此把事务
//!   缓冲刷出去，否则行事件会滞留到下一个 `BEGIN` 被 `clear()` 清掉 —— 整批静默丢失。
//! - [`Unhandled::Fatal`]：该事件体内含真实的行变更，而当前无法解码。继续消费只会
//!   让位点越过这些变更，造成**不可恢复的数据缺口**，因此必须立即终止进程。

/// XA 事务的 prepare 落盘标记。MySQL 在 `XA PREPARE` 时把事务写入 binlog，
/// 用该事件替代 `XID` 作为结束标记。
pub const XA_PREPARE_LOG_EVENT: u8 = 0x26;
/// 部分列更新的事件类型：`binlog_row_value_options=PARTIAL_JSON` 时出现，
/// 事件体只携带 JSON 列的 diff，不含完整行镜像。
pub const PARTIAL_UPDATE_ROWS_EVENT: u8 = 0x27;
/// 事务压缩事件：`binlog_transaction_compression=ON` 时**所有事务**都以此下发，
/// 多个原始事件被压成一块 zstd payload。
pub const TRANSACTION_PAYLOAD_EVENT: u8 = 0x28;
const HEARTBEAT_EVENT: u8 = 0x1b;
const HEARTBEAT_LOG_EVENT_V2: u8 = 0x29;
const FORMAT_DESCRIPTION_EVENT: u8 = 0x0f;
const STOP_EVENT: u8 = 0x03;
/// MySQL 8.4+ 的带 tag GTID 事件。`EventData` 提供了 `TaggedGtid` 变体，
/// 但本构建不解析 tag，因此单独暴露该码值用于告警去重。
pub const TAGGED_GTID_LOG_EVENT: u8 = 0x2a;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unhandled {
    /// 无行变更语义，安全跳过。
    Ignorable(&'static str),
    /// 事务结束标记：需要刷出缓冲并推进位点。
    TxnBoundary(&'static str),
    /// 含无法解码的行变更，必须终止。
    Fatal {
        name: &'static str,
        reason: &'static str,
    },
    /// 未识别的事件类型：记录下来但不终止（MySQL 会持续新增事件类型，
    /// 一律 fatal 会让工具在升级后被一条无关事件打挂）。
    Unknown,
}

/// 按 `header.event_type` 分类。
pub fn classify(event_type: u8) -> Unhandled {
    match event_type {
        FORMAT_DESCRIPTION_EVENT => Unhandled::Ignorable("format_description"),
        HEARTBEAT_EVENT => Unhandled::Ignorable("heartbeat"),
        HEARTBEAT_LOG_EVENT_V2 => Unhandled::Ignorable("heartbeat_v2"),
        STOP_EVENT => Unhandled::Ignorable("stop"),
        XA_PREPARE_LOG_EVENT => Unhandled::TxnBoundary("xa_prepare"),
        PARTIAL_UPDATE_ROWS_EVENT => Unhandled::Fatal {
            name: "partial_update_rows",
            reason: "binlog_row_value_options=PARTIAL_JSON makes UPDATE events carry only a \
                     partial JSON diff; row images cannot be reconstructed. \
                     Set binlog_row_value_options='' on the source and re-run from a snapshot.",
        },
        TRANSACTION_PAYLOAD_EVENT => Unhandled::Fatal {
            name: "transaction_payload",
            reason: "binlog_transaction_compression=ON compresses every transaction into an \
                     opaque payload that this build cannot decompress. All row changes would be \
                     lost. Set binlog_transaction_compression=OFF, then re-run `rill_cdc snapshot`.",
        },
        _ => Unhandled::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transaction_payload_is_fatal() {
        assert!(matches!(
            classify(TRANSACTION_PAYLOAD_EVENT),
            Unhandled::Fatal { name, .. } if name == "transaction_payload"
        ));
    }

    #[test]
    fn partial_update_rows_is_fatal() {
        assert!(matches!(
            classify(PARTIAL_UPDATE_ROWS_EVENT),
            Unhandled::Fatal { name, .. } if name == "partial_update_rows"
        ));
    }

    /// XA PREPARE 必须当事务边界：否则缓冲要等到下一个 BEGIN 才被清掉。
    #[test]
    fn xa_prepare_is_transaction_boundary() {
        assert_eq!(
            classify(XA_PREPARE_LOG_EVENT),
            Unhandled::TxnBoundary("xa_prepare")
        );
    }

    #[test]
    fn heartbeats_are_ignorable() {
        assert!(matches!(classify(HEARTBEAT_EVENT), Unhandled::Ignorable(_)));
        assert!(matches!(
            classify(HEARTBEAT_LOG_EVENT_V2),
            Unhandled::Ignorable(_)
        ));
    }

    /// 未知类型不能 fatal，否则 MySQL 新增事件就会打挂常驻进程。
    #[test]
    fn unknown_type_is_not_fatal() {
        assert_eq!(classify(0xfe), Unhandled::Unknown);
    }
}
