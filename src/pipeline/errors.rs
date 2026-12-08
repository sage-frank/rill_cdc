//! binlog 读取错误的分类。
//!
//! 关键区分：位点被 purge（1236）是**不可重连恢复**的致命错误，必须立即停止并
//! 引导重建快照；其余错误（网络中断、超时、连接被重置）交给退避重连。

/// MySQL `ER_MASTER_FATAL_ERROR_READING_BINLOG` (1236)：请求的 binlog 位点已被清理，
/// 或文件不在索引中。这是不可通过重连恢复的致命错误，必须提示重建快照。
const ER_MASTER_FATAL_ERROR_READING_BINLOG: u16 = 1236;

/// 从任意错误链中提取 MySQL server 错误码。
/// mysql-replication 把底层 `mysql::Error::MySqlError` 透传在 `Error::Mysql` 里；
/// 同时兼容 sqlx 风格的 server error，避免遗漏不同来源的 1236。
pub(crate) fn mysql_server_code(error: &(dyn std::error::Error + 'static)) -> Option<u16> {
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
pub(crate) fn is_binlog_purged(error: &(dyn std::error::Error + 'static)) -> bool {
    mysql_server_code(error) == Some(ER_MASTER_FATAL_ERROR_READING_BINLOG)
        || error.to_string().contains("Could not find first log file name")
        || error.to_string().contains("binlog has been purged")
}

/// 生成 binlog purge 的致命错误，附带明确的恢复引导。
pub(crate) fn purged_position_error(file: &str, pos: u64, cause: &(dyn std::error::Error + 'static)) -> anyhow::Error {
    anyhow::anyhow!(
        "checkpoint binlog {file}:{pos} is no longer available (purged or rotated): {cause}. \
         The CDC worker has stopped to avoid an infinite reconnect loop. \
         Re-run `rillcdc snapshot` to rebuild from a full snapshot, \
         or pass `--from-pos <file>:<pos>` with a known valid position."
    )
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
}
