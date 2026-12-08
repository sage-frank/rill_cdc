//! DDL 处理决策：是否输出 raw SQL 事件、是否需要刷新元数据。
//!
//! 关键不变量：只有「表在同步范围内且成功解析出表名」才需要刷新元数据。
//! 非白名单表的 DDL、或表名解析失败的 DDL，必须继续消费后续事件——
//! 否则一条无关 DDL 就会让常驻进程静默退出（退出码 0，且无 error 日志）。

use crate::config::Config;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshRequest {
    pub schema: String,
    pub table: String,
    pub ddl_type: String,
    /// RENAME TABLE 的旧表（库名, 表名），刷新时一并从元数据中移除。
    pub old_table: Option<(String, String)>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum QueryKind {
    Begin,
    Commit,
    Rollback,
    Ddl(crate::ddl::DdlParse),
    Other,
}

pub(crate) fn classify_query(sql: &str) -> QueryKind {
    let cleaned = crate::ddl::strip_comments(sql);
    let upper = cleaned.trim_start().to_ascii_uppercase();
    if upper.starts_with("BEGIN") || upper.starts_with("START TRANSACTION") {
        return QueryKind::Begin;
    }
    if upper.starts_with("COMMIT") {
        return QueryKind::Commit;
    }
    if upper.starts_with("ROLLBACK") {
        return QueryKind::Rollback;
    }
    if let Some(parsed) = crate::ddl::parse_ddl(sql) {
        return QueryKind::Ddl(parsed);
    }
    QueryKind::Other
}

/// DDL 处理决策：是否输出 raw SQL 事件，以及是否需要重建 worker 刷新元数据。
///
/// 关键不变量：只有「表在同步范围内且成功解析出表名」才需要刷新元数据。
/// 非白名单表的 DDL、或表名解析失败的 DDL，必须继续消费后续事件——
/// 否则一条无关 DDL 就会让常驻进程静默退出（退出码 0，且无 error 日志）。
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct DdlDecision {
    pub emit_event: bool,
    pub refresh: Option<RefreshRequest>,
}

pub(crate) fn decide_ddl(
    config: &Config,
    ddl_schema: &str,
    ddl_type: &str,
    table: &Option<String>,
    old_table: Option<(String, String)>,
) -> DdlDecision {
    // 表名解析失败时保守输出 raw SQL，但无需（也无法）刷新具体表的元数据。
    let emit_event = table.is_none() || config.accepts(ddl_schema, table.as_deref().unwrap_or(""));
    let refresh = if emit_event {
        table.as_ref().map(|table| RefreshRequest {
            schema: ddl_schema.to_string(),
            table: table.clone(),
            ddl_type: ddl_type.to_string(),
            old_table,
        })
    } else {
        None
    };
    DdlDecision {
        emit_event,
        refresh,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn classify_ddl_and_transactions() {
        assert_eq!(classify_query("BEGIN"), QueryKind::Begin);
        assert_eq!(classify_query("COMMIT"), QueryKind::Commit);
        assert_eq!(classify_query("ROLLBACK"), QueryKind::Rollback);
        match classify_query("ALTER TABLE `t_order` ADD COLUMN c INT") {
            QueryKind::Ddl(p) => {
                assert_eq!(p.ddl_type, "alter_table");
                assert_eq!(p.table.as_deref(), Some("t_order"));
            }
            other => panic!("expected Ddl, got {other:?}"),
        }
        match classify_query("/* hint */ CREATE TABLE IF NOT EXISTS `demo`.`t_order` (id INT)") {
            QueryKind::Ddl(p) => {
                assert_eq!(p.ddl_type, "create_table");
                assert_eq!(p.schema.as_deref(), Some("demo"));
                assert_eq!(p.table.as_deref(), Some("t_order"));
            }
            other => panic!("expected Ddl, got {other:?}"),
        }
        assert_eq!(classify_query("SELECT 1"), QueryKind::Other);
    }

    #[test]
    fn unrelated_ddl_keeps_worker_running() {
        let mut config = Config::default();
        config.selection = crate::config::Selection::Include {
            schemas: vec!["demo".into()],
            tables: vec![crate::config::TableSelector {
                schema: "demo".into(),
                table: "t_menus".into(),
            }],
        };

        // 非白名单表的 DDL：不输出、不刷新 → 不退出 worker
        let d = decide_ddl(&config, "demo", "alter_table", &Some("t_user".into()), None);
        assert_eq!(
            d,
            DdlDecision {
                emit_event: false,
                refresh: None
            }
        );

        // 其他 schema 的 DDL：不输出、不刷新 → 不退出 worker
        let d = decide_ddl(
            &config,
            "other_db",
            "alter_table",
            &Some("t_menus".into()),
            None,
        );
        assert_eq!(
            d,
            DdlDecision {
                emit_event: false,
                refresh: None
            }
        );

        // 白名单表的 DDL：输出 + 刷新 → 退出 worker 以重建流
        let d = decide_ddl(
            &config,
            "demo",
            "alter_table",
            &Some("t_menus".into()),
            None,
        );
        assert!(d.emit_event);
        assert_eq!(
            d.refresh,
            Some(RefreshRequest {
                schema: "demo".into(),
                table: "t_menus".into(),
                ddl_type: "alter_table".into(),
                old_table: None,
            })
        );

        // 表名解析失败（如 CREATE DATABASE）：保守输出 raw SQL，但不刷新 → 不退出 worker
        let d = decide_ddl(&config, "demo", "unknown", &None, None);
        assert_eq!(
            d,
            DdlDecision {
                emit_event: true,
                refresh: None
            }
        );

        // RENAME TABLE：新表名必须在白名单内才会触发 refresh，且携带旧表供 run() 清理。
        let d = decide_ddl(
            &config,
            "demo",
            "rename_table",
            &Some("t_menus".into()),
            Some(("demo".into(), "t_old".into())),
        );
        assert!(d.emit_event);
        assert_eq!(
            d.refresh.unwrap().old_table,
            Some(("demo".into(), "t_old".into()))
        );
    }
}
