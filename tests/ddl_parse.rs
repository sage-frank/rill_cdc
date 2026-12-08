//! DDL 解析的集成测试：只依赖公开 API，不触碰数据库。

use rill_cdc::ddl::{parse_ddl, split_statements, strip_comments};

#[test]
fn strips_comments_but_keeps_markers_inside_strings() {
    assert_eq!(strip_comments("/* c */ SELECT 1"), " SELECT 1");
    assert!(strip_comments("SELECT '--not a comment'").contains("--not a comment"));
}

#[test]
fn picks_first_ddl_from_multi_statement() {
    let parsed = parse_ddl("BEGIN; ALTER TABLE `t_order` ADD COLUMN c INT; COMMIT;").unwrap();
    assert_eq!(parsed.ddl_type, "alter_table");
    assert_eq!(parsed.table.as_deref(), Some("t_order"));
    // 末尾空语句被丢弃，只保留 2 条
    assert_eq!(split_statements("a; b;").len(), 2);
}

#[test]
fn rename_table_keeps_both_old_and_new_name() {
    let parsed = parse_ddl("RENAME TABLE `t_old` TO `t_new`").unwrap();
    assert_eq!(parsed.ddl_type, "rename_table");
    assert_eq!(parsed.table.as_deref(), Some("t_new"));
    assert_eq!(
        parsed.old_table,
        Some((None, "t_old".to_string()))
    );
}
