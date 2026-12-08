//! 锁定 `event_id` 的生成契约。
//!
//! UUID v5 的输出完全由「命名空间字符串 + 输入串」决定。这里用固定向量把两者钉住：
//! 一旦有人改动拼接顺序或命名空间段号，测试立刻失败——因为这种改动会让全部历史
//! `event_id` 失效，属于必须显式评审的破坏性变更，而不是随手可做的重构。
//!
//! 若要升级命名空间（例如 v1 → v2 配合输入格式调整），需同时更新本文件的向量，
//! 并在 `docs/downstream.md` 记录不兼容说明。

use rill_cdc::model::{ddl_event_id, row_event_id, snapshot_event_id};

#[test]
fn row_event_id_vector_is_stable() {
    assert_eq!(
        row_event_id(
            "demo",
            "incremental",
            "binlog.000001",
            100,
            0,
            "insert",
            "1"
        ),
        "3361c331-cfa5-52ec-a978-d629e7467864"
    );
}

#[test]
fn ddl_event_id_vector_is_stable() {
    assert_eq!(
        ddl_event_id("demo", "binlog.000001", 200, "alter table t add c int"),
        "8baf62d5-a996-594f-a1ea-b184c6fae59b"
    );
}

#[test]
fn snapshot_event_id_vector_is_stable() {
    assert_eq!(
        snapshot_event_id("demo", "snap-1", "demo", "t_order", "7"),
        "8770b05c-b7b9-5729-8a94-bf0a0b0a633e"
    );
}
