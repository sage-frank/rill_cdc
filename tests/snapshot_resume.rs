//! 快照续传的进度模型：完成判定、旧文件兼容、表键解析。
//!
//! 这些是崩溃恢复的核心判定，错了要么永远不续传、要么把已完成的表重导一遍，
//! 因此单独覆盖。

use rill_cdc::state::{BootstrapState, TableProgress, split_table_key};

fn bootstrap(tables: &[&str], progress: &[(&str, bool, Option<&str>)]) -> BootstrapState {
    let mut state = BootstrapState {
        source_id: "demo".into(),
        snapshot_id: "snap-1".into(),
        watermark_file: "binlog.000007".into(),
        watermark_pos: 483201,
        tables: tables.iter().map(|t| t.to_string()).collect(),
        progress: Default::default(),
    };
    for (key, done, last_pk) in progress {
        state.progress.insert(
            (*key).to_string(),
            TableProgress {
                last_pk: last_pk.map(|p| p.to_string()),
                rows: if *done { 100 } else { 42 },
                done: *done,
            },
        );
    }
    state
}

#[test]
fn completed_when_every_table_is_done() {
    let state = bootstrap(
        &["demo.t_a", "demo.t_b"],
        &[("demo.t_a", true, Some("9")), ("demo.t_b", true, Some("3"))],
    );
    assert!(state.is_complete());
}

#[test]
fn incomplete_when_any_table_is_pending() {
    let state = bootstrap(
        &["demo.t_a", "demo.t_b"],
        &[
            ("demo.t_a", true, Some("9")),
            ("demo.t_b", false, Some("7")),
        ],
    );
    assert!(!state.is_complete(), "one unfinished table must block");
}

/// 一条记录都没有时不能算完成，否则空表列表会被当成「已经导完」直接跳过。
#[test]
fn empty_table_list_is_not_complete() {
    assert!(!bootstrap(&[], &[]).is_complete());
}

/// 表清单里有、但进度里没有（旧版本文件或手工编辑）：视为未开始。
#[test]
fn table_without_progress_is_not_complete() {
    let state = bootstrap(&["demo.t_a"], &[]);
    assert!(!state.is_complete());
    let progress = state.progress_of("demo.t_a");
    assert_eq!(progress.rows, 0);
    assert!(progress.last_pk.is_none());
    assert!(!progress.done);
}

/// 0.2.0 之前的 bootstrap 文件没有 progress 字段，必须能读成「全部未开始」。
#[test]
fn legacy_bootstrap_without_progress_parses() {
    let json = r#"{
        "source_id": "demo",
        "snapshot_id": "snap-legacy",
        "watermark_file": "binlog.000007",
        "watermark_pos": 12345,
        "tables": ["demo.t_order"]
    }"#;
    let state: BootstrapState = serde_json::from_str(json).expect("legacy file must parse");
    assert_eq!(state.tables.len(), 1);
    assert!(state.progress.is_empty());
    assert!(!state.is_complete());
}

#[test]
fn progress_roundtrips_through_json() {
    let state = bootstrap(&["demo.t_a"], &[("demo.t_a", false, Some("42"))]);
    let text = serde_json::to_string(&state).unwrap();
    let back: BootstrapState = serde_json::from_str(&text).unwrap();
    let progress = back.progress_of("demo.t_a");
    assert_eq!(progress.last_pk.as_deref(), Some("42"));
    assert_eq!(progress.rows, 42);
    assert!(!progress.done);
}

#[test]
fn table_key_splits_on_last_dot() {
    assert_eq!(
        split_table_key("demo.t_order"),
        Some(("demo".into(), "t_order".into()))
    );
    // 表名自身含点号时必须从右侧切分，否则 schema 会被截错。
    assert_eq!(
        split_table_key("demo.my.table"),
        Some(("demo.my".into(), "table".into()))
    );
    assert_eq!(split_table_key("no_schema"), None);
}
