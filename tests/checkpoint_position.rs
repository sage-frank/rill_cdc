//! 位点校验的集成测试。
//!
//! 通过公开 API `rill_cdc::state::check_position` 调用，验证「库形态」可用：
//! purge 的位点、越界的位点都必须明确报错并给出恢复引导。

use rill_cdc::state::check_position;

fn logs() -> Vec<(String, u64)> {
    vec![
        ("binlog.000006".into(), 1024),
        ("binlog.000007".into(), 4096),
    ]
}

#[test]
fn accepts_valid_checkpoint_position() {
    assert!(check_position(&logs(), "binlog.000007", 2048).is_ok());
}

#[test]
fn rejects_purged_binlog() {
    let err = check_position(&logs(), "binlog.000005", 100).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("no longer available"));
    assert!(msg.contains("rill_cdc snapshot"));
}

#[test]
fn rejects_position_beyond_file_size() {
    let err = check_position(&logs(), "binlog.000007", 9999).unwrap_err();
    assert!(err.to_string().contains("beyond binlog"));
}
