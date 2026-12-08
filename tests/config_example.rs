//! 守住配置模板：`config.example.toml` 必须能被真实解析器完整接受。
//!
//! 模板是用户复制后的第一份文件，一旦字段拼错或漏段，用户拿到的报错会指向
//! 模板本身而不是自己的改动，非常难排查。这里用与线上完全相同的 `Config::read`
//! 走一遍，把问题挡在 CI。

use rill_cdc::config::Config;
use std::path::Path;

#[test]
fn example_config_is_loadable() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.toml");
    let config = Config::read(&path).expect("config.example.toml 必须能被解析");

    assert_eq!(config.source_id, "demo");
    assert_eq!(config.url_env, "RILLCDC_MYSQL_URL");
    assert!(config.accepts("demo", "t_order"));
    assert!(!config.accepts("other_db", "t_order"));
    // 读超时必须大于 crate 内置 30 秒心跳，否则空闲时会误判断线。
    assert!(config.runtime.read_timeout_secs > 30);
}
