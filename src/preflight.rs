//! 上线前自检。
//!
//! 目标是「把静默失效提前变成显式失败」：源库的若干变量一旦不利，工具会照常运行
//! 但产出空流或残缺行，日志里只有心跳——这比直接报错危险得多。因此这里对每个
//! 已知的致命开关做硬校验，对「不致命但会降低可观测性」的配置给 WARN。

use crate::config::{Config, TlsMode};
use crate::source::conn::fetch_variables;
use crate::source::metadata::{fetch_table_meta, fetch_tables_in_scope};
use anyhow::{Context, Result, bail};
use mysql_canal::TableMeta;
use sqlx::mysql::MySqlPool;
use sqlx::mysql::MySqlPoolOptions;
use std::collections::HashMap;
use std::time::Duration;

pub async fn connect(config: &Config) -> Result<MySqlPool> {
    let options = crate::source::conn::connect_options(config)?;
    let pool = MySqlPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(options)
        .await
        .with_context(|| {
            format!(
                "connect to MySQL (tls.mode = {:?}); if the server requires TLS, set \
                 [tls] mode and ca_file in config.toml",
                config.tls.mode
            )
        })?;
    Ok(pool)
}

/// 读取当前会话的加密套件。空字符串表示连接仍为明文。
async fn fetch_ssl_cipher(pool: &MySqlPool) -> Result<String> {
    let row = sqlx::query("SHOW SESSION STATUS LIKE 'Ssl_cipher'")
        .fetch_optional(pool)
        .await
        .context("query Ssl_cipher status")?;
    match row {
        Some(row) => Ok(crate::source::conn::decode_opt_text(&row, 1)?.unwrap_or_default()),
        None => Ok(String::new()),
    }
}

fn var<'a>(vars: &'a HashMap<String, String>, key: &str) -> &'a str {
    vars.get(key).map(String::as_str).unwrap_or("")
}

/// 校验源库变量。返回的 `Vec<String>` 是非致命告警，由调用方记录日志。
///
/// 抽成纯函数（不碰 IO）以便用构造的 map 覆盖各种配置组合——这些分支在真实库上
/// 很难逐一复现。
pub fn check_server_variables(
    vars: &HashMap<String, String>,
    expected_row_image: &str,
    tls_mode: TlsMode,
) -> Result<Vec<String>> {
    let mut warnings = Vec::new();
    let tls_enabled = tls_mode.enabled();

    let log_bin = if var(vars, "log_bin").is_empty() {
        "OFF"
    } else {
        var(vars, "log_bin")
    };
    if !matches!(log_bin.to_ascii_uppercase().as_str(), "ON" | "1") {
        bail!("log_bin is {log_bin}; enable binary logging with binlog_format=ROW");
    }

    let format = var(vars, "binlog_format");
    if !format.eq_ignore_ascii_case("ROW") {
        bail!("binlog_format is {format}; ROW is required");
    }

    let image = var(vars, "binlog_row_image");
    if !image.eq_ignore_ascii_case(expected_row_image) {
        bail!("binlog_row_image is {image}, config expects {expected_row_image}");
    }

    // 事务压缩：ON 时所有事务被压成 TRANSACTION_PAYLOAD，本构建无法解压，
    // 运行期会直接终止。提前拦下，避免运维把它当成工具崩溃。
    let compression = var(vars, "binlog_transaction_compression");
    if matches!(
        compression.to_ascii_uppercase().as_str(),
        "ON" | "1" | "TRUE"
    ) {
        bail!(
            "binlog_transaction_compression is {compression}; compressed transactions cannot be \
             decoded by this build and every row change would be lost. \
             Set binlog_transaction_compression=OFF on the source, then re-run `rill_cdc snapshot`."
        );
    }

    // 部分 JSON 更新：开启后 UPDATE 事件只带 diff，行镜像不完整，解码会静默出错。
    let value_options = var(vars, "binlog_row_value_options");
    if value_options.to_ascii_uppercase().contains("PARTIAL_JSON") {
        bail!(
            "binlog_row_value_options is {value_options}; PARTIAL_JSON makes UPDATE events carry \
             only a JSON diff, so row images cannot be reconstructed. \
             Set binlog_row_value_options='' on the source."
        );
    }

    // MINIMAL 下 binlog 不带列名与符号位，元数据完全依赖 information_schema。
    // 功能可用，但少了一层交叉校验，列变更后更难发现偏差。
    let row_metadata = var(vars, "binlog_row_metadata");
    if !row_metadata.eq_ignore_ascii_case("FULL") {
        let shown = if row_metadata.is_empty() {
            "<unset>"
        } else {
            row_metadata
        };
        warnings.push(format!(
            "binlog_row_metadata is {shown} (recommended: FULL); column names and \
             signedness are not carried in the binlog, so metadata mismatches can only be \
             detected via information_schema"
        ));
    }

    // 强制 TLS：源库拒绝明文连接（error 3159）。只有配置了 TLS 才能通过。
    let secure_transport = matches!(
        var(vars, "require_secure_transport")
            .to_ascii_uppercase()
            .as_str(),
        "ON" | "1" | "TRUE"
    );
    if secure_transport && !tls_enabled {
        bail!(
            "require_secure_transport is ON but [tls] mode is \"disabled\"; the replication \
             connection would be rejected (error 3159). Set tls.mode = \"verify_identity\" \
             (and tls.ca_file if the server uses a private CA) in config.toml."
        );
    }
    // TLS 已配置时不该再提示「必须配置 TLS」，那只会制造噪音。
    // 真正值得提醒的是 required 档位不校验证书：加密了，但不防中间人。
    if secure_transport && tls_mode == TlsMode::Required {
        warnings.push(
            "require_secure_transport is ON and [tls] mode is \"required\": traffic is \
             encrypted but the server certificate is not verified, so a man-in-the-middle \
             can impersonate the source. Use \"verify_ca\" or \"verify_identity\" in production."
                .to_string(),
        );
    }

    // binlog 保留期决定「停机多久后位点仍可续传」。
    if let Ok(seconds) = var(vars, "binlog_expire_logs_seconds").parse::<u64>()
        && seconds > 0
        && seconds < 86_400
    {
        warnings.push(format!(
            "binlog_expire_logs_seconds is {seconds} (< 1 day); checkpoints older than that \
             will be purged and require a fresh snapshot"
        ));
    }

    Ok(warnings)
}

pub async fn run_preflight(config: &Config, pool: &MySqlPool) -> Result<()> {
    let vars = fetch_variables(pool).await?;
    let expected = match config.row_image {
        crate::config::RowImage::Minimal => "MINIMAL",
        crate::config::RowImage::Full => "FULL",
    };
    // 配置了加密就必须真的加密：只看配置无法发现「证书路径被忽略、驱动退回明文」。
    let cipher = fetch_ssl_cipher(pool).await?;
    crate::source::tls::verify_handshake(&config.tls, &cipher)?;
    if !cipher.is_empty() {
        tracing::info!(target: "rill_cdc::preflight", cipher = %cipher, "connection is encrypted");
    }
    for warning in check_server_variables(&vars, expected, config.tls.mode)? {
        tracing::warn!(target: "rill_cdc::preflight", "{warning}");
    }
    if let Some(server_id) = vars.get("server_id")
        && server_id.parse::<u32>().ok() == Some(config.server_id)
    {
        bail!(
            "server_id {} conflicts with upstream server",
            config.server_id
        );
    }

    let tables = fetch_tables_in_scope(pool, config).await?;
    if tables.is_empty() {
        bail!("no tables selected; check selection config");
    }
    let include_mode = matches!(config.selection, crate::config::Selection::Include { .. });
    for (schema, table) in &tables {
        if let Err(error) = fetch_table_meta(pool, schema, table).await {
            if include_mode {
                return Err(error);
            }
            tracing::warn!(
                target: "rill_cdc::preflight",
                table = %format!("{schema}.{table}"),
                %error,
                "skip table without supported primary key in all mode"
            );
        }
    }
    tracing::info!(
        target: "rill_cdc::preflight",
        source_id = %config.source_id,
        tables = tables.len(),
        "preflight passed"
    );
    Ok(())
}

pub async fn table_metadata(
    pool: &MySqlPool,
    config: &Config,
) -> Result<Vec<(String, String, TableMeta)>> {
    let tables = fetch_tables_in_scope(pool, config).await?;
    let mut out = Vec::new();
    let include_mode = matches!(config.selection, crate::config::Selection::Include { .. });
    for (schema, table) in tables {
        match fetch_table_meta(pool, &schema, &table).await {
            Ok(meta) => out.push((schema, table, meta)),
            Err(error) if !include_mode => {
                tracing::warn!(
                    target: "rill_cdc::metadata",
                    table = %format!("{schema}.{table}"),
                    %error,
                    "skip table without supported primary key"
                );
            }
            Err(error) => return Err(error),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    /// 基线：真实库的常见配置（8.0.45 默认值 + ROW/FULL）。
    fn baseline() -> HashMap<String, String> {
        vars(&[
            ("log_bin", "ON"),
            ("binlog_format", "ROW"),
            ("binlog_row_image", "FULL"),
            ("binlog_transaction_compression", "OFF"),
            ("binlog_row_value_options", ""),
            ("binlog_row_metadata", "FULL"),
            ("require_secure_transport", "OFF"),
            ("binlog_expire_logs_seconds", "2592000"),
        ])
    }

    #[test]
    fn clean_source_passes_without_warnings() {
        let warnings = check_server_variables(&baseline(), "FULL", TlsMode::Disabled).unwrap();
        assert!(warnings.is_empty(), "unexpected warnings: {warnings:?}");
    }

    /// 压缩事务是运行时 fatal，必须在这里就拦住。
    #[test]
    fn transaction_compression_is_rejected() {
        let mut v = baseline();
        v.insert("binlog_transaction_compression".into(), "ON".into());
        let err = check_server_variables(&v, "FULL", TlsMode::Disabled)
            .unwrap_err()
            .to_string();
        assert!(err.contains("binlog_transaction_compression"));
        assert!(err.contains("snapshot"));
    }

    #[test]
    fn partial_json_is_rejected() {
        let mut v = baseline();
        v.insert("binlog_row_value_options".into(), "PARTIAL_JSON".into());
        let err = check_server_variables(&v, "FULL", TlsMode::Disabled)
            .unwrap_err()
            .to_string();
        assert!(err.contains("PARTIAL_JSON"));
    }

    #[test]
    fn require_secure_transport_is_rejected() {
        let mut v = baseline();
        v.insert("require_secure_transport".into(), "ON".into());
        let err = check_server_variables(&v, "FULL", TlsMode::Disabled)
            .unwrap_err()
            .to_string();
        assert!(err.contains("3159"));
        assert!(err.contains("tls.mode"));
    }

    /// 配了严格档位的 TLS 就不该有任何 require_secure_transport 相关提示：
    /// 源库要求加密、客户端也验证了证书，这里没有任何遗留风险。
    #[test]
    fn require_secure_transport_is_silent_when_tls_verifies() {
        let mut v = baseline();
        v.insert("require_secure_transport".into(), "ON".into());
        let warnings = check_server_variables(&v, "FULL", TlsMode::VerifyIdentity).unwrap();
        assert!(
            !warnings
                .iter()
                .any(|w| w.contains("require_secure_transport")),
            "no TLS warning expected once certificates are verified, got {warnings:?}"
        );
    }

    /// required 档位：流量加密了，但证书不校验，中间人可以冒充源库，必须提示。
    #[test]
    fn require_secure_transport_warns_when_cert_not_verified() {
        let mut v = baseline();
        v.insert("require_secure_transport".into(), "ON".into());
        let warnings = check_server_variables(&v, "FULL", TlsMode::Required).unwrap();
        let hit = warnings
            .iter()
            .find(|w| w.contains("require_secure_transport"))
            .expect("expected a warning for unverified certificates");
        assert!(hit.contains("man-in-the-middle"), "unexpected text: {hit}");
    }

    #[test]
    fn row_image_mismatch_is_rejected() {
        let mut v = baseline();
        v.insert("binlog_row_image".into(), "MINIMAL".into());
        let err = check_server_variables(&v, "FULL", TlsMode::Disabled)
            .unwrap_err()
            .to_string();
        assert!(err.contains("binlog_row_image"));
    }

    #[test]
    fn log_bin_off_is_rejected() {
        let mut v = baseline();
        v.insert("log_bin".into(), "OFF".into());
        assert!(check_server_variables(&v, "FULL", TlsMode::Disabled).is_err());
        // 变量缺失等价于 OFF（MariaDB/部分托管实例不返回该变量）。
        v.remove("log_bin");
        assert!(check_server_variables(&v, "FULL", TlsMode::Disabled).is_err());
    }

    /// MINIMAL 元数据不致命，但必须留下可追溯的告警。
    #[test]
    fn minimal_row_metadata_warns() {
        let mut v = baseline();
        v.insert("binlog_row_metadata".into(), "MINIMAL".into());
        let warnings = check_server_variables(&v, "FULL", TlsMode::Disabled).unwrap();
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("binlog_row_metadata"));
    }

    #[test]
    fn short_binlog_retention_warns() {
        let mut v = baseline();
        v.insert("binlog_expire_logs_seconds".into(), "3600".into());
        let warnings = check_server_variables(&v, "FULL", TlsMode::Disabled).unwrap();
        assert!(
            warnings
                .iter()
                .any(|w| w.contains("binlog_expire_logs_seconds"))
        );
    }
}
