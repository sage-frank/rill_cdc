//! 连接加密：把配置里的 `[tls]` 翻译成两条连接路径各自的 TLS 参数。
//!
//! 项目里有两种连接方式，二者必须保持一致，否则会出现「查询走 TLS、binlog 走明文」
//! 这种看起来加密了、实际没加密的情况：
//!
//! - `sqlx`：preflight / snapshot / 元数据查询
//! - `mysql`（阻塞）：binlog 流，经 `mysql-replication` 使用
//!
//! 因此 TLS 参数只在这里构造，两个连接点都从这里取。

use crate::config::{TlsConfig, TlsMode};
use anyhow::{Context, Result, bail};
use std::path::{Path, PathBuf};

/// 文件级校验：证书路径写错时应当在启动阶段失败，而不是等到 TLS 握手。
pub fn validate_files(tls: &TlsConfig) -> Result<()> {
    if !tls.enabled() {
        return Ok(());
    }
    for (label, path) in [
        ("tls.ca_file", &tls.ca_file),
        ("tls.cert_file", &tls.cert_file),
        ("tls.key_file", &tls.key_file),
    ] {
        if path.is_empty() {
            continue;
        }
        if !Path::new(path).is_file() {
            bail!("{label} does not exist or is not a file: {path}");
        }
    }
    Ok(())
}

/// sqlx 侧的 ssl-mode。
pub fn sqlx_ssl_mode(tls: &TlsConfig) -> sqlx::mysql::MySqlSslMode {
    use sqlx::mysql::MySqlSslMode;
    match tls.mode {
        TlsMode::Disabled => MySqlSslMode::Disabled,
        TlsMode::Required => MySqlSslMode::Required,
        TlsMode::VerifyCa => MySqlSslMode::VerifyCa,
        TlsMode::VerifyIdentity => MySqlSslMode::VerifyIdentity,
    }
}

/// binlog 侧的 `SslOpts`。`None` 表示不启用 TLS。
///
/// `mysql` crate 没有「优先加密、失败回退明文」的语义：给了 `SslOpts` 就强制握手，
/// 因此这里不做隐式降级——配置了加密就必须成功，否则连不上并报错。
pub fn ssl_opts(tls: &TlsConfig) -> Result<Option<mysql::SslOpts>> {
    if !tls.enabled() {
        return Ok(None);
    }
    let mut opts = mysql::SslOpts::default();
    match tls.mode {
        // 加密但不校验证书：能防被动窃听，不能防中间人。
        TlsMode::Required => {
            opts = opts.with_danger_accept_invalid_certs(true);
        }
        TlsMode::VerifyCa => {
            opts = opts.with_danger_skip_domain_validation(true);
            if !tls.ca_file.is_empty() {
                opts = opts.with_root_cert_path(Some(PathBuf::from(&tls.ca_file)));
            }
        }
        TlsMode::VerifyIdentity => {
            if !tls.ca_file.is_empty() {
                opts = opts.with_root_cert_path(Some(PathBuf::from(&tls.ca_file)));
            }
        }
        TlsMode::Disabled => unreachable!("guarded by enabled()"),
    }
    if !tls.cert_file.is_empty() {
        let identity =
            mysql::ClientIdentity::new(PathBuf::from(&tls.cert_file), PathBuf::from(&tls.key_file));
        opts = opts.with_client_identity(Some(identity));
    }
    Ok(Some(opts))
}

/// 校验实际生效的加密状态：`Ssl_cipher` 为空说明这条连接仍是明文。
///
/// 配置了 TLS 却因为证书路径被忽略、驱动未编译 TLS 支持等原因退回明文，
/// 单看配置是查不出来的，只能查服务端会话状态。
pub fn verify_handshake(tls: &TlsConfig, cipher: &str) -> Result<()> {
    if tls.enabled() && cipher.is_empty() {
        bail!(
            "tls.mode is {:?} but the connection reports an empty Ssl_cipher, \
             meaning it is still plaintext; check ca/cert/key paths and that the \
             server has TLS enabled (SHOW VARIABLES LIKE 'have_ssl')",
            tls.mode
        );
    }
    if !tls.enabled() && !cipher.is_empty() {
        tracing::warn!(
            target: "rill_cdc::tls",
            cipher,
            "connection is encrypted but tls.mode is disabled; consider setting \
             tls.mode = \"verify_identity\" to also validate the certificate"
        );
    }
    Ok(())
}

/// 给错误信息补一条排查提示，避免只报 `tls handshake failed`。
pub fn hint(error: &dyn std::error::Error) -> Option<String> {
    let text = error.to_string().to_lowercase();
    if text.contains("tls") || text.contains("ssl") || text.contains("certificate") {
        return Some(
            "TLS handshake failed: verify tls.mode, tls.ca_file and that the server \
             certificate covers the host you connect to"
                .into(),
        );
    }
    None
}

/// 连接前统一入口：文件校验 + 错误提示。
pub fn prepare(tls: &TlsConfig) -> Result<()> {
    validate_files(tls)
        .with_context(|| format!("tls.mode = {:?}", tls.mode))
        .map_err(|error| match hint(&*error) {
            Some(tip) => error.context(tip),
            None => error,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tls(mode: TlsMode) -> TlsConfig {
        TlsConfig {
            mode,
            ..Default::default()
        }
    }

    #[test]
    fn disabled_produces_no_ssl_opts() {
        assert!(ssl_opts(&tls(TlsMode::Disabled)).unwrap().is_none());
        assert!(!tls(TlsMode::Disabled).enabled());
    }

    #[test]
    fn required_enables_tls_without_verification() {
        // 只要给了 SslOpts 就会强制握手，这一条保证「配置了就不会退回明文」。
        assert!(ssl_opts(&tls(TlsMode::Required)).unwrap().is_some());
    }

    #[test]
    fn verify_modes_enable_tls() {
        for mode in [TlsMode::VerifyCa, TlsMode::VerifyIdentity] {
            assert!(ssl_opts(&tls(mode)).unwrap().is_some(), "mode {mode:?}");
        }
    }

    #[test]
    fn missing_ca_file_is_rejected() {
        let mut config = tls(TlsMode::VerifyIdentity);
        config.ca_file = "/nonexistent/rill_cdc-ca.pem".into();
        let err = validate_files(&config).unwrap_err().to_string();
        assert!(err.contains("does not exist"), "{err}");
    }

    #[test]
    fn disabled_mode_skips_file_checks() {
        let mut config = tls(TlsMode::Disabled);
        config.ca_file = "/nonexistent/ca.pem".into();
        validate_files(&config).unwrap();
    }

    #[test]
    fn empty_cipher_with_tls_enabled_fails() {
        assert!(verify_handshake(&tls(TlsMode::Required), "").is_err());
        assert!(verify_handshake(&tls(TlsMode::Required), "TLS_AES_256_GCM_SHA384").is_ok());
        // 明文配置 + 明文连接是正常的，不该报错。
        assert!(verify_handshake(&tls(TlsMode::Disabled), "").is_ok());
    }

    /// `MySqlSslMode` 没有实现 PartialEq，只能用 Debug 断言映射结果。
    #[test]
    fn sqlx_mode_mapping_matches_config() {
        for (mode, expected) in [
            (TlsMode::Disabled, "Disabled"),
            (TlsMode::Required, "Required"),
            (TlsMode::VerifyCa, "VerifyCa"),
            (TlsMode::VerifyIdentity, "VerifyIdentity"),
        ] {
            assert_eq!(format!("{:?}", sqlx_ssl_mode(&tls(mode))), expected);
        }
    }
}
