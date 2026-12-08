mod checkpoint;
mod config;
mod ddl;
mod gtid;
mod incremental;
mod metrics;
mod model;
mod preflight;
mod schema;
mod sink;
mod snapshot;
mod temporal;
mod txn_buffer;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use config::{Config, StartMode};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "rillcdc", version, about = "Rust MySQL CDC tool")]
struct Args {
    #[arg(short, long, default_value = "config.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Preflight,
    Snapshot,
    Run {
        #[arg(long)]
        from_pos: Option<String>,
        #[arg(long)]
        from_gtid: Option<String>,
        #[arg(long)]
        reset_state: bool,
        #[arg(long)]
        once: bool,
    },
}

fn parse_pos(raw: &str) -> Result<(String, u64)> {
    let (file, pos) = raw
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("invalid --from-pos format, expected file:pos"))?;
    if file.is_empty() {
        bail!("binlog file must not be empty");
    }
    let pos = pos
        .parse::<u64>()
        .with_context(|| format!("invalid binlog position {pos}"))?;
    Ok((file.into(), pos))
}

/// 纯逻辑：校验给定位点是否仍在可用 binlog 集合内。抽出来便于单测覆盖 purge 场景。
fn check_position(logs: &[(String, u64)], file: &str, pos: u64) -> Result<()> {
    let available = logs.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>();
    let size = logs
        .iter()
        .find(|(name, _)| name == file)
        .map(|(_, size)| *size)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "checkpoint binlog {file} is no longer available (purged or rotated); \
                 available binlogs: {:?}. Re-run `rillcdc snapshot` to rebuild from a full snapshot, \
                 or pass `--from-pos` to start from a known position.",
                available
            )
        })?;
    if pos > size {
        bail!(
            "checkpoint position {pos} is beyond binlog {file} size {size}; \
             the checkpoint may be corrupt. Re-run `rillcdc snapshot` or pass `--from-pos`."
        );
    }
    Ok(())
}

async fn validate_pos(pool: &sqlx::mysql::MySqlPool, file: &str, pos: u64) -> Result<()> {
    let logs = schema::fetch_binary_logs(pool).await?;
    check_position(&logs, file, pos)
}

fn backup_file_if_exists(path: &str) -> Result<()> {
    let path = Path::new(path);
    if path.exists() {
        let backup = path.with_extension("json.bak");
        std::fs::copy(path, &backup)
            .with_context(|| format!("backup state file to {}", backup.display()))?;
        tracing::info!(target: "rill_cdc::state", path = %backup.display(), "state backed up");
    }
    Ok(())
}

/// `--reset-state`：备份并删除全部状态文件（checkpoint、GTID、bootstrap）。
/// 删除 bootstrap 会强制下一次 snapshot 生成新的 snapshot_id，避免重复快照复用
/// 旧 ID 造成下游 event_id 冲突。删除后由 start 模式重新决定起点。
fn reset_state_files(config: &Config) -> Result<()> {
    for path in [
        &config.state_file,
        &config.gtid_file,
        &config.bootstrap_file,
    ] {
        backup_file_if_exists(path)?;
        match std::fs::remove_file(path) {
            Ok(()) => {
                tracing::info!(target: "rill_cdc::state", path = %path, "removed for reset")
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(anyhow::anyhow!("remove {path} for reset: {error}"));
            }
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let args = Args::parse();
    let config = Config::read(&args.config)?;
    let pool = preflight::connect(&config).await?;
    let metrics = metrics::from_config(&config.metrics)?;

    // Ctrl+C（Windows/macOS/Linux）与 SIGTERM（Unix）统一转成停止标志。
    let stop = Arc::new(AtomicBool::new(false));
    let ctrl_stop = Arc::clone(&stop);
    tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {
                tracing::info!(target: "rill_cdc::shutdown", "shutdown signal received");
                ctrl_stop.store(true, Ordering::Relaxed);
            }
            Err(e) => tracing::warn!(target: "rill_cdc::shutdown", error = %e, "ctrl_c listener failed"),
        }
    });
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let term_stop = Arc::clone(&stop);
        let mut sigterm = signal(SignalKind::terminate())
            .context("register SIGTERM handler")?;
        tokio::spawn(async move {
            if sigterm.recv().await.is_some() {
                tracing::info!(target: "rill_cdc::shutdown", "SIGTERM received");
                term_stop.store(true, Ordering::Relaxed);
            }
        });
    }

    match args.command {
        Command::Preflight => {
            preflight::run_preflight(&config, &pool).await?;
        }
        Command::Snapshot => {
            preflight::run_preflight(&config, &pool).await?;
            let mut sink = sink::JsonlSink::open(&config.output)?;
            snapshot::run_snapshot(&config, &mut sink).await?;
        }
        Command::Run {
            from_pos,
            from_gtid,
            reset_state,
            once,
        } => {
            preflight::run_preflight(&config, &pool).await?;
            if reset_state {
                reset_state_files(&config)?;
            }

            // GTID 模式必须显式确认，且源库需开启 gtid_mode。
            let gtid_target = match from_gtid.as_deref() {
                Some(raw) => Some(raw.to_string()),
                None if config.start.mode == StartMode::Gtid => {
                    Some(config.start.gtid.clone().ok_or_else(|| {
                        anyhow::anyhow!("start.gtid is required for gtid mode, or pass --from-gtid")
                    })?)
                }
                None => None,
            };
            if gtid_target.is_some() {
                let vars = schema::fetch_variables(&pool).await?;
                let mode = vars.get("gtid_mode").map(String::as_str).unwrap_or("OFF");
                if !mode.eq_ignore_ascii_case("ON") {
                    bail!(
                        "--from-gtid requires gtid_mode=ON on the source, current value is {mode}"
                    );
                }
            }

            if config.start.mode == StartMode::Snapshot && from_pos.is_none() && gtid_target.is_none()
            {
                let mut sink = sink::JsonlSink::open(&config.output)?;
                snapshot::run_snapshot(&config, &mut sink).await?;
            }

            // GTID -> file/pos 映射（底层 crate 仅支持 COM_BINLOG_DUMP）。
            // 多 GTID set 场景：逐个映射并取最靠前的位置作为起点，确保不漏掉任何事务；
            // 若全部尚未产生，则从当前末尾启动等待。
            let gtid_pos = if let Some(gtid) = &gtid_target {
                let normalized = gtid::normalize_gtid_set(gtid)?;
                let mut candidates: Vec<(String, u64, String)> = Vec::new(); // (file, pos, gtid)
                for item in &normalized {
                    if let Some((file, pos)) = schema::gtid_to_position(&pool, item).await? {
                        candidates.push((file, pos, item.clone()));
                    }
                }
                if candidates.is_empty() {
                    tracing::warn!(target: "rill_cdc::gtid", gtid = %gtid, "no GTID found in existing binlogs; starting from current end");
                    Some(schema::fetch_master_status(&pool).await?)
                } else {
                    // 按 binlog 文件名 + 位点排序，取最早的事务起点。
                    candidates.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
                    let (file, pos, matched_gtid) = candidates.remove(0);
                    tracing::info!(target: "rill_cdc::gtid", gtid = %matched_gtid, file = %file, pos = pos, total = normalized.len(), "mapped GTID set to earliest binlog position");
                    Some((file, pos))
                }
            } else {
                None
            };

            let explicit_pos = match from_pos {
                Some(raw) => Some(parse_pos(&raw)?),
                None if gtid_pos.is_some() => gtid_pos,
                None if config.start.mode == StartMode::Manual => {
                    let file = config.start.file.clone().ok_or_else(|| {
                        anyhow::anyhow!("start.file is required for manual mode")
                    })?;
                    let pos = config.start.pos.ok_or_else(|| {
                        anyhow::anyhow!("start.pos is required for manual mode")
                    })?;
                    Some((file, pos))
                }
                // end 模式：从当前 binlog 末尾开始（跳过历史）。reset 已删除旧 state，
                // 这里重新取 master status 作为起点，二者语义一致，不再互相抵消。
                None if config.start.mode == StartMode::End => {
                    Some(schema::fetch_master_status(&pool).await?)
                }
                None => None,
            };

            let has_explicit_pos = explicit_pos.is_some();
            let state = if let Some((file, pos)) = explicit_pos {
                validate_pos(&pool, &file, pos).await?;
                let metas = preflight::table_metadata(&pool, &config).await?;
                let tables = metas.into_iter().map(|(_, _, meta)| meta).collect();
                let state = checkpoint::new_state(&config, &file, pos, tables);
                checkpoint::save_state(&state, &config.state_file)?;
                tracing::info!(target: "rill_cdc::state", file = %file, pos = pos, "state initialized");
                state
            } else {
                checkpoint::load_state(&config.state_file)?.ok_or_else(|| {
                    anyhow::anyhow!("no checkpoint found; run `rillcdc snapshot` or pass --from-pos")
                })?
            };
            if state.source_id != config.source_id {
                bail!(
                    "checkpoint belongs to source {} but config uses {}",
                    state.source_id,
                    config.source_id
                );
            }
            // saved 模式从 state 续传：启动前确认位点未被 binlog purge 清理。
            if !has_explicit_pos {
                validate_pos(&pool, &state.file, state.position).await?;
            }

            let gtid_state = gtid::load_gtid_state(&config.gtid_file)?;
            let mut gtid_state = gtid_state;
            if let Some(target) = &gtid_target {
                gtid_state.executed_set = gtid::normalize_gtid_set(target)?.join(",");
                gtid::save_gtid_state(&gtid_state, &config.gtid_file)?;
            }

            let sink = sink::JsonlSink::open(&config.output)?;
            incremental::run(&config, state, gtid_state, sink, &pool, once, stop, metrics)
                .await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(msg.contains("rillcdc snapshot"));
    }

    #[test]
    fn rejects_position_beyond_file_size() {
        let err = check_position(&logs(), "binlog.000007", 9999).unwrap_err();
        assert!(err.to_string().contains("beyond binlog"));
    }
}
