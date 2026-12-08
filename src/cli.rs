//! 命令行入口：参数解析、子命令编排、启动前状态准备。
//!
//! 这里只做「解析 + 编排」，不实现业务：位点校验在 `state`，元数据在 `source`，
//! 增量读循环在 `pipeline`。

use crate::config::{Config, StartMode};
use crate::decode::gtid_set as gtid;
use crate::{metrics, pipeline, preflight, sink, snapshot, source};
use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tracing_subscriber::EnvFilter;

/// `--version` 的完整信息：语义版本 + 构建时所在提交。
///
/// SHA 由 `build.rs` 注入，缺失时回落为 `unknown`（例如从源码包构建）。
const VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (",
    env!("RILL_CDC_BUILD_SHA"),
    ")"
);

#[derive(Debug, Parser)]
#[command(name = "rill_cdc", version = VERSION, about = "Rust MySQL CDC tool")]
struct Args {
    #[arg(short, long, default_value = "config.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Preflight,
    Snapshot {
        /// 忽略 bootstrap 里记录的进度，从头重新导出（会生成新的 snapshot_id，下游会看到一批 event_id 不同的重复存量事件）。
        #[arg(long)]
        restart_snapshot: bool,
    },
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

async fn validate_pos(pool: &sqlx::mysql::MySqlPool, file: &str, pos: u64) -> Result<()> {
    let logs = source::conn::fetch_binary_logs(pool).await?;
    crate::state::check_position(&logs, file, pos)
}

#[tokio::main]
pub async fn run() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let config = Config::read(&args.config)?;
    // 证书路径错误在连接前就要暴露，否则报出来的是难以定位的握手失败。
    crate::source::tls::prepare(&config.tls)?;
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
            Err(e) => {
                tracing::warn!(target: "rill_cdc::shutdown", error = %e, "ctrl_c listener failed")
            }
        }
    });
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let term_stop = Arc::clone(&stop);
        let mut sigterm = signal(SignalKind::terminate()).context("register SIGTERM handler")?;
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
        Command::Snapshot { restart_snapshot } => {
            preflight::run_preflight(&config, &pool).await?;
            let mut sink = sink::JsonlSink::open(&config.output, metrics.as_ref().clone())?;
            snapshot::run_snapshot(&config, &mut sink, restart_snapshot).await?;
        }
        Command::Run {
            from_pos,
            from_gtid,
            reset_state,
            once,
        } => {
            preflight::run_preflight(&config, &pool).await?;
            if reset_state {
                crate::state::reset_state_files(&config)?;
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
                let vars = source::conn::fetch_variables(&pool).await?;
                let mode = vars.get("gtid_mode").map(String::as_str).unwrap_or("OFF");
                if !mode.eq_ignore_ascii_case("ON") {
                    bail!(
                        "--from-gtid requires gtid_mode=ON on the source, current value is {mode}"
                    );
                }
            }

            if config.start.mode == StartMode::Snapshot
                && from_pos.is_none()
                && gtid_target.is_none()
            {
                let mut sink = sink::JsonlSink::open(&config.output, metrics.as_ref().clone())?;
                // 配置驱动的快照同样支持续传：中断后重启继续，而不是从头再导一遍。
                snapshot::run_snapshot(&config, &mut sink, false).await?;
            }

            // GTID -> file/pos 映射（底层 crate 仅支持 COM_BINLOG_DUMP）。
            // 多 GTID set 场景：逐个映射并取最靠前的位置作为起点，确保不漏掉任何事务；
            // 若全部尚未产生，则从当前末尾启动等待。
            let gtid_pos = if let Some(gtid) = &gtid_target {
                let normalized = gtid::normalize_gtid_set(gtid)?;
                let mut candidates: Vec<(String, u64, String)> = Vec::new(); // (file, pos, gtid)
                for item in &normalized {
                    if let Some((file, pos)) =
                        source::binlog_pos::gtid_to_position(&pool, item).await?
                    {
                        candidates.push((file, pos, item.clone()));
                    }
                }
                if candidates.is_empty() {
                    tracing::warn!(target: "rill_cdc::gtid", gtid = %gtid, "no GTID found in existing binlogs; starting from current end");
                    Some(source::conn::fetch_master_status(&pool).await?)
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

            let explicit_pos =
                match from_pos {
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
                        Some(source::conn::fetch_master_status(&pool).await?)
                    }
                    None => None,
                };

            let has_explicit_pos = explicit_pos.is_some();
            let state = if let Some((file, pos)) = explicit_pos {
                validate_pos(&pool, &file, pos).await?;
                let metas = preflight::table_metadata(&pool, &config).await?;
                let tables = metas.into_iter().map(|(_, _, meta)| meta).collect();
                let state = crate::state::new_state(&config, &file, pos, tables);
                crate::state::save_state(&state, &config.state_file)?;
                tracing::info!(target: "rill_cdc::state", file = %file, pos = pos, "state initialized");
                state
            } else {
                crate::state::load_state(&config.state_file)?.ok_or_else(|| {
                    anyhow::anyhow!(
                        "no checkpoint found; run `rill_cdc snapshot` or pass --from-pos"
                    )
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

            let sink = sink::JsonlSink::open(&config.output, metrics.as_ref().clone())?;
            pipeline::run(&config, state, gtid_state, sink, &pool, once, stop, metrics).await?;
        }
    }
    Ok(())
}
