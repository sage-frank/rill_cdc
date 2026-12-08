use crate::config::Config;
use anyhow::bail;
use anyhow::{Context, Result};
use mysql_canal::engine::checkpoint::State;
use mysql_canal::{ColumnMeta, TableMeta};
use serde::{Deserialize, Serialize};
use std::path::Path;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapState {
    pub source_id: String,
    pub snapshot_id: String,
    pub watermark_file: String,
    pub watermark_pos: u64,
    pub tables: Vec<String>,
}

pub fn load_state(path: &str) -> Result<Option<State>> {
    let path = Path::new(path);
    if !path.exists() {
        return Ok(None);
    }
    let state = State::read(path).map_err(|e| anyhow::anyhow!("read checkpoint: {e}"))?;
    Ok(Some(state))
}

pub fn save_state(state: &State, path: &str) -> Result<()> {
    let path = Path::new(path);
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .with_context(|| format!("create state directory {}", parent.display()))?;
    let tmp = path.with_extension("json.tmp");
    let mut file = std::fs::File::create(&tmp)
        .with_context(|| format!("create temp state file {}", tmp.display()))?;
    use std::io::Write;
    serde_json::to_writer_pretty(&mut file, state).context("serialize checkpoint")?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)
        .with_context(|| format!("rename state file to {}", path.display()))?;
    Ok(())
}

pub fn new_state(config: &Config, file: &str, pos: u64, tables: Vec<TableMeta>) -> State {
    State {
        version: 1,
        source_uuid: Uuid::new_v4().to_string(),
        source_id: config.source_id.clone(),
        source_plugin: "mysql".into(),
        file: file.into(),
        position: pos,
        tables,
    }
}

pub fn load_bootstrap(path: &str) -> Result<Option<BootstrapState>> {
    let path = Path::new(path);
    if !path.exists() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("read bootstrap file {}", path.display()))?;
    Ok(Some(
        serde_json::from_str(&text).context("parse bootstrap file")?,
    ))
}

pub fn save_bootstrap(state: &BootstrapState, path: &str) -> Result<()> {
    let path = Path::new(path);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create bootstrap directory {}", parent.display()))?;
    }
    let tmp = path.with_extension("json.tmp");
    let mut file = std::fs::File::create(&tmp)
        .with_context(|| format!("create temp bootstrap file {}", tmp.display()))?;
    serde_json::to_writer_pretty(&mut file, state).context("serialize bootstrap state")?;
    use std::io::Write;
    file.write_all(b"\n")?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)
        .with_context(|| format!("rename bootstrap file to {}", path.display()))?;
    Ok(())
}

/// 把 `information_schema.columns` 的一行组装成 [`ColumnMeta`]。
///
/// 参数与查询列一一对应，保持"一行入参 → 一个结构体"的直白映射，
/// 便于对照 SQL 核对；拆成结构体反而要多写一层转换。故放行 `too_many_arguments`。
#[allow(clippy::too_many_arguments)]
pub fn column_meta(
    name: String,
    data_type: String,
    column_type: String,
    nullable: bool,
    primary_key: bool,
    charset: Option<String>,
    octet_length: Option<u64>,
    numeric_precision: Option<u32>,
    numeric_scale: Option<u32>,
    datetime_precision: Option<u32>,
    extra: String,
) -> ColumnMeta {
    ColumnMeta {
        name,
        data_type,
        column_type,
        nullable,
        primary_key,
        charset,
        octet_length,
        numeric_precision,
        numeric_scale,
        datetime_precision,
        extra,
    }
}

/// 纯逻辑：校验给定位点是否仍在可用 binlog 集合内。抽出来便于单测覆盖 purge 场景。
pub fn check_position(logs: &[(String, u64)], file: &str, pos: u64) -> Result<()> {
    let available = logs.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>();
    let size = logs
        .iter()
        .find(|(name, _)| name == file)
        .map(|(_, size)| *size)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "checkpoint binlog {file} is no longer available (purged or rotated); \
                 available binlogs: {:?}. Re-run `rill_cdc snapshot` to rebuild from a full snapshot, \
                 or pass `--from-pos` to start from a known position.",
                available
            )
        })?;
    if pos > size {
        bail!(
            "checkpoint position {pos} is beyond binlog {file} size {size}; \
             the checkpoint may be corrupt. Re-run `rill_cdc snapshot` or pass `--from-pos`."
        );
    }
    Ok(())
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
pub fn reset_state_files(config: &Config) -> Result<()> {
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
