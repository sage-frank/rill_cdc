use crate::config::Config;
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
    Ok(Some(serde_json::from_str(&text).context("parse bootstrap file")?))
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
