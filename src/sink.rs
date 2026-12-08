use crate::config::{FlushPolicy, OutputConfig};
use crate::model::CdcEvent;
use anyhow::{Context, Result};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

pub struct JsonlSink {
    /// 用 Option 包装以便轮转时先真正关闭文件句柄（Windows 不允许 rename 已打开的文件）。
    writer: Option<BufWriter<File>>,
    path: PathBuf,
    flush: FlushPolicy,
    sync_data: bool,
    dirty: bool,
    max_bytes: u64,
    written: u64,
}

impl JsonlSink {
    pub fn open(config: &OutputConfig) -> Result<Self> {
        let path = PathBuf::from(&config.file);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create output directory {}", parent.display()))?;
        }
        let written = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let file = Self::append_file(&path)?;
        Ok(Self {
            writer: Some(BufWriter::new(file)),
            path,
            flush: config.flush,
            sync_data: config.sync_data,
            dirty: false,
            max_bytes: if config.max_size_bytes > 0 {
                config.max_size_bytes
            } else {
                config.max_size_mb.saturating_mul(1024 * 1024)
            },
            written,
        })
    }

    fn append_file(path: &Path) -> Result<File> {
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .with_context(|| format!("open output file {}", path.display()))
    }

    pub fn write_event(&mut self, event: &CdcEvent, boundary: bool) -> Result<()> {
        let line = serde_json::to_string(event).context("serialize CDC event")?;
        let bytes = line.len() + 1;
        let writer = self
            .writer
            .as_mut()
            .context("output writer is closed (rotate failed)")?;
        writer.write_all(line.as_bytes())?;
        writer.write_all(b"\n")?;
        self.written += bytes as u64;
        self.dirty = true;
        if boundary || self.flush == FlushPolicy::PerEvent {
            self.flush()?;
        }
        Ok(())
    }

    /// 在每个事务/DDL 边界调用：flush 数据，超过 max_size_mb 时把当前文件
    /// 归档为 `.N`，活动文件始终是配置路径（下游只读一个文件）。
    pub fn rotate_if_needed(&mut self) -> Result<()> {
        self.flush()?;
        if self.max_bytes == 0 || self.written < self.max_bytes {
            return Ok(());
        }
        // 先真正关闭当前文件句柄，再 rename。Windows 不允许 rename 仍被打开的文件，
        // 早期实现用 mem::replace 开了个新句柄导致 rename 在 Windows 上必然失败。
        if let Some(mut writer) = self.writer.take() {
            writer.flush()?;
            writer.get_ref().sync_all().ok();
            drop(writer);
        }
        let archive = self.archive_path();
        let renamed = std::fs::rename(&self.path, &archive).with_context(|| {
            format!(
                "rotate output file {} -> {}",
                self.path.display(),
                archive.display()
            )
        });
        // 无论 rename 是否成功，都要恢复活动文件句柄，保证后续写入继续可用。
        self.writer = Some(BufWriter::new(Self::append_file(&self.path)?));
        renamed?;
        self.written = 0;
        tracing::info!(target: "rill_cdc::sink", archive = %archive.display(), "rotated output file");
        Ok(())
    }

    fn archive_path(&self) -> PathBuf {
        let dir = self.path.parent().unwrap_or_else(|| Path::new("."));
        let base = self
            .path
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| "events.jsonl".into());
        let mut index = 1usize;
        loop {
            let candidate = dir.join(format!("{base}.{index}"));
            if !candidate.exists() {
                return candidate;
            }
            index += 1;
        }
    }

    pub fn flush(&mut self) -> Result<()> {
        if !self.dirty {
            return Ok(());
        }
        let Some(writer) = self.writer.as_mut() else {
            return Ok(());
        };
        writer.flush()?;
        if self.sync_data {
            writer.get_ref().sync_data()?;
        }
        self.dirty = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::CdcEvent;

    fn event(n: usize) -> CdcEvent {
        CdcEvent {
            event_id: format!("e-{n}"),
            op: "insert".into(),
            ..Default::default()
        }
    }

    #[test]
    fn rotates_file_and_keeps_writing() {
        let dir = std::env::temp_dir().join(format!("rill_cdc-sink-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("events.jsonl");
        let config = OutputConfig {
            file: path.to_string_lossy().into_owned(),
            max_size_mb: 0,
            max_size_bytes: 200,
            ..Default::default()
        };
        let mut sink = JsonlSink::open(&config).unwrap();
        for i in 0..50 {
            sink.write_event(&event(i), true).unwrap();
            // Windows 回归：rename 前必须关闭句柄，否则这里会返回 Err。
            sink.rotate_if_needed().unwrap();
        }
        // 轮转后必须仍能继续写入。
        sink.write_event(&event(999), true).unwrap();
        sink.flush().unwrap();

        assert!(path.exists(), "active file must exist");
        assert!(
            dir.join("events.jsonl.1").exists(),
            "first archive must exist"
        );
        let count = std::fs::read_dir(&dir).unwrap().count();
        assert!(count >= 2, "expected archives, found {count} files");
        std::fs::remove_dir_all(&dir).ok();
    }
}
