use crate::config::RuntimeConfig;
use crate::model::CdcEvent;
use anyhow::{Context, Result};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::PathBuf;

/// 单事务缓冲区。事件先在内存累积，超过行数/字节阈值后 spill 到临时文件，
/// 避免超大事务把进程内存打满。提交时按写入顺序回读输出。
pub struct TxnBuffer {
    memory: Vec<CdcEvent>,
    memory_bytes: u64,
    spill_path: Option<PathBuf>,
    spill_writer: Option<BufWriter<File>>,
    spilled_count: usize,
    max_events: usize,
    max_bytes: u64,
    spill_dir: PathBuf,
}

impl TxnBuffer {
    pub fn new(config: &RuntimeConfig) -> Self {
        let spill_dir = if config.spill_dir.is_empty() {
            std::env::temp_dir()
        } else {
            PathBuf::from(&config.spill_dir)
        };
        Self {
            memory: Vec::new(),
            memory_bytes: 0,
            spill_path: None,
            spill_writer: None,
            spilled_count: 0,
            max_events: config.max_pending_events,
            max_bytes: config.max_pending_bytes,
            spill_dir,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.memory.is_empty() && self.spilled_count == 0
    }

    #[cfg(test)]
    pub fn spilled(&self) -> bool {
        self.spill_path.is_some()
    }

    /// 加入一个事件。返回是否本次触发了 spill。
    pub fn push(&mut self, event: &CdcEvent) -> Result<bool> {
        let bytes = serde_json::to_string(event)
            .context("serialize event for spill accounting")?
            .len() as u64;

        let mut did_spill = false;
        if self.spill_writer.is_none()
            && (self.memory.len() >= self.max_events
                || self.memory_bytes.saturating_add(bytes) > self.max_bytes)
        {
            self.spill()?;
            did_spill = true;
        }

        if let Some(writer) = self.spill_writer.as_mut() {
            serde_json::to_writer(&mut *writer, event).context("serialize spilled event")?;
            writer.write_all(b"\n")?;
            self.spilled_count += 1;
            Ok(did_spill)
        } else {
            self.memory.push(event.clone());
            self.memory_bytes = self.memory_bytes.saturating_add(bytes);
            Ok(false)
        }
    }

    fn spill(&mut self) -> Result<()> {
        std::fs::create_dir_all(&self.spill_dir)
            .with_context(|| format!("create spill directory {}", self.spill_dir.display()))?;
        let path = self.spill_dir.join(format!(
            "rill_cdc-txn-{}-{}.jsonl",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .with_context(|| format!("create spill file {}", path.display()))?;
        let mut writer = BufWriter::new(file);
        for event in &self.memory {
            serde_json::to_writer(&mut writer, event).context("serialize spilled event")?;
            writer.write_all(b"\n")?;
        }
        writer.flush()?;
        self.spilled_count = self.memory.len();
        self.memory.clear();
        self.memory_bytes = 0;
        self.spill_path = Some(path);
        self.spill_writer = Some(writer);
        Ok(())
    }

    /// 按原始顺序把所有事件交给回调，然后清理临时文件。
    pub fn drain<F>(&mut self, mut emit: F) -> Result<()>
    where
        F: FnMut(&CdcEvent) -> Result<()>,
    {
        if let Some(writer) = self.spill_writer.take() {
            let mut writer = writer;
            writer.flush()?;
            writer.get_ref().sync_all().ok();
            drop(writer);
        }
        if let Some(path) = self.spill_path.take() {
            let reader = BufReader::new(
                File::open(&path).with_context(|| format!("open spill file {}", path.display()))?,
            );
            for line in reader.lines() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                let event: CdcEvent = serde_json::from_str(&line).context("parse spilled event")?;
                emit(&event)?;
            }
            std::fs::remove_file(&path)
                .with_context(|| format!("remove spill file {}", path.display()))?;
        }
        for event in &self.memory {
            emit(event)?;
        }
        self.memory.clear();
        self.memory_bytes = 0;
        self.spilled_count = 0;
        Ok(())
    }

    /// 丢弃当前事务缓冲（ROLLBACK / 重连 / 关闭）。
    pub fn clear(&mut self) -> Result<()> {
        if let Some(writer) = self.spill_writer.take() {
            drop(writer);
        }
        if let Some(path) = self.spill_path.take()
            && path.exists()
        {
            std::fs::remove_file(&path)
                .with_context(|| format!("remove spill file {}", path.display()))?;
        }
        self.memory.clear();
        self.memory_bytes = 0;
        self.spilled_count = 0;
        Ok(())
    }
}

impl Drop for TxnBuffer {
    fn drop(&mut self) {
        let _ = self.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_event(op: &str) -> CdcEvent {
        CdcEvent {
            op: op.into(),
            event_id: format!("id-{op}"),
            ..Default::default()
        }
    }

    #[test]
    fn memory_buffer_preserves_order() {
        let config = RuntimeConfig {
            max_pending_events: 10,
            max_pending_bytes: 1024 * 1024,
            ..Default::default()
        };
        let mut buffer = TxnBuffer::new(&config);
        buffer.push(&sample_event("insert")).unwrap();
        buffer.push(&sample_event("update")).unwrap();
        let mut ops = Vec::new();
        buffer
            .drain(|e| {
                ops.push(e.op.clone());
                Ok(())
            })
            .unwrap();
        assert_eq!(ops, vec!["insert", "update"]);
        assert!(buffer.is_empty());
    }

    #[test]
    fn spills_when_event_limit_reached() {
        let config = RuntimeConfig {
            max_pending_events: 2,
            max_pending_bytes: 1024 * 1024,
            spill_dir: String::new(),
            ..Default::default()
        };
        let mut buffer = TxnBuffer::new(&config);
        buffer.push(&sample_event("insert")).unwrap();
        buffer.push(&sample_event("update")).unwrap();
        buffer.push(&sample_event("delete")).unwrap();
        assert!(buffer.spilled());
        let mut ops = Vec::new();
        buffer
            .drain(|e| {
                ops.push(e.op.clone());
                Ok(())
            })
            .unwrap();
        assert_eq!(ops, vec!["insert", "update", "delete"]);
        assert!(!buffer.spill_path.clone().unwrap_or_default().exists());
    }
}
