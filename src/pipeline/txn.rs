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
    /// 当前事务的标识。由 BEGIN 事件设置，drain/clear 时清空。
    txn_id: Option<String>,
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
            txn_id: None,
        }
    }

    /// 标记新事务的开始（`BEGIN` 或等价的隐式边界）。
    pub fn begin(&mut self, txn_id: String) {
        self.txn_id = Some(txn_id);
    }

    /// 是否已进入某个事务（已见 `BEGIN` 或已由首个行事件隐式开启）。
    pub fn has_txn(&self) -> bool {
        self.txn_id.is_some()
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
    ///
    /// 事件写出前统一打事务标记：`txn_id` 取自 [`begin`](Self::begin)，`txn_seq`
    /// 是本事务内的 0 起始序号，`txn_size` 是总数。事务字段只能在这里补——事件是
    /// 缓冲到提交才落盘的，`push` 时还不知道这个事务最终有多少条。
    pub fn drain<F>(&mut self, mut emit: F) -> Result<()>
    where
        F: FnMut(&mut CdcEvent) -> Result<()>,
    {
        let total = (self.spilled_count + self.memory.len()) as u64;
        let txn_id = self.txn_id.clone();
        let mut seq = 0u64;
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
                let mut event: CdcEvent =
                    serde_json::from_str(&line).context("parse spilled event")?;
                stamp_txn(&mut event, &txn_id, seq, total);
                seq += 1;
                emit(&mut event)?;
            }
            std::fs::remove_file(&path)
                .with_context(|| format!("remove spill file {}", path.display()))?;
        }
        for event in &mut self.memory {
            stamp_txn(event, &txn_id, seq, total);
            seq += 1;
            emit(event)?;
        }
        self.memory.clear();
        self.memory_bytes = 0;
        self.spilled_count = 0;
        self.txn_id = None;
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
        self.txn_id = None;
        Ok(())
    }
}

/// 给单个事件打事务标记。`txn_id` 只在事件自身尚未设置时填充，
/// 保留 DDL 这类自造单事件事务已写好的值；调用方根本没开启事务时保持字段缺失，
/// 不写出「有 seq 无 id」的半套标记误导下游。
fn stamp_txn(event: &mut CdcEvent, txn_id: &Option<String>, seq: u64, size: u64) {
    if event.txn_id.is_none() {
        match txn_id {
            Some(id) => event.txn_id = Some(id.clone()),
            None => return,
        }
    }
    event.txn_seq = Some(seq);
    event.txn_size = Some(size);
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

    /// 事务标记必须在 drain 时补齐：push 阶段还不知道该事务有多少条事件。
    #[test]
    fn drain_stamps_transaction_membership() {
        let config = RuntimeConfig {
            max_pending_events: 100,
            max_pending_bytes: 1024 * 1024,
            ..Default::default()
        };
        let mut buffer = TxnBuffer::new(&config);
        buffer.begin("pos:binlog.000001:100".into());
        buffer.push(&sample_event("insert")).unwrap();
        buffer.push(&sample_event("update")).unwrap();
        buffer.push(&sample_event("delete")).unwrap();

        let mut seen = Vec::new();
        buffer
            .drain(|e| {
                seen.push((e.txn_id.clone(), e.txn_seq, e.txn_size));
                Ok(())
            })
            .unwrap();
        assert_eq!(
            seen,
            vec![
                (Some("pos:binlog.000001:100".into()), Some(0), Some(3)),
                (Some("pos:binlog.000001:100".into()), Some(1), Some(3)),
                (Some("pos:binlog.000001:100".into()), Some(2), Some(3)),
            ]
        );
        // drain 后事务结束，下一个事务必须重新 begin 才能拿到 id。
        assert!(!buffer.has_txn());
    }

    /// spill 之后事务标记仍要连续：事件从磁盘回读时顺序与计数不能错位。
    #[test]
    fn spill_still_yields_contiguous_sequence() {
        let config = RuntimeConfig {
            max_pending_events: 2,
            max_pending_bytes: 1024 * 1024,
            spill_dir: String::new(),
            ..Default::default()
        };
        let mut buffer = TxnBuffer::new(&config);
        buffer.begin("gtid:3e11fa47-71ca-11e1-9e33-c80aa9429562:7".into());
        for op in ["insert", "update", "delete", "insert"] {
            buffer.push(&sample_event(op)).unwrap();
        }
        assert!(buffer.spilled());

        let mut seqs = Vec::new();
        buffer
            .drain(|e| {
                assert_eq!(e.txn_size, Some(4));
                assert_eq!(
                    e.txn_id.as_deref(),
                    Some("gtid:3e11fa47-71ca-11e1-9e33-c80aa9429562:7")
                );
                seqs.push(e.txn_seq.unwrap());
                Ok(())
            })
            .unwrap();
        assert_eq!(seqs, vec![0, 1, 2, 3]);
    }

    /// 没开启事务时不应输出「有 seq 无 id」的半套标记。
    #[test]
    fn no_transaction_leaves_fields_empty() {
        let config = RuntimeConfig {
            max_pending_events: 10,
            max_pending_bytes: 1024 * 1024,
            ..Default::default()
        };
        let mut buffer = TxnBuffer::new(&config);
        buffer.push(&sample_event("insert")).unwrap();
        buffer
            .drain(|e| {
                assert!(e.txn_id.is_none());
                assert!(e.txn_seq.is_none());
                assert!(e.txn_size.is_none());
                Ok(())
            })
            .unwrap();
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
