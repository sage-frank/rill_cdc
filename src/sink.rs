//! JSONL 输出。
//!
//! 设计要点：**文件在任意时刻都只包含完整的行**。磁盘写满时 `write_all` 可能只写进
//! 半行，若直接重试，下一次追加会接在半行后面，整个文件从此无法解析。因此这里自己
//! 维护「已提交长度」，失败后先截断回该长度再重试。
//!
//! 写入不经过 `BufWriter`：缓冲由 `pending` 显式管理，这样缓冲内容在失败时可以原样
//! 重写，而不是像 `BufWriter` 那样在 drop 时静默丢弃。

use crate::config::{FlushPolicy, OutputConfig};
use crate::metrics::Metrics;
use crate::model::CdcEvent;
use anyhow::{Context, Result};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub struct JsonlSink {
    /// 轮转时置 None 再重新打开：Windows 不允许 rename 仍被打开的文件。
    file: Option<File>,
    path: PathBuf,
    /// 已序列化、尚未落盘的完整行。写失败时保留原样，恢复后重写。
    pending: Vec<u8>,
    /// 活动文件已落盘字节数（用于轮转阈值判断）。
    written: u64,
    /// 文件绝对长度 = 最后一次成功落盘的边界。写失败时截断到此值。
    committed_len: u64,
    flush: FlushPolicy,
    sync_data: bool,
    max_bytes: u64,
    retry_on_error: bool,
    initial_backoff: Duration,
    max_backoff: Duration,
    metrics: Metrics,
    #[cfg(test)]
    fail_writes: usize,
}

impl JsonlSink {
    pub fn open(config: &OutputConfig, metrics: Metrics) -> Result<Self> {
        let path = PathBuf::from(&config.file);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create output directory {}", parent.display()))?;
        }
        let mut file = Self::open_file(&path)?;
        // 上一次运行被强杀时可能留下半行，先切掉再追加。
        let len = Self::truncate_partial_tail(&mut file, &path)?;
        let max_backoff = Duration::from_secs(config.write_retry_max_backoff_secs.max(1));
        Ok(Self {
            file: Some(file),
            path,
            pending: Vec::new(),
            written: len,
            committed_len: len,
            flush: config.flush,
            sync_data: config.sync_data,
            max_bytes: if config.max_size_bytes > 0 {
                config.max_size_bytes
            } else {
                config.max_size_mb.saturating_mul(1024 * 1024)
            },
            retry_on_error: config.retry_on_write_error,
            // 首次重试 1 秒内起步，但不超过上限（测试里把上限设得很小）。
            initial_backoff: Duration::from_millis(1000).min(max_backoff),
            max_backoff,
            metrics,
            #[cfg(test)]
            fail_writes: 0,
        })
    }

    /// 打开文件并定位到末尾。
    ///
    /// 用 `read+write` 而非 `append`：Windows 上 append 句柄只有 FILE_APPEND_DATA，
    /// `set_len` 会因缺少 FILE_WRITE_DATA 失败，而截断正是本模块的关键操作。
    fn open_file(path: &Path) -> Result<File> {
        let mut file = OpenOptions::new()
            .create(true)
            // 已有内容必须保留：追加语义，不截断。
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .with_context(|| format!("open output file {}", path.display()))?;
        file.seek(SeekFrom::End(0))
            .with_context(|| format!("seek to end of {}", path.display()))?;
        Ok(file)
    }

    /// 崩溃恢复：把文件截断到最后一个换行符之后。
    ///
    /// 被 SIGKILL 时 `write_all` 可能只写进半行；恢复后若直接追加，整个 JSONL 从该处
    /// 起都无法解析。切掉这段是安全的——它对应的事件没有提交过（位点没前进），
    /// 重放时会重新写出来，因此不丢数据。
    fn truncate_partial_tail(file: &mut File, path: &Path) -> Result<u64> {
        let len = file.metadata().map(|m| m.len()).unwrap_or(0);
        if len == 0 {
            return Ok(0);
        }
        const CHUNK: u64 = 64 * 1024;
        let mut buf = vec![0u8; CHUNK as usize];
        let mut end = len;
        // 从尾部按块向前找换行；找到的位置就是最后一条完整行的结束处。
        let keep = loop {
            let start = end.saturating_sub(CHUNK);
            let n = (end - start) as usize;
            file.seek(SeekFrom::Start(start))
                .with_context(|| format!("seek in {}", path.display()))?;
            file.read_exact(&mut buf[..n])
                .with_context(|| format!("read tail of {}", path.display()))?;
            if let Some(pos) = buf[..n].iter().rposition(|b| *b == b'\n') {
                break start + pos as u64 + 1;
            }
            if start == 0 {
                break 0;
            }
            end = start;
        };
        if keep != len {
            file.set_len(keep)
                .with_context(|| format!("truncate partial line in {}", path.display()))?;
            tracing::warn!(
                target: "rill_cdc::sink",
                discarded_bytes = len - keep,
                "output file ended with a partially written line (previous run was killed); \
                 truncated to the last complete line, the corresponding event will be re-emitted"
            );
        }
        file.seek(SeekFrom::Start(keep))
            .with_context(|| format!("seek to end of {}", path.display()))?;
        Ok(keep)
    }

    /// 追加一条事件。`boundary` 为 true 表示到达事务/DDL 边界，需要落盘。
    pub fn write_event(&mut self, event: &CdcEvent, boundary: bool) -> Result<()> {
        let line = serde_json::to_string(event).context("serialize CDC event")?;
        self.pending.extend_from_slice(line.as_bytes());
        self.pending.push(b'\n');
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
        // 先真正关闭当前文件句柄，再 rename。Windows 不允许 rename 仍被打开的文件。
        self.file = None;
        let archive = self.archive_path();
        let renamed = std::fs::rename(&self.path, &archive).with_context(|| {
            format!(
                "rotate output file {} -> {}",
                self.path.display(),
                archive.display()
            )
        });
        // 无论 rename 是否成功，都要恢复活动文件句柄，保证后续写入继续可用。
        let file = Self::open_file(&self.path)?;
        self.file = Some(file);
        self.committed_len = 0;
        self.written = 0;
        renamed?;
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
        if self.pending.is_empty() {
            return Ok(());
        }
        self.write_pending()?;
        if self.sync_data
            && let Some(file) = self.file.as_ref()
        {
            file.sync_data().context("fsync output file")?;
        }
        Ok(())
    }

    /// 把 `pending` 落盘；可恢复错误（磁盘满等）按指数退避无限重试。
    ///
    /// 「无限重试」是刻意的：位点没有前进，事件还在内存里，只要进程活着磁盘腾出空间
    /// 就能继续。反之若在这里退出，重启后同样会卡在同一处，只是多了一次重启。
    fn write_pending(&mut self) -> Result<()> {
        let mut backoff = self.initial_backoff;
        let mut attempt: u32 = 0;
        let mut last_log = Instant::now();
        loop {
            match self.write_once() {
                Ok(()) => {
                    let written = self.pending.len() as u64;
                    self.committed_len += written;
                    self.written += written;
                    self.pending.clear();
                    if attempt > 0 {
                        self.metrics.set_output_stalled(false);
                        tracing::info!(
                            target: "rill_cdc::sink",
                            attempts = attempt,
                            "output write recovered; checkpoint will advance again"
                        );
                    }
                    return Ok(());
                }
                Err(error) if !self.retry_on_error || !is_retryable(&error) => {
                    self.metrics.set_output_stalled(false);
                    return Err(anyhow::Error::new(error).context(format!(
                        "write output file {} (retry_on_write_error = {})",
                        self.path.display(),
                        self.retry_on_error
                    )));
                }
                Err(error) => {
                    attempt += 1;
                    self.metrics.inc_output_write_error();
                    self.metrics.inc_output_write_retry();
                    self.metrics.set_output_stalled(true);
                    // 半行必须清掉，否则恢复后追加的数据会接在半行后面。
                    self.rollback()?;
                    if attempt == 1 || last_log.elapsed() >= Duration::from_secs(30) {
                        tracing::warn!(
                            target: "rill_cdc::sink",
                            error = %error,
                            attempt,
                            retry_in_ms = backoff.as_millis() as u64,
                            buffered_bytes = self.pending.len(),
                            "output write failed; retrying (events stay buffered, \
                             checkpoint does not advance)"
                        );
                        last_log = Instant::now();
                    }
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(self.max_backoff);
                }
            }
        }
    }

    fn write_once(&mut self) -> std::io::Result<()> {
        #[cfg(test)]
        if self.fail_writes > 0 {
            self.fail_writes -= 1;
            // 模拟 write_all 中途失败：先写半行，再返回错误。
            let half = self.pending.len() / 2;
            if half > 0 {
                let file = self
                    .file
                    .as_mut()
                    .ok_or_else(|| std::io::Error::other("output file is closed"))?;
                file.write_all(&self.pending[..half])?;
            }
            return Err(std::io::Error::from_raw_os_error(28));
        }
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| std::io::Error::other("output file is closed"))?;
        file.write_all(&self.pending)
    }

    /// 截断回最后一个完整行边界，并把读写位置移回该处。
    fn rollback(&mut self) -> Result<()> {
        let Some(file) = self.file.as_mut() else {
            return Ok(());
        };
        file.set_len(self.committed_len)
            .context("truncate partially written line")?;
        file.seek(SeekFrom::Start(self.committed_len))
            .context("seek after truncate")?;
        Ok(())
    }

    #[cfg(test)]
    fn inject_write_failures(&mut self, times: usize) {
        self.fail_writes = times;
    }
}

/// 哪些写失败值得重试：空间类错误在磁盘腾空后必然成功；
/// 权限、路径不存在等重试一万次也不会变，应立刻暴露。
fn is_retryable(error: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    matches!(
        error.kind(),
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded | ErrorKind::WouldBlock
    ) || matches!(
        // 28 = ENOSPC（Unix）, 122 = EDQUOT, 112/39 = Windows 磁盘已满
        error.raw_os_error(),
        Some(28 | 122 | 112 | 39)
    )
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

    fn config(path: &Path) -> OutputConfig {
        OutputConfig {
            file: path.to_string_lossy().into_owned(),
            max_size_mb: 0,
            write_retry_max_backoff_secs: 1,
            ..Default::default()
        }
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("rill_cdc-{tag}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn metrics() -> Metrics {
        Metrics::new().unwrap()
    }

    /// 强杀留下的半行必须在打开时切掉，否则后续追加会污染整个文件。
    #[test]
    fn truncates_partial_trailing_line_on_open() {
        let dir = temp_dir("partial-tail");
        let path = dir.join("events.jsonl");
        std::fs::write(&path, b"{\"a\":1}\n{\"b\":2}").unwrap();

        let sink = JsonlSink::open(&config(&path), metrics()).unwrap();
        drop(sink);

        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "{\"a\":1}\n",
            "partial line must be removed, complete lines kept"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn rotates_file_and_keeps_writing() {
        let dir = temp_dir("sink");
        let path = dir.join("events.jsonl");
        let mut config = config(&path);
        config.max_size_bytes = 200;
        let mut sink = JsonlSink::open(&config, metrics()).unwrap();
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

    /// 磁盘满的核心回归：失败一次后必须截断半行，最终文件里每条都是完整 JSON。
    #[test]
    fn recovers_from_failed_write_without_corrupting_file() {
        let dir = temp_dir("sink-retry");
        let path = dir.join("events.jsonl");
        let mut sink = JsonlSink::open(&config(&path), metrics()).unwrap();

        for i in 0..3 {
            sink.write_event(&event(i), false).unwrap();
        }
        // 注入 2 次失败：第一次写半行，第二次同样，验证 rollback 可重复执行。
        sink.inject_write_failures(2);
        sink.flush().expect("retry must eventually succeed");

        let text = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3, "expected 3 complete lines, got {text:?}");
        for line in lines {
            serde_json::from_str::<serde_json::Value>(line)
                .unwrap_or_else(|e| panic!("corrupted line {line:?}: {e}"));
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 失败后缓冲不能丢：恢复后写入的内容必须与失败前完全一致。
    #[test]
    fn buffered_events_survive_a_failed_write() {
        let dir = temp_dir("sink-buffer");
        let path = dir.join("events.jsonl");
        let mut sink = JsonlSink::open(&config(&path), metrics()).unwrap();
        sink.write_event(&event(1), false).unwrap();
        sink.inject_write_failures(1);
        sink.flush().unwrap();

        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), 1);
        assert!(text.contains("\"e-1\""));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 追加写已有文件：不在文件末尾插队，也不覆盖历史内容。
    #[test]
    fn appends_to_existing_file() {
        let dir = temp_dir("sink-append");
        let path = dir.join("events.jsonl");
        std::fs::write(&path, "{\"old\":true}\n").unwrap();
        let mut sink = JsonlSink::open(&config(&path), metrics()).unwrap();
        sink.write_event(&event(7), true).unwrap();
        sink.flush().unwrap();

        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), 2);
        assert!(text.starts_with("{\"old\":true}\n"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn space_errors_are_retryable_others_are_not() {
        assert!(is_retryable(&std::io::Error::from_raw_os_error(28)));
        assert!(is_retryable(&std::io::Error::from_raw_os_error(112)));
        assert!(is_retryable(&std::io::Error::from(
            std::io::ErrorKind::StorageFull
        )));
        assert!(!is_retryable(&std::io::Error::from(
            std::io::ErrorKind::PermissionDenied
        )));
        assert!(!is_retryable(&std::io::Error::from(
            std::io::ErrorKind::NotFound
        )));
    }
}
