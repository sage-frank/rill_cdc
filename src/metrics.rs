use crate::config::MetricsConfig;
use anyhow::{Context, Result};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// 轻量 Prometheus 文本格式指标（零外部依赖，避免网络下载不可达的 crate）。
/// 所有计数器用原子变量，可跨 spawn_blocking 工作线程与 tokio 线程共享。
#[derive(Default)]
struct Counters {
    events_insert: AtomicU64,
    events_update: AtomicU64,
    events_delete: AtomicU64,
    events_ddl: AtomicU64,
    events_snapshot: AtomicU64,
    ddl_total: AtomicU64,
    reconnects_total: AtomicU64,
    errors_total: AtomicU64,
    big_tx_spills_total: AtomicU64,
    /// 因表元数据缺失而跳过的行事件数（数据缺口可观测性）。
    rows_skipped_total: AtomicU64,
    /// 未识别事件类型的分布（label 为事件类型码）。
    /// 用 Mutex<BTreeMap> 而非固定字段：事件类型码是开放的，无法预知会碰到哪些。
    unhandled_events: Mutex<BTreeMap<u8, u64>>,
    checkpoint_pos: AtomicU64,
    /// 当前 checkpoint 所在 binlog 文件名。用 Mutex 存储字符串（原子变量无法存字符串）。
    checkpoint_file: Mutex<String>,
    /// 最近一次事件的时间戳（Unix 秒）。lag 在 scrape 时动态计算，避免冻结。
    last_event_ts: AtomicI64,
    /// 输出写入失败次数（磁盘满、配额超限等可恢复错误）。
    output_write_errors_total: AtomicU64,
    /// 输出写入重试次数。远大于 errors_total 说明磁盘长期没腾出空间。
    output_write_retries_total: AtomicU64,
    /// 1 表示当前正卡在写入重试上（位点停滞、进程仍存活）。
    output_stalled: AtomicI64,
}

#[derive(Clone)]
pub struct Metrics {
    counters: Arc<Counters>,
}

impl Metrics {
    pub fn new() -> Result<Self> {
        Ok(Self {
            counters: Arc::new(Counters {
                checkpoint_file: Mutex::new(String::new()),
                ..Default::default()
            }),
        })
    }

    pub fn inc_event(&self, op: &str) {
        let c = match op {
            "insert" => &self.counters.events_insert,
            "update" => &self.counters.events_update,
            "delete" => &self.counters.events_delete,
            "ddl" => &self.counters.events_ddl,
            "snapshot" => &self.counters.events_snapshot,
            _ => return,
        };
        c.fetch_add(1, Ordering::Relaxed);
        if op == "ddl" {
            self.counters.ddl_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// 记录一次重连。重连本身也是可恢复错误，因此同时计入 errors_total。
    /// connect 失败与读中断两条路径都调用此方法，确保 reconnects_total 语义一致。
    pub fn inc_reconnect(&self) {
        self.counters
            .reconnects_total
            .fetch_add(1, Ordering::Relaxed);
        self.counters.errors_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_spill(&self) {
        self.counters
            .big_tx_spills_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// 记录因表元数据缺失而被跳过的行事件。这类跳过意味着数据缺口，
    /// 必须单独暴露为指标，方便告警（否则会静默丢数据而无从发现）。
    pub fn inc_skipped_row(&self) {
        self.counters
            .rows_skipped_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// 记录一次未识别事件。用类型码做 label，运维可据此判断是哪种新事件开始出现。
    /// 这条指标的存在本身就是告警依据：非零即说明有事件被跳过。
    pub fn inc_unhandled(&self, event_type: u8) {
        if let Ok(mut guard) = self.counters.unhandled_events.lock() {
            *guard.entry(event_type).or_insert(0) += 1;
        }
    }

    pub fn set_checkpoint(&self, file: &str, pos: u64) {
        // binlog 文件名可能变化，用 Mutex 保护；失败时保持旧值，不影响位点指标。
        if let Ok(mut guard) = self.counters.checkpoint_file.lock() {
            *guard = file.to_string();
        }
        self.counters.checkpoint_pos.store(pos, Ordering::Relaxed);
    }

    /// 只记录最近事件时间戳。延迟在 render() 时按当前时间动态计算，
    /// 避免空闲期间 lag 冻结在最后一次事件的值。
    pub fn set_last_event(&self, unix_seconds: i64) {
        self.counters
            .last_event_ts
            .store(unix_seconds, Ordering::Relaxed);
    }

    /// 记录一次输出写失败。这类失败不会丢数据（事件仍在缓冲、位点未前进），
    /// 但持续非零说明磁盘侧有问题，应与 `output_stalled` 一起告警。
    pub fn inc_output_write_error(&self) {
        self.counters
            .output_write_errors_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_output_write_retry(&self) {
        self.counters
            .output_write_retries_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_output_stalled(&self, stalled: bool) {
        self.counters
            .output_stalled
            .store(i64::from(stalled), Ordering::Relaxed);
    }

    /// 动态计算延迟：now - last_event_ts， clamp 到 >= 0（防止时钟回拨为负）。
    /// 尚未收到任何事件时返回 0，避免输出一个巨大的伪延迟。
    fn current_lag_seconds(&self) -> i64 {
        let last = self.counters.last_event_ts.load(Ordering::Relaxed);
        if last <= 0 {
            return 0;
        }
        (chrono::Utc::now().timestamp() - last).max(0)
    }

    fn counter_line(name: &str, help: &str, value: u64) -> String {
        format!("# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}\n")
    }

    fn gauge_line(name: &str, help: &str, value: i64) -> String {
        format!("# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n")
    }

    pub fn render(&self) -> String {
        let c = &self.counters;
        let mut out = String::new();
        out.push_str("# HELP rill_cdc_events_total Events written by operation\n");
        out.push_str("# TYPE rill_cdc_events_total counter\n");
        for (op, value) in [
            ("insert", c.events_insert.load(Ordering::Relaxed)),
            ("update", c.events_update.load(Ordering::Relaxed)),
            ("delete", c.events_delete.load(Ordering::Relaxed)),
            ("ddl", c.events_ddl.load(Ordering::Relaxed)),
            ("snapshot", c.events_snapshot.load(Ordering::Relaxed)),
        ] {
            out.push_str(&format!("rill_cdc_events_total{{op=\"{op}\"}} {value}\n"));
        }
        out.push_str(&Self::counter_line(
            "rill_cdc_ddl_total",
            "DDL events emitted",
            c.ddl_total.load(Ordering::Relaxed),
        ));
        out.push_str(&Self::counter_line(
            "rill_cdc_reconnects_total",
            "Binlog stream reconnects",
            c.reconnects_total.load(Ordering::Relaxed),
        ));
        out.push_str(&Self::counter_line(
            "rill_cdc_errors_total",
            "Recoverable errors",
            c.errors_total.load(Ordering::Relaxed),
        ));
        out.push_str(&Self::counter_line(
            "rill_cdc_big_tx_spills_total",
            "Large transactions spilled to disk",
            c.big_tx_spills_total.load(Ordering::Relaxed),
        ));
        out.push_str(&Self::counter_line(
            "rill_cdc_output_write_errors_total",
            "Output write failures (disk full, quota exceeded)",
            c.output_write_errors_total.load(Ordering::Relaxed),
        ));
        out.push_str(&Self::counter_line(
            "rill_cdc_output_write_retries_total",
            "Output write retry attempts",
            c.output_write_retries_total.load(Ordering::Relaxed),
        ));
        out.push_str(&Self::gauge_line(
            "rill_cdc_output_stalled",
            "1 when the writer is blocked retrying a failed write (checkpoint is not advancing)",
            c.output_stalled.load(Ordering::Relaxed),
        ));
        out.push_str(&Self::counter_line(
            "rill_cdc_rows_skipped_total",
            "Row events skipped because table metadata was missing (data gap)",
            c.rows_skipped_total.load(Ordering::Relaxed),
        ));
        // 未识别事件按类型码打 label；无样本时不输出任何序列（而非输出 0），
        // 这样 `absent()` / `> 0` 两种告警写法都成立。
        if let Ok(guard) = c.unhandled_events.lock()
            && !guard.is_empty()
        {
            out.push_str(
                "# HELP rill_cdc_unhandled_events_total Undecoded binlog events skipped, by event type code\n\
                 # TYPE rill_cdc_unhandled_events_total counter\n",
            );
            for (code, count) in guard.iter() {
                out.push_str(&format!(
                    "rill_cdc_unhandled_events_total{{event_type=\"{code}\"}} {count}\n"
                ));
            }
        }
        // 位点用 file label 暴露，便于 Grafana 区分 binlog 轮转前后的位点序列。
        let file = c
            .checkpoint_file
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        out.push_str(&format!(
            "# HELP rill_cdc_checkpoint_position Current binlog position\n\
             # TYPE rill_cdc_checkpoint_position gauge\n\
             rill_cdc_checkpoint_position{{file=\"{file}\"}} {}\n",
            c.checkpoint_pos.load(Ordering::Relaxed)
        ));
        // lag 在 scrape 时按当前时间动态计算，空闲期间持续增长，可正确触发告警。
        out.push_str(&Self::gauge_line(
            "rill_cdc_checkpoint_lag_seconds",
            "Seconds between last event time and now (computed at scrape time)",
            self.current_lag_seconds(),
        ));
        out.push_str(&Self::gauge_line(
            "rill_cdc_last_event_timestamp_seconds",
            "Unix timestamp of the last event",
            c.last_event_ts.load(Ordering::Relaxed),
        ));
        out
    }

    /// 启动 /metrics HTTP 端点。返回的 handle 被遗忘，随进程生命周期结束。
    pub fn serve(self: Arc<Self>, listen: &str) -> Result<()> {
        let listener = std::net::TcpListener::bind(listen)
            .with_context(|| format!("bind metrics listener {listen}"))?;
        listener.set_nonblocking(true)?;
        let listener = TcpListener::from_std(listener)?;
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = match listener.accept().await {
                    Ok(pair) => pair,
                    Err(e) => {
                        // accept 持续失败时短暂退避，避免忙循环打满 CPU。
                        tracing::warn!(target: "rill_cdc::metrics", error = %e, "metrics accept failed; backing off");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let metrics = Arc::clone(&self);
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = socket.read(&mut buf).await;
                    let body = metrics.render();
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        Ok(())
    }
}

pub fn from_config(config: &MetricsConfig) -> Result<Arc<Metrics>> {
    let metrics = Arc::new(Metrics::new()?);
    if config.enabled {
        Arc::clone(&metrics).serve(&config.listen)?;
        tracing::info!(target: "rill_cdc::metrics", listen = %config.listen, "metrics endpoint started");
    }
    Ok(metrics)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_contains_expected_metrics() {
        let metrics = Metrics::new().unwrap();
        metrics.inc_event("insert");
        metrics.inc_event("ddl");
        metrics.inc_reconnect();
        metrics.inc_spill();
        metrics.set_checkpoint("binlog.000001", 12345);
        metrics.set_last_event(1_700_000_000);
        let text = metrics.render();
        assert!(text.contains("rill_cdc_events_total{op=\"insert\"} 1"));
        assert!(text.contains("rill_cdc_events_total{op=\"ddl\"} 1"));
        assert!(text.contains("rill_cdc_ddl_total 1"));
        assert!(text.contains("rill_cdc_reconnects_total 1"));
        assert!(text.contains("rill_cdc_big_tx_spills_total 1"));
        assert!(text.contains("rill_cdc_checkpoint_position{file=\"binlog.000001\"} 12345"));
    }

    /// 未识别事件必须能从指标里看出来：这是「静默丢数据」唯一的可观测出口。
    #[test]
    fn unhandled_events_are_counted_by_type() {
        let metrics = Metrics::new().unwrap();
        assert!(!metrics.render().contains("rill_cdc_unhandled_events_total"));
        metrics.inc_unhandled(40);
        metrics.inc_unhandled(40);
        metrics.inc_unhandled(0xfe);
        let text = metrics.render();
        assert!(text.contains("rill_cdc_unhandled_events_total{event_type=\"40\"} 2"));
        assert!(text.contains("rill_cdc_unhandled_events_total{event_type=\"254\"} 1"));
    }

    #[test]
    fn lag_is_zero_before_any_event() {
        let metrics = Metrics::new().unwrap();
        assert_eq!(metrics.current_lag_seconds(), 0);
    }

    #[test]
    fn lag_grows_after_last_event() {
        let metrics = Metrics::new().unwrap();
        let now = chrono::Utc::now().timestamp();
        metrics.set_last_event(now - 30);
        let lag = metrics.current_lag_seconds();
        assert!((30..35).contains(&lag), "unexpected lag: {lag}");
    }

    #[test]
    fn lag_is_clamped_for_future_timestamp() {
        let metrics = Metrics::new().unwrap();
        let now = chrono::Utc::now().timestamp();
        metrics.set_last_event(now + 3600);
        assert_eq!(metrics.current_lag_seconds(), 0);
    }
}
