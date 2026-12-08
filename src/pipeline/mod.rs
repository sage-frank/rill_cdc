//! 增量流水线：编排 worker、驱动读循环、处理 DDL 后的元数据刷新。

pub mod errors;
pub mod rows;
pub mod stream;
pub mod txn;
pub mod unhandled;

use crate::config::Config;
use crate::ddl::decide::RefreshRequest;
use crate::decode::gtid_set::GtidState;
use crate::metrics::Metrics;
use crate::pipeline::stream::run_blocking;
use crate::sink::JsonlSink;
use crate::state::BinlogState;
use crate::state::save_state;
use anyhow::{Context, Result};
use mysql_canal::TableMeta;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

pub type TableKey = (String, String);

pub struct StreamOutcome {
    pub sink: JsonlSink,
    pub state: BinlogState,
    pub gtid: GtidState,
    pub refresh: Option<RefreshRequest>,
    pub ended: bool,
}

pub(crate) fn commit_gtid(
    gtid_state: &mut GtidState,
    current_gtid: &Option<String>,
    gtid_file: &str,
) -> Result<()> {
    if let Some(gtid) = current_gtid
        && let Some((uuid, gno)) = gtid.rsplit_once(':')
        && let Ok(gno) = gno.parse::<i64>()
    {
        gtid_state.executed_set =
            crate::decode::gtid_set::append_gtid(&gtid_state.executed_set, uuid, gno);
        gtid_state.last_gtid = Some(gtid.clone());
        crate::decode::gtid_set::save_gtid_state(gtid_state, gtid_file)?;
    }
    Ok(())
}

/// 增量主循环的编排入口。
///
/// 入参就是一次运行的完整上下文（配置、位点、GTID、sink、连接池、退出开关、指标），
/// 把它们打成一个 struct 只是把 8 个名字换成 8 个字段，调用点不会更清晰，
/// 故放行 `too_many_arguments`。
#[allow(clippy::too_many_arguments)]
pub async fn run(
    config: &Config,
    state: BinlogState,
    gtid_state: GtidState,
    mut sink: JsonlSink,
    pool: &sqlx::mysql::MySqlPool,
    once: bool,
    stop: Arc<AtomicBool>,
    metrics: Arc<Metrics>,
) -> Result<()> {
    let mut state = state;
    let mut gtid_state = gtid_state;
    let mut refresh: Option<RefreshRequest>;
    loop {
        let metas: HashMap<TableKey, TableMeta> = state
            .tables
            .iter()
            .map(|t| ((t.schema.clone(), t.table.clone()), t.clone()))
            .collect();
        // 主键列顺序每次进 worker 前重取一次：DDL 可能刚改过主键，
        // 而状态文件里缓存的只是列信息（不含主键顺序）。
        let mut pk_columns: HashMap<TableKey, Vec<String>> = HashMap::new();
        for table in &state.tables {
            let key = (table.schema.clone(), table.table.clone());
            match crate::source::metadata::fetch_primary_key_columns(
                pool,
                &table.schema,
                &table.table,
            )
            .await
            {
                Ok(cols) => {
                    pk_columns.insert(key, cols);
                }
                Err(error) => tracing::warn!(
                    target: "rill_cdc::pipeline",
                    schema = %table.schema,
                    table = %table.table,
                    %error,
                    "cannot resolve primary key; rows of this table will be skipped"
                ),
            }
        }
        let run_config = config.clone();
        let run_state = state.clone();
        let run_gtid = gtid_state.clone();
        let run_stop = Arc::clone(&stop);
        let run_metrics = Arc::clone(&metrics);
        let outcome = tokio::task::spawn_blocking(move || {
            run_blocking(
                run_config,
                run_state,
                run_gtid,
                metas,
                pk_columns,
                sink,
                once,
                run_stop,
                run_metrics,
            )
        })
        .await
        .context("binlog worker task failed")??;
        sink = outcome.sink;
        state = outcome.state;
        gtid_state = outcome.gtid;
        refresh = outcome.refresh;
        if let Some(req) = refresh.take() {
            // 先移除旧元数据：即使刷新失败也不能让旧 schema 继续错误解码新行。
            state
                .tables
                .retain(|t| !(t.schema == req.schema && t.table == req.table));
            // RENAME TABLE：旧表已不存在，一并移除其元数据，避免残留导致错乱。
            if let Some((old_schema, old_table)) = &req.old_table {
                state
                    .tables
                    .retain(|t| !(t.schema == *old_schema && t.table == *old_table));
            }
            if req.ddl_type != "drop_table" {
                match crate::source::metadata::fetch_table_meta(pool, &req.schema, &req.table).await
                {
                    Ok(meta) => state.tables.push(meta),
                    Err(error) => {
                        // 典型场景：include 模式下新建的表没有单列主键，无法生成稳定 dedup_key。
                        // 只警告并跳过该表，绝不能终止常驻进程（否则一条 DDL 就能打挂 CDC）。
                        tracing::warn!(
                            target: "rill_cdc::ddl",
                            schema = %req.schema,
                            table = %req.table,
                            ddl_type = %req.ddl_type,
                            %error,
                            "metadata refresh failed after DDL; table will not be decoded until it is fixed"
                        );
                    }
                }
            }
            save_state(&state, &config.state_file)?;
            tracing::info!(
                target: "rill_cdc::ddl",
                schema = %req.schema,
                table = %req.table,
                ddl_type = %req.ddl_type,
                "metadata refresh completed after DDL"
            );
            continue;
        }
        if outcome.ended || stop.load(Ordering::Relaxed) {
            break;
        }
        // worker 正常返回但既无刷新请求、也未结束/停止，属于非预期路径。
        // 明确记录，避免再次出现"进程静默退出却无从排查"。
        tracing::warn!(
            target: "rill_cdc::worker",
            "worker exited without refresh/end/stop; stopping consumer"
        );
        break;
    }
    Ok(())
}
