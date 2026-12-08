# 变更日志

本文件格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循 [语义化版本](https://semver.org/lang/zh-CN/)。

`0.x` 阶段判定规则：**不兼容变更升 MINOR**（`0.2.0` → `0.3.0`），
新增能力升 MINOR，纯修复升 PATCH。进入 `1.0.0` 后按标准 SemVer。

## [Unreleased]

## [0.2.0] - 2026-12-08

事件契约有破坏性变更，与 `0.1.0` 的输出**不可混用**，升级需重跑 `snapshot`。

### 新增

- 增量事件携带事务边界：`txn_id`、`txn_seq`（0 起始）、`txn_size`。下游可用
  `txn_seq == txn_size - 1` 判断事务收齐并原子应用，不再依赖「下一条事件是否换了
  txn_id」。spill 到磁盘后回读的事件同样保持连续的 `txn_seq`。
- `rill_cdc_unhandled_events_total{event_type}` 指标：未能解码的 binlog 事件按类型码
  计数，非零即代表有事件被跳过，可据此告警。
- `preflight` 硬校验 `binlog_transaction_compression`、`binlog_row_value_options`、
  `require_secure_transport`，把「照常运行但 100% 丢数据」的配置提前变成显式失败。
- `XA PREPARE` 事件作为事务结束标记处理，避免这批行事件滞留到下一个 `BEGIN` 被清空。

### 变更

- 目录按 `cli → pipeline → {source, decode, ddl, sink, state} → {model, config}` 分层重组，
  拆出 `lib.rs` 使集成测试可只依赖公开 API；最大单文件从 1040 行降到 395 行。
- 程序名、指标前缀、state 文件名统一为 `rill_cdc` / `rill_cdc_*`。

### 破坏性变更

- `event_id` 的 UUID v5 命名空间改为 `rill_cdc-v1`，同一行变更生成的 `event_id` 与
  `0.1.0` 不同；依赖 `event_id` 做幂等的下游需改用 `dedup_key` 或接受重建。
- 指标名由旧前缀改为 `rill_cdc_*`，既有 dashboard / 告警规则需同步修改。
- `config.toml` 退出仓库，仓库只保留 `config.example.toml`；真实配置需本地复制。

## [0.1.0] - 2026-12-07

首个可运行版本。

### 新增

- 基于 `mysql-replication` 拉取 ROW binlog，按事务缓冲后整批落盘（`flush = "per_tx"`）。
- 位点（binlog file + pos）与表结构元数据持久化，支持进程被强杀后从上次位点续传。
- `--from-gtid` / `[start] mode = "gtid"` 指定 GTID 集合起点，内部按区间合并。
- `snapshot` 子命令：keyset 分页导出存量数据，`FLUSH TABLES WITH READ LOCK` 取一致性位点。
- DDL 以原始 SQL 输出并触发元数据刷新，刷新失败只告警不退出。
- `dedup_key` 确定性生成，`event_id` 为 UUID v5 派生，支持下游幂等去重。
- 读超时 / 网络中断自动重连（指数退避），binlog 被 purge 时明确报错并给出修复建议，
  事务缓冲超限自动 spill 到磁盘。
- Prometheus 文本端点（`/metrics`）与 `events.jsonl` 按大小轮转。

[Unreleased]: https://github.com/sage-frank/rill_cdc/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/sage-frank/rill_cdc/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/sage-frank/rill_cdc/releases/tag/v0.1.0
