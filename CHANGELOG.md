# 变更日志

本文件格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循 [语义化版本](https://semver.org/lang/zh-CN/)。

`0.x` 阶段判定规则：**不兼容变更升 MINOR**（`0.2.0` → `0.3.0`），
新增能力升 MINOR，纯修复升 PATCH。进入 `1.0.0` 后按标准 SemVer。

## [Unreleased]

## [0.4.0] - 2026-12-08

支持复合主键。这是**破坏性变更**：`pk` 字段与 `dedup_key` 的形态变了，升级需重新快照并
通知下游调整解析。

### 破坏性变更

- **`pk` 由标量改为对象**：`"pk": 1` → `"pk": {"id": 1}`；复合主键为
  `"pk": {"role_id": 9, "menu_id": 99}`。统一成对象后下游不必按主键列数分支。
- **`dedup_key` 格式变化**：`demo:demo.t_order:1` → `demo:demo.t_order:id=1`。
  主键部分按键名排序拼接（分隔符 U+001F），因此与 DDL 里的书写顺序无关。
- **`event_id` 随之变化**：uuid v5 的输入包含主键串，所有历史事件 ID 都会不同。
- 状态文件换了类型（`mysql_canal::State` → 自有 `BinlogState`），字段形状一致，
  旧文件可直接读；但**不再执行**上游「每表恰好一个非空主键」的校验。

### 新增

- **复合主键**：主键列顺序取自 `information_schema.STATISTICS.SEQ_IN_INDEX`，
  行解码按该顺序组装 `pk` 对象；缺失任一主键列直接报错，不写出无法去重的事件。
- **快照多列 keyset 分页**：单列退化为 `c > ?`，多列用行构造器 `(a,b) > (?,?)`，
  两种写法都能命中索引；游标按主键顺序存成 JSON 数组，续传用同一条路径。
- 无主键表仍然拒绝，错误信息改为 `has no primary key`（此前报「必须恰好一个主键列」，
  对无主键表是误导）。

### 验证

- 单测新增：主键串与键书写顺序无关、单列主键也是对象形态。
- `scripts/e2e.sh` 增加复合主键断言：`t_composite` 不再被 preflight 跳过，
  增量事件 `pk={"menu_id":99,"role_id":9}`、`dedup_key` 含两列，端到端通过。

## [0.3.0] - 2026-12-08

补齐三项生产环境必需能力：加密连接、快照断点续传、输出磁盘写满。均为向后兼容的新增，
默认行为不变（TLS 默认关闭、写失败默认重试）。

### 新增

- **TLS 连接**：新增 `[tls]` 段，`mode` 支持 `disabled` / `required` / `verify_ca` /
  `verify_identity`，可配 `ca_file` 与客户端证书（mTLS，`cert_file` + `key_file`）。
  sqlx 查询与 binlog 流由同一份配置决定，不会出现「查询加密、复制明文」的割裂状态。
  `preflight` 读取会话 `Ssl_cipher`，配置了加密但实际走明文时直接失败。
- **快照断点续传**：bootstrap 文件记录每表进度（`last_pk` / `rows` / `done`），
  每 20 页或每 5 秒落盘一次。进程中断后重启自动从主键游标续做，已完成的表不再重导。
  续传沿用**原来的 watermark** 作为增量起点，宁可重复不漏；`--restart-snapshot` 可强制重来。
- **输出写满重试**：写失败时把文件截断回上一个完整行边界（避免 `write_all` 写出的半行
  污染 JSONL），再按指数退避重试，进程存活、位点不前进，磁盘腾出空间后自动继续。
  `output.retry_on_write_error = false` 可退回立即失败。
- 新指标 `rill_cdc_output_write_errors_total`、`rill_cdc_output_write_retries_total`、
  `rill_cdc_output_stalled`（1 表示位点停滞但进程存活）。

### 变更

- binlog 连接改为自行构造 `mysql::Conn` 再交给 `ReplicationStream::from_connection`：
  上游 `ConnectionConfig` 只能表达「给一个 CA 路径」，无法表达「加密但不校验证书」
  与客户端证书。超时与 `max_allowed_packet` 保持与上游一致。
- `JsonlSink` 去掉 `BufWriter`，改为显式缓冲：失败时缓冲内容可原样重写，
  而 `BufWriter` 在 drop 时会把未落盘的数据静默丢弃。
- `preflight` 对 `require_secure_transport` 的处理从「一律阻断」改为「未配置 TLS 才阻断」。
- 新增依赖 `url`（sqlx 已有传递依赖，不增加编译成本）；`sqlx` 开启 `tls-rustls-ring`、
  `mysql` 开启 `rustls-tls-ring`——两者是独立的连接实现，TLS feature 必须各开一份，
  否则运行时报「SQLx was built without TLS support enabled」。

### 修复

- **MSRV 声明错误**：`rust-version` 写的是 1.88，但依赖树（mysql-replication / mysql-canal
  2.2.1、uuid 1.29）要求 rustc ≥ 1.89。本地 stable 1.100 掩盖了这个问题，直到在 1.88
  容器里编译才暴露。已改为 1.89。
- **强杀后残留半行会污染 JSONL**：`write_all` 被 SIGKILL 打断可能只写进半行，重启后
  直接追加会让整个文件从此无法解析。现在 `JsonlSink::open` 先把文件截断到最后一个换行符。
- **`[tls]` 证书路径没跟随配置目录解析**：`state_file` / `output.file` 等都以配置文件
  所在目录为基准，唯独 `ca_file` / `cert_file` / `key_file` 没有；空字符串还会被拼成目录
  路径。已统一，并让空值原样保留（表示「用内置根证书」）。
- **快照进度落盘过稀**：`PROGRESS_SAVE_PAGES` 20 → 5，崩溃后的重放窗口从 2 万行降到 5 千行。

### 测试与验证工具

- `scripts/e2e.sh`：起真实 MySQL 容器，跑 preflight（TLS）/ 快照 SIGKILL 续传 / 增量
  事务边界与 DDL / 位点 purge 四条链路并断言结果。
- `scripts/enospc.sh`：在 4MB tmpfs 上制造真实 `ENOSPC`，验证进程存活、位点不前进、
  半行被截断、腾出空间后自动恢复。
- `scripts/stability.sh`：持续写入 + 随机强杀 + 追平校验，支持 `--minutes 4320` 跑 72 小时。
- 新增 `LICENSE`（MIT）。

### 已知限制

- **MySQL 自动生成的证书不能用于证书校验。** 那套 `ca.pem` / `server-cert.pem` 没有
  subjectAltName，rustls 0.23 返回 `NotValidForNameContext`，而 sqlx 0.8 的免主机名校验器
  只认 `NotValidForName`，因此 `verify_ca` 也会失败。要么换成带 SAN 的证书，
  要么把该源库降到 `mode = "required"`。
- `ca_file` 留空时使用内置的 Mozilla 根证书（`webpki-roots`），**不读系统信任库**；
  企业内网自建 CA 必须显式给 `ca_file`。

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

[Unreleased]: https://github.com/sage-frank/rill_cdc/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/sage-frank/rill_cdc/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/sage-frank/rill_cdc/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/sage-frank/rill_cdc/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/sage-frank/rill_cdc/releases/tag/v0.1.0
