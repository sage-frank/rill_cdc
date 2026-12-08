# rill_cdc

用 Rust 编写的 MySQL binlog 实时 CDC（Change Data Capture）工具。从 MySQL 主库读取 ROW 格式 binlog，把行级变更与 DDL 事件以 JSONL 追加写入文件，支持断点续传、GTID 起点、全量快照衔接与 Prometheus 指标。

## 特性

- **实时增量捕获**：基于 `mysql-replication` 拉取 ROW binlog，按事务缓冲后整批落盘（`flush = "per_tx"`），保证事务内顺序。
- **断点续传**：位点（binlog file + pos）与表结构元数据持久化到 `state/*.json`，进程被强杀后重启从上次位点继续，不重放、不丢失。
- **GTID 支持**：`--from-gtid` / `[start] mode = "gtid"` 指定 GTID 集合起点，内部按区间合并（`uuid:1,2,3` → `uuid:1-3`）；同时记录 GTID 集合便于切换与校验。
- **复合主键**：主键列顺序取自 `information_schema.STATISTICS.SEQ_IN_INDEX`，事件里 `pk` 为对象（如 `{"role_id":9,"menu_id":99}`），快照分页用行构造器 `(a,b) > (?,?)` 做 keyset，仍可走索引。无主键表仍被拒绝——它既没有稳定 dedup_key 也无法分页。
- **全量快照衔接**：`snapshot` 子命令以 keyset 分页导出存量数据（`FLUSH TABLES WITH READ LOCK` 取一致性位点），输出 `snapshot` 事件后由 `run` 从该位点接管增量。快照中断后重启自动从上次主键游标续做，已完成表不再重导。
- **连接加密**：`[tls]` 支持 `required` / `verify_ca` / `verify_identity` 三档，可配 CA 与客户端证书（mTLS）。`preflight` 会读取会话的 `Ssl_cipher` 确认连接**确实**加密，而不是只看配置。
- **写满不丢数据**：输出磁盘满时按指数退避重试并保持进程存活，位点不前进；失败时把文件截断回上一个完整行边界，避免半行污染 JSONL。
- **DDL 不阻断数据流**：DDL 以原始 SQL 输出（`op = "ddl"`），并触发元数据刷新，后续行事件按新表结构解码；刷新失败只告警跳过，进程不退出。
- **确定性幂等键**：`dedup_key` 由 `source::table::pk` 生成（DDL 为 `source::schema.ddl@file:pos`）。`pk` 是「列名 → 值」的对象，复合主键同样适用，如 `role_id=9␟menu_id=99`（␟ 为不可见分隔符）；`event_id` 是 uuid v5 派生，保证同一条变更重复投递时可被下游幂等去重。
- **韧性**：读超时/网络中断自动重连（指数退避）、binlog 被 purge 时启动期明确报错并给出修复建议、事务缓冲超限自动 spill 到磁盘。
- **可观测**：可选 Prometheus 文本端点（`/metrics`），暴露事件数、按类型的计数、重连次数、跳过行数、当前位点与 lag。
- **输出轮转**：按 `max_size_mb` 轮转 `events.jsonl`（Windows 下也安全，轮转前关闭句柄）。

## 环境要求

| 项 | 要求 |
| --- | --- |
| Rust | **≥ 1.88**（edition 2024 的 `let`-chains 在此稳定），`cargo fmt` / `cargo clippy` 已随 `rust-toolchain.toml` 声明 |
| MySQL | 5.7 / 8.0 |
| binlog | `log_bin = ON`、`binlog_format = ROW`、`binlog_row_image = FULL` |
| 必须关闭的开关 | `binlog_transaction_compression = OFF`、`binlog_row_value_options = ''` |
| TLS | 源库 `require_secure_transport = ON` 时必须配置 `[tls]`；支持自签 CA 与双向认证 |
| 建议值 | `binlog_row_metadata = FULL`（MINIMAL 下元数据只能依赖 `information_schema`，仅告警不阻断） |
| 账号权限 | `SELECT`、`REPLICATION SLAVE`、`REPLICATION CLIENT`、`RELOAD`（快照加锁需要） |
| 主键 | 目标表需有**单列主键**，无主键或复合主键的表会被跳过并告警 |

## 快速开始

```bash
# 1. 构建
cargo build --release

# 2. 准备配置（config.toml 已被 .gitignore 忽略，避免真实库名/路径进版本库）
cp config.example.toml config.toml
#   然后按需修改 source_id、[selection] schemas、state/output 路径

# 3. 配置数据库连接（走环境变量，避免密码进配置文件）
#    Linux / macOS
export RILLCDC_MYSQL_URL='mysql://user:pass@127.0.0.1:3306/your_db'
#    Windows CMD
set RILLCDC_MYSQL_URL=mysql://user:pass@127.0.0.1:3306/your_db
#    Windows PowerShell
$env:RILLCDC_MYSQL_URL="mysql://user:pass@127.0.0.1:3306/your_db"

# 4. 上线前自检：binlog 配置、危险变量、表主键
./target/release/rill_cdc preflight

# 5. 全量快照（输出 snapshot 事件，并写入引导位点）
./target/release/rill_cdc snapshot

# 6. 增量消费
./target/release/rill_cdc run
```

默认读 `config.toml`，可用 `-c/--config` 指定其他配置文件。

## 命令

| 命令 | 说明 |
| --- | --- |
| `preflight` | 校验 `log_bin`、`binlog_format = ROW`、`binlog_row_image`、账号权限，并列出将被跳过的表 |
| `snapshot` | 导出存量数据到输出文件，记录一致的 binlog 位点作为增量起点；中断后自动续传 |
| `snapshot --restart-snapshot` | 忽略已记录的进度，从头重新导出（生成新的 `snapshot_id`） |
| `run` | 增量消费 binlog，持续追加事件到输出文件 |
| `run --from-pos binlog.000007:12345` | 从指定位点开始（覆盖配置与已存 state） |
| `run --from-gtid <gtid_set>` | 从指定 GTID 集合开始（需源库 `gtid_mode = ON`） |
| `run --reset-state` | 备份并删除 state/gtid/bootstrap 后重新决定起点（会重新生成 snapshot_id） |
| `run --once` | 捕获到一个事务批次后退出，便于调试 |

### preflight 校验哪些东西

上线前自检的目的不是「打印一堆信息」，而是**把静默失效提前变成显式失败**。以下变量会直接
导致工具照常运行却产出空流或残缺行，因此一律硬校验（不满足即退出）：

| 变量 | 不满足时的后果 |
| --- | --- |
| `log_bin` / `binlog_format` | 没有 binlog 或非 ROW，拿不到行变更 |
| `binlog_row_image` | 与配置的 `row_image` 不一致，行镜像残缺或多余 |
| `binlog_transaction_compression` | ON 时事务被压成不透明 payload，100% 丢数据 |
| `binlog_row_value_options` | 含 `PARTIAL_JSON` 时 UPDATE 只带 diff，行镜像无法还原 |
| `require_secure_transport` | ON 且 `[tls] mode = "disabled"` 时连接被拒绝（error 3159） |

另外会给出 WARN 而不拦截：`binlog_row_metadata` 非 FULL、`binlog_expire_logs_seconds` 小于 1 天
（决定停机后位点还能否续传）、`server_id` 与源库冲突。

## 连接加密（TLS）

默认明文连接，与早期版本行为一致。源库开了 `require_secure_transport` 时必须在
`config.toml` 里配置，否则 `preflight` 直接拦下：

```toml
[tls]
mode = "verify_identity"        # 校验证书链 + 主机名
ca_file = "/etc/mysql/ca.pem"   # 自签 CA 时必须给；用公有 CA 可留空
```

| mode | 行为 | 适用场景 |
| --- | --- | --- |
| `disabled` | 明文 | 同机 / 内网可信链路 |
| `required` | 强制加密，不校验证书 | 只要求不被窃听；**不能防中间人** |
| `verify_ca` | 校验证书链，跳过主机名 | 用 IP 直连、证书 CN 与地址不一致 |
| `verify_identity` | 校验证书链 + 主机名 | 生产推荐 |

双向认证（mTLS）再加 `cert_file` 与 `key_file`（PEM，必须成对）。

两条连接路径（sqlx 查询与 binlog 流）由同一份配置决定，不存在「查询加密、binlog 明文」
的割裂状态。`preflight` 会读取当前会话的 `Ssl_cipher`：配置了加密但实际是明文时直接失败，
因为「配置看起来对」和「真的加密了」是两件事。

### 两个必须知道的证书细节

**1. MySQL 自动生成的证书没有 SAN，`verify_ca` / `verify_identity` 会失败。**

MySQL 8.0 首次启动自动生成的 `ca.pem` / `server-cert.pem` 里**没有 subjectAltName**。
rustls 0.23 对这种情况返回 `NotValidForNameContext`，而 sqlx 0.8 的「跳过主机名」校验器
只认旧的 `NotValidForName` 变体，于是 `verify_ca` 也会报：

```
invalid peer certificate: certificate not valid for name "10.0.0.5";
certificate is not valid for any names (according to its subjectAltName extension)
```

这不是配置写错了，是证书本身不可用于校验。三条出路：

- 换一套带 SAN 的证书（推荐，用 IP 直连时把 `IP:<地址>` 写进 SAN）；
- 该源库降到 `mode = "required"`——加密仍在，但放弃证书校验；
- 保持 `disabled`，在国内网段自行保证链路安全。

**2. `ca_file` 留空时用的是**内置的 Mozilla 根证书**，不读系统 CA 库。**

本构建的 TLS 后端是 `rustls` + `webpki-roots`（ring 加密实现，不依赖 cmake/nasm）。
好处是行为在不同机器上一致；代价是**企业内网自建 CA 若已导入系统信任库，这里不认**，
必须显式写 `ca_file`。公有 CA（Let's Encrypt / DigiCert 等）签发的证书留空即可。

## 配置

`config.toml` 主要字段（完整带注释的模板见 [`config.example.toml`](config.example.toml)）：

| 字段 | 说明 |
| --- | --- |
| `source_id` | 数据源标识，参与 `dedup_key` 生成，需稳定不变 |
| `url_env` | 存放 MySQL DSN 的环境变量名（默认 `RILLCDC_MYSQL_URL`） |
| `server_id` | 伪装从库的 server_id，同一源库上多个实例必须不同 |
| `row_image` | `full`（推荐）/ `minimal`，需与源库 `binlog_row_image` 一致 |
| `state_file` / `bootstrap_file` / `gtid_file` | 位点、快照引导、GTID 状态文件路径 |
| `[selection] mode` | `all` / `include`，`include` 时用 `[[selection.tables]]` 指定表 |
| `[output] file` | 输出 JSONL 路径；`flush` 支持 `per_tx` / `per_event` |
| `[output] max_size_mb` | 单文件大小上限，超过后轮转 |
| `[start] mode` | `saved` / `end` / `manual` / `gtid` |
| `[runtime] read_timeout_secs` | 读超时，**必须大于 30**（crate 内置 30 秒心跳），默认 60 |
| `[runtime] max_pending_events/bytes` | 单事务事件缓冲上限，超限 spill 到磁盘 |
| `[metrics] enabled/listen` | 是否暴露 Prometheus 端点及监听地址 |
| `[output] retry_on_write_error` | 写失败（磁盘满等）时是否退避重试并保持存活，默认 `true` |
| `[output] write_retry_max_backoff_secs` | 重试退避上限，默认 60 秒 |
| `[tls] mode` | `disabled`（默认）/ `required` / `verify_ca` / `verify_identity` |
| `[tls] ca_file` | CA 证书路径（PEM）；`verify_*` 留空则使用内置根证书 |
| `[tls] cert_file` / `key_file` | 客户端证书与私钥，双向认证（mTLS）时成对提供 |

## 输出格式

每行一个 JSON 事件，`op` 取值为 `snapshot` / `insert` / `update` / `delete` / `ddl`：

```json
{"event_id":"1f3c881e-8731-51ae-88f1-8cf061b83f61","dedup_key":"demo:demo.t_order:id=2","version":"binlog.000007:483460","source_id":"demo","schema":"demo","table":"t_order","op":"update","phase":"incremental","binlog_file":"binlog.000007","binlog_pos":483460,"gtid":null,"event_time":"2026-12-07T07:55:17+00:00","pk":{"id":2},"changed":["status","amount"],"before":{...},"after":{...},"txn_id":"pos:binlog.000007:483201","txn_seq":1,"txn_size":3}
```

字段语义、幂等键规则、`version` 比较算法、类型映射（ENUM/SET/BLOB/DECIMAL/TIMESTAMP）、下游落库建议与已知限制，见 **[docs/downstream.md](docs/downstream.md)**。

## 指标

`[metrics] enabled = true` 后访问 `http://127.0.0.1:9098/metrics`：

- `rill_cdc_events_total{op=...}` 按类型的事件计数
- `rill_cdc_ddl_total` DDL 事件数
- `rill_cdc_reconnects_total` 重连次数
- `rill_cdc_errors_total` 可恢复错误数
- `rill_cdc_big_tx_spills_total` 大事务落盘次数
- `rill_cdc_rows_skipped_total` 因元数据缺失被跳过的行数
- `rill_cdc_output_write_errors_total` 输出写失败次数（磁盘满、配额超限）
- `rill_cdc_output_write_retries_total` 写重试次数
- `rill_cdc_output_stalled` 1 表示正卡在写重试上（位点停滞，进程仍存活）
- `rill_cdc_unhandled_events_total{event_type=...}` 未能解码的事件数（按事件类型码）。
  **非零即代表有事件被跳过**，应据此告警；正常情况下该序列不出现
- `rill_cdc_checkpoint_position{file=...}` 当前位点
- `rill_cdc_checkpoint_lag_seconds` 距最近一次事件的时间差（渲染时动态计算）
- `rill_cdc_last_event_timestamp_seconds` 最近一次事件的 Unix 时间戳

## 不支持的事件：显式失败而非静默跳过

binlog 里有两类事件本实现无法解码。它们**不会被跳过**——跳过会让位点越过这些变更，
造成不可检测的数据缺口，因此进程会主动终止并给出修复指引：

| 事件 | 触发条件 | 处置 |
| --- | --- | --- |
| `TRANSACTION_PAYLOAD` (type 40) | 源库 `binlog_transaction_compression=ON` | 终止，要求关闭压缩后重跑 snapshot |
| `PARTIAL_UPDATE_ROWS` (type 39) | 源库 `binlog_row_value_options` 含 `PARTIAL_JSON` | 终止，要求清空该变量 |

`XA PREPARE` 事件（type 38）被当作事务结束标记处理：MySQL 在 prepare 时就已把事务写入
binlog，若不借此刷出事务缓冲，这批行事件会滞留到下一个 `BEGIN` 被清空，整批静默丢失。

其余未知事件类型不会终止进程（否则 MySQL 一旦新增事件类型就会打挂常驻服务），
但会记 WARN（每种类型只报一次）并累加 `rill_cdc_unhandled_events_total`。

## 一致性保证

- 事务内的多个行事件在同一批次写入，并共享 `txn_id`、带 `txn_seq`（0 起始）与 `txn_size`（总数）。下游用 `txn_seq == txn_size - 1` 即可判断事务收齐并原子应用，不必依赖「下一条事件是否换了 txn_id」。
- `txn_id` 形如 `gtid:<uuid>:<gno>`（源库开启 GTID）或 `pos:<binlog_file>:<pos>`（未开启），跨重放稳定。DDL 是单事件事务（`txn_seq=0`、`txn_size=1`）；快照事件没有事务语义，不带这三个字段。
- 语义为 **at-least-once**：重复运行 snapshot、或重连后重复投递同一事务，都会产生相同 `dedup_key` 的事件，需下游按 `dedup_key` + `version` 去重（详见 docs/downstream.md 第 5、6 节）。
- 快照续传时沿用**原来的 watermark** 作为增量起点，而重启后的新事务视图比它更新，因此两次位点之间的变更会被重放一次——宁可重复，不可漏。续传期间跨表一致性降级为「每表各自时刻的视图」，不再有单事务快照的全局一致。

## 已知限制

- 表需单列主键；复合主键 / 无主键表被跳过（`preflight` 会列出）。
- UPDATE 修改主键时，`dedup_key` 使用变更后的主键，下游按 `dedup_key` upsert 会残留旧主键行。
- `TRUNCATE TABLE` 以 DDL 事件输出，不会自动清空下游镜像表。
- `ALTER TABLE ... RENAME TO` 语法在新表元数据建立前的行事件会被跳过并计入 `rill_cdc_rows_skipped_total`。
- GTID 起点要求源库 `gtid_mode = ON`，否则 `--from-gtid` 直接报错退出。
- 快照续传后跨表不再是同一时刻的视图；要求严格全局一致时必须 `--restart-snapshot` 重来。
- 写重试会阻塞读线程（最长一个退避周期，默认 60 秒），期间 Ctrl+C 的退出会相应延迟。

## 版本

```bash
$ rill_cdc -V
rill_cdc 0.2.0 (1cb6d4a)
```

括号内是构建时的 git 短 SHA（工作区有未提交改动时带 `-dirty`），排查问题时先对这里。

**任何代码改动都必须升版本并写 CHANGELOG**：CI 的 `version` job 会在检测到 `src/`、
`tests/`、`build.rs`、`Cargo.toml`、`Cargo.lock` 有变更而 `version` 未前进时失败。
`0.x` 阶段不兼容变更升 MINOR，纯修复升 PATCH；发版打 `vX.Y.Z` tag。
完整规则、发版流程与 `1.0` 门槛清单见 **[docs/versioning.md](docs/versioning.md)**。

## 目录结构

```text
rill_cdc/
├── Cargo.toml                   依赖与 [lints] 策略（unsafe_code = forbid）
├── build.rs                     构建期注入 git SHA，供 --version 追溯提交
├── rust-toolchain.toml          固定 stable + rustfmt/clippy 组件
├── config.example.toml          配置模板；真实 config.toml 已被 .gitignore 忽略
├── CHANGELOG.md                 版本变更记录（发版时与 Cargo.toml 版本必须一致）
├── .github/workflows/ci.yml     version 校验 + fmt --check + clippy -D warnings + test
├── scripts/check-version.sh     版本/CHANGELOG/tag 一致性校验，本地与 CI 共用
├── README.md
├── docs/
│     downstream.md              下游消费对接文档
│     versioning.md              版本策略与 1.0 门槛清单
├── tests/                       集成测试（只依赖公开 API）
└── src/
      main.rs            可执行入口（仅调用 cli::run，便于 tests/ 覆盖内部模块）
      lib.rs             模块树与分层约定
      cli.rs             CLI 参数解析与子命令编排
      config.rs          配置解析与默认值
      model.rs           事件模型与幂等键生成
      metrics.rs         Prometheus 指标
      preflight.rs       上线前自检
      snapshot.rs        全量快照（keyset 分页 + 一致性位点 + 断点续传）
      state.rs           位点/元数据持久化、位点校验、状态重置
      sink.rs            JSONL 输出与文件轮转
      source/            唯一与 MySQL 打交道的层
        conn.rs          连接构造（含 TLS）/ 会话变量 / master status / binlog 列表
        tls.rs           TLS 配置到 sqlx 与 binlog 两条连接路径的映射
        metadata.rs      表结构元数据、SQL 片段拼装
        binlog_pos.rs    GTID → binlog 位点映射
      decode/            纯解码层（无 IO、无 async，可脱离数据库单测）
        temporal.rs      MySQL 时间类型（DATE/DATETIME2/TIMESTAMP2/TIME2）
        value.rs         binlog 字段值 → JSON
        gtid_set.rs      GTID 集合合并
      ddl/
        mod.rs           DDL 语句解析（去注释、拆语句、提取表名）
        decide.rs        DDL 处理决策（是否输出、是否刷新元数据）
      pipeline/
        mod.rs           增量编排：worker 循环 + DDL 后元数据刷新
        stream.rs        binlog 读循环与重连
        rows.rs          Rows 事件 → CdcEvent
        txn.rs           事务事件缓冲（内存 + spill）
```

分层方向单向向下，`decode` / `ddl` 内不出现 `sqlx` 与 `async`：

```text
cli  →  pipeline  →  { source, decode, ddl, sink, state }  →  { model, config }
```

## 测试

| 命令 | 作用 | 依赖 |
| --- | --- | --- |
| `cargo test --all-targets` | 单测（事件契约、DDL 解析、续传模型、sink 截断/重试、preflight 校验） | 无 |
| `bash scripts/e2e.sh` | 真实 MySQL：preflight(TLS) / 快照强杀续传 / 增量事务与 DDL / 位点 purge | docker、openssl、python3 |
| `bash scripts/enospc.sh` | 4MB tmpfs 上制造真实 `ENOSPC`，验证存活、截断与恢复 | docker、Linux 版二进制 |
| `bash scripts/stability.sh --minutes 4320` | 持续写入 + 随机强杀，追平后校验不丢行 | docker、python3 |

`enospc.sh` 需要 Linux 版二进制，在容器里编译即可（不必装交叉工具链）：

```bash
docker run --rm -v "$PWD:/src" -w /src -e CARGO_TARGET_DIR=/build \
  -v rill-build:/build rust:1.89-bookworm cargo build --release
```

两个脚本都会自己起 MySQL 容器，跑完销毁；`--keep` 可保留现场。中间产物在 `.e2e/`、
`.enospc/`、`.stability/`，均已被 gitignore。

## 许可

MIT，见 [LICENSE](LICENSE)。
