# 版本策略

版本号是**对外契约的声明**，不是构建次数。本项目遵循
[语义化版本](https://semver.org/lang/zh-CN/)，但 `0.x` 阶段的判定与 `1.0` 之后不同。

## 1. 什么时候必须升版本

**任何进入 `main` 的改动都要升版本**，包括只改依赖、只改文档中的行为描述。
CI 的 `version` job 会用 `scripts/check-version.sh` 对比最近 tag 与工作区，
在 `src/`、`tests/`、`build.rs`、`Cargo.toml`、`Cargo.lock` 有变更而版本号未动时直接失败。

### `0.x` 阶段（当前）

| 改动性质 | 版本变化 | 例子 |
| --- | --- | --- |
| 不兼容变更 | **MINOR** | 事件字段改名 / 删除、`dedup_key` 规则变化、配置字段语义变化、指标名变化 |
| 新增能力 | **MINOR** | 新增 `txn_seq` 字段、新增子命令、新增指标 |
| 只修 bug、不改契约 | **PATCH** | 时区解码错误、重连丢事件 |

`0.x` 里 MINOR 可以破坏兼容，这是 SemVer 的明确定义——所以 `0.2.0` 的破坏性变更
不需要跳到 `0.3.0` 之外的特殊处理，但**必须在 CHANGELOG 的「破坏性变更」小节逐条列出**。

### `1.0` 之后

| 改动性质 | 版本变化 |
| --- | --- |
| 破坏对外契约 | MAJOR |
| 新增能力 | MINOR |
| 修 bug | PATCH |

## 2. CHANGELOG 写法

`CHANGELOG.md` 的**第一个 `x.y.z` 小节必须与 `Cargo.toml` 的 `version` 一致**，
否则校验失败。小节内按 `新增 / 变更 / 修复 / 破坏性变更` 分类，每条写「做了什么 + 为什么」。

开发中的改动先写在 `## [Unreleased]` 下，发版时整体挪到新版本小节。

## 3. 发版流程

```bash
# 1. 确认版本与 CHANGELOG 已更新，校验通过
bash scripts/check-version.sh

# 2. 提交后打 annotated tag（tag 名必须带 v 前缀）
git tag -a v0.2.0 -m "rill_cdc 0.2.0"

# 3. 推送提交与 tag
git push origin main
git push origin v0.2.0
```

tag 与 `Cargo.toml` 版本不一致时校验脚本会失败——防止「tag 打了但二进制里还是旧版本」。

## 4. `--version` 输出

```
$ rill_cdc -V
rill_cdc 0.2.0 (1cb6d4a)
```

括号里是构建时的 git 短 SHA，由 `build.rs` 注入；工作区有未提交改动时带 `-dirty`。
排查线上问题时先看这个值，能直接定位到提交，而不是只看到一个已经改过多次的 `0.2.0`。

## 5. 距离 `1.0` 还差什么

`1.0` 的含义是：**事件格式、CLI、配置、指标这四类对外契约冻结，破坏必须走 2.0**。
在那之前需要先补齐以下硬缺口，否则 `1.0` 只是把未完成的契约钉死。

### 必须先解决（阻断 1.0）

| # | 缺口 | 状态 | 为什么阻断 |
| --- | --- | --- | --- |
| 1 | 复合主键 / 无主键表 | 0.4.0 已解决 | `pk` 改为「列名 → 值」对象，主键顺序取自 `STATISTICS.SEQ_IN_INDEX`，快照用行构造器做 keyset。无主键表仍拒绝（无稳定 dedup_key、无法分页）。属破坏性变更，已在 CHANGELOG 单列 |
| 2 | TLS 连接 | 0.3.0 已解决 | `[tls]` 支持 `required` / `verify_ca` / `verify_identity` 与 mTLS，sqlx 与 binlog 两条路径共用配置，preflight 校验 `Ssl_cipher` |
| 3 | `snapshot` 断点续传 | 0.3.0 已解决 | 每页记录主键游标，重启后自动续传并沿用原 watermark；代价是跨表一致性降级、重叠部分靠 `dedup_key` 幂等 |
| 4 | 输出端磁盘写满 | 0.3.0 已解决 | 写失败截断回完整行边界 + 指数退避重试，进程存活、位点不前进；配置 `output.retry_on_write_error = false` 可退回立即失败 |
| 5 | 长时间稳定性验证 | **未解决** | 至少 72h 连续运行 + 强杀恢复，且要有可复现的验证脚本与结果 |

### 建议在 1.0 前完成

- `LICENSE`（公开仓库无许可证等于未授权使用）
- 事件增加 `schema_version` 字段，为后续演进留出显式版本位
- 端到端集成测试：真实 MySQL（docker-compose）跑 insert/update/delete/DDL/大事务/重连
- `docs/downstream.md` 里补一份「按 txn 原子落库」的可运行示例
- 无事件时的存活检测（当前 lag 指标依赖「有新事件」才能更新）

### 已经具备的 1.0 前置条件

- CI 全绿：`fmt --check`、`clippy -D warnings`、`test`、release 构建
- 位点持久化 + 强杀续传、binlog purge 明确报错、事务缓冲 spill
- 事务边界（`txn_id` / `txn_seq` / `txn_size`）可供下游做原子应用
- 未知事件不静默丢弃：`TRANSACTION_PAYLOAD` / `PARTIAL_UPDATE_ROWS` 主动终止，
  其余类型计数 + 告警
- `preflight` 把「静默丢数据」的配置前置成显式失败
- 版本信息可追溯到提交
- TLS 连接（含 mTLS）、快照断点续传、输出写满重试
