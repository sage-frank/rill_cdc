# rill_cdc 下游消费对接文档

本文档描述 `rill_cdc` 输出的 CDC 事件格式、幂等键规则与消费约定。下游只需按本文规则实现，即可正确处理全量快照、实时增量和 DDL，并保证重复消费下的幂等。

---

## 1. 交付物与文件约定

| 项 | 值 | 说明 |
|---|---|---|
| 输出格式 | JSONL（每行一个 JSON 对象，UTF-8，换行 `\n`） | 逐行解析，遇到半行应等待下一批 |
| 活动文件 | `out/events.jsonl` | 下游**默认只读这个文件** |
| 轮转归档 | `out/events.jsonl.1`、`.2`、`.3`… | 活动文件超过 `max_size_mb`（默认 512）时自动归档，序号越大越旧 |
| 写入时机 | 每个事务提交（Xid）时整批 flush；DDL 立即 flush | 一批事件不会跨事务中断 |
| 落盘语义 | `flush` 默认 per_tx，`sync_data=false`（可配） | 进程崩溃最多丢未提交事务；已 flush 事务不会损坏 |

> 注意：轮转时"最新的行状态"一定在活动文件里，旧值可能被归档到 `.N`。若下游需要完整历史（而非仅最新状态），需按 `.N → .(N-1) → … → 活动文件` 的顺序读取全部文件。

---

## 2. 事件通用字段

所有事件（snapshot / insert / update / delete / ddl）都包含以下字段：

| 字段 | 类型 | 含义 |
|---|---|---|
| `event_id` | string | UUID v5 确定性 ID（命名空间 `rill_cdc-v1`）。同一逻辑事件重放时不变，可作精确去重键（见 §5 注意事项） |
| `dedup_key` | string | 业务幂等键。**行事件与快照共用格式**，DDL 格式不同（见 §5） |
| `version` | string | 版本戳，格式 `"<binlog_file>:<pos>"`，如 `binlog.000007:483460`。**越大越新**，用于覆盖判断（见 §6） |
| `source_id` | string | 来源标识，来自配置 `source_id`（当前为 `demo`）。多源接入时用于隔离 |
| `schema` | string | 库名 |
| `table` | string / null | 表名；库级 DDL（如 `CREATE DATABASE`）为 null |
| `op` | string | `snapshot` / `insert` / `update` / `delete` / `ddl` |
| `phase` | string | `snapshot`（全量阶段）/ `incremental`（增量阶段） |
| `binlog_file` | string | 该事件对应的 binlog 文件 |
| `binlog_pos` | number | 该事件对应的 binlog 位点（uint64） |
| `gtid` | string / null | 源库开启 GTID 时为 `uuid:gno` 区间串，否则 null |
| `event_time` | string | RFC3339 UTC 时间，如 `2026-12-07T08:03:29+00:00`。增量取 binlog 事件时间戳，快照取生成时刻 |

仅部分事件出现的**可选字段**（为 null 时不序列化，字段直接缺失）：

| 字段 | 类型 | 出现的事件 |
|---|---|---|
| `pk` | any（数字/字符串） | snapshot / insert / update / delete，主键值 |
| `changed` | string[] | update，发生变更的列名（升序） |
| `before` | object / null | update（旧值）、delete（整行旧值）；insert 时为 null |
| `after` | object / null | insert（整行新值）、update（新值）、snapshot（整行） |
| `ddl_type` | string | ddl，如 `create_table` / `alter_table` / `drop_table` / `rename_table` |
| `raw_sql` | string | ddl，原始 SQL 文本 |
| `raw_sql_base64` | string | ddl 且 SQL 非 UTF-8 时出现，base64 编码的原始字节 |
| `encoding` | string | 出现 `raw_sql_base64` 时固定为 `"base64"` |
| `txn_id` | string | 事务标识，同一事务内所有事件相同（见 §4） |
| `txn_seq` | number | 事务内序号，从 0 开始 |
| `txn_size` | number | 事务内事件总数，配合 `txn_seq` 判断事务是否收齐 |

`txn_id` / `txn_seq` / `txn_size` 只出现在增量阶段的行事件与 DDL 事件上；快照事件
（`op="snapshot"`）没有事务语义，这三个字段直接缺失。

行数据（`before` / `after`）为 JSON object，字段名与 MySQL 列名一致（snake_case），值类型映射见 §7。

---

## 3. 事件类型与样例

### 3.0 主键的表示方式

`pk` 统一是「列名 → 值」的对象，单列主键也是对象（`{"id":1}`），下游不需要按主键列数分支：

```json
{"op":"insert","pk":{"id":1}}
{"op":"insert","pk":{"role_id":9,"menu_id":99}}     // 复合主键
```

`dedup_key` 由主键对象按键名排序后拼接，格式 `source_id:schema.table:col=val␟col=val`，
因此与主键在 DDL 里的书写顺序无关，重启或重新快照后保持稳定。

### 3.1 全量快照 snapshot

一致快照阶段产生，水位（`watermark`）保存在 `state/demo-bootstrap.json`。每行一条。

```json
{"event_id":"f607b066-...","dedup_key":"demo:demo.t_task:id=1","version":"binlog.000007:85265","source_id":"demo","schema":"demo","table":"t_task","op":"snapshot","phase":"snapshot","binlog_file":"binlog.000007","binlog_pos":85265,"gtid":null,"event_time":"2026-12-07T07:34:46+00:00","pk":{"id":1},"after":{"id":1,"name":"..."}}
```

要点：`after` 是整行；没有 `before` / `changed`；`version` 是快照水位，全表相同。

### 3.2 行事件 insert / update / delete

```json
{"event_id":"62499078-8bb1-573d-be37-5eaa5931d116","dedup_key":"demo:demo.t_whitelist:id=1","version":"binlog.000007:484159","source_id":"demo","schema":"demo","table":"t_whitelist","op":"insert","phase":"incremental","binlog_file":"binlog.000007","binlog_pos":484159,"gtid":null,"event_time":"2026-12-07T07:56:24+00:00","pk":{"id":1},"changed":["created_at","id","remark","segment","updated_at"],"after":{"created_at":"2026-12-07 15:56:24","id":1,"remark":"255.255.255.0","segment":"192.168.1.0/24","updated_at":"2026-12-07 15:56:24"}}
```

```json
{"event_id":"8b677d56-4d34-5f00-9a20-78cb4db2c5ed","dedup_key":"demo:demo.t_whitelist:id=1","version":"binlog.000007:486898","source_id":"demo","schema":"demo","table":"t_whitelist","op":"update","phase":"incremental","binlog_file":"binlog.000007","binlog_pos":486898,"gtid":null,"event_time":"2026-12-07T08:03:29+00:00","pk":{"id":1},"changed":["segment","updated_at"],"before":{"created_at":"2026-12-07 15:56:24","id":1,"remark":"255.255.255.0","segment":"192.168.1.0/24","updated_at":"2026-12-07 15:56:24"},"after":{"created_at":"2026-12-07 15:56:24","id":1,"remark":"255.255.255.0","segment":"192.168.0.0/16","updated_at":"2026-12-07 16:03:29"}}
```

```json
{"event_id":"1f3c881e-8731-51ae-88f1-8cf061b83f61","dedup_key":"demo:demo.t_region:id=2","version":"binlog.000007:483460","source_id":"demo","schema":"demo","table":"t_region","op":"delete","phase":"incremental","binlog_file":"binlog.000007","binlog_pos":483460,"gtid":null,"event_time":"2026-12-07T07:55:17+00:00","pk":{"id":2},"changed":["area_name","city","country","created_at","id","latitude","longitude","province","segment","updated_at"],"before":{"area_name":"东城区","city":"北京","country":"中国","created_at":"2026-11-11 16:36:20","id":2,"latitude":null,"longitude":null,"province":"北京","segment":"192.168.17.0/24","updated_at":"2026-11-11 16:36:20"}}
```

要点：同一主键的 insert / update / delete / snapshot **共享同一个 `dedup_key`**；`event_id` 每次都不同（含位点 + 行序号）。

### 3.3 DDL

```json
{"event_id":"7f3228bb-1d93-5b4e-944b-7ff74740ac06","dedup_key":"demo::demo.ddl@binlog.000007:id=489963","version":"binlog.000007:489963","source_id":"demo","schema":"demo","table":"t_temp","op":"ddl","phase":"incremental","binlog_file":"binlog.000007","binlog_pos":489963,"gtid":null,"event_time":"2026-12-07T08:08:26+00:00","ddl_type":"alter_table","raw_sql":"alter table t_temp \r\nadd column addr varchar(100) default '' after age"}
```

要点：`raw_sql` 保留原始文本（含 `\r\n`、原始大小写），不是规范化 SQL；非 UTF-8 时改用 `raw_sql_base64` + `encoding`。DDL 的 `dedup_key` 带位点，**每条都唯一**。

### 3.4 事务分组（txn_id / txn_seq / txn_size）

上面 §3.2 的样例取自早期版本，不含事务字段；当前版本每个增量行事件与 DDL 事件都会带这三个字段。
一个 `BEGIN; insert×2; update; COMMIT;` 的事务输出如下（只保留关键字段）：

```json
{"op":"insert","pk":{"id":1},"binlog_pos":647410,"txn_id":"pos:binlog.000007:647273","txn_seq":0,"txn_size":3}
{"op":"insert","pk":{"id":2},"binlog_pos":647545,"txn_id":"pos:binlog.000007:647273","txn_seq":1,"txn_size":3}
{"op":"update","pk":{"id":2},"binlog_pos":647624,"txn_id":"pos:binlog.000007:647273","txn_seq":2,"txn_size":3}
```

- 三条事件 `txn_id` 相同、`txn_seq` 从 0 递增到 `txn_size - 1`。
- 事务起始位点 `647273` 就是 `txn_id` 里的那个位置（`BEGIN` 事件的位置），不是第一条行事件的位置。
- 快照事件不带这三个字段；DDL 是 `txn_seq=0`、`txn_size=1`。

---

## 4. 顺序与一致性保证

1. **事务原子性**：一个事务内的所有行事件先缓存，在 Xid / COMMIT 时整批写出并 flush；下游读到的同一事务事件是连续的，不会与其他事务交错。
2. **事务分组**：同一事务的所有事件共享 `txn_id`，并带 `txn_seq`（0 起始）与 `txn_size`（总数）。
   **判断事务是否完整收齐，用 `txn_seq == txn_size - 1`**，不要用「下一条事件 txn_id 变了」——
   流末尾或进程停机时永远等不到下一条。
3. **`txn_id` 的两种形态**：
   - `gtid:<uuid>:<gno>` —— 源库开启 GTID 时使用。重放、重新快照后都不变，最稳定。
   - `pos:<binlog_file>:<pos>` —— 未开 GTID 时使用，取事务起始事件的位点。

   只有在 `--from-pos` 落进事务中间时，`txn_id` 才会与首次运行不同（起始位点变了，`txn_seq`
   也会从 0 而非真实序号开始）。正常从 checkpoint 续传不会出现这种情况。
4. **DDL 是单事件事务**：`ddl` 事件带 `txn_seq=0`、`txn_size=1`，`txn_id` 指向自身。
5. **位点单调**：输出严格按 binlog 顺序，同一事务内按 `txn_seq` 排列；`version` 随之单调递增。
6. **checkpoint 语义**：checkpoint 在每个事务提交后落盘（`state/demo-state.json`），保存事务末尾的 file/pos。因为事件是缓冲到提交才落盘的，正常情况下不会出现「半个事务已写出、位点却已推进」。
7. **at-least-once**：断线重连从 checkpoint 重放，可能重复输出最后一个已提交事务的事件。因此**下游必须实现幂等**（§5）。
8. **DDL 后继续消费**：白名单内 DDL 会触发元数据刷新并重建 binlog 流，位点已持久化，不会丢事件；非白名单 DDL 只输出 raw SQL，不影响消费。

---

## 5. 幂等键规则（核心）

按事件类型选择不同的唯一键：

| 事件类型 | 推荐唯一键 | `dedup_key` 格式 | 说明 |
|---|---|---|---|
| `snapshot` + 行事件（insert/update/delete） | **`dedup_key` + `version` 取最大** | `<source_id>:<schema>.<table>:<pk>` | 同一行的全量快照与所有增量变更落到同一 key，用 version 取最新值覆盖，实现"状态表"语义 |
| `ddl` | **`event_id`**（或 `dedup_key`，两者均唯一） | `<source_id>::<schema>.ddl@<file>:<pos>` | DDL 是追加日志，每条都保留，不覆盖 |

### 为什么行事件必须用 dedup_key 而不是 event_id

- 行事件的 `dedup_key` 是**稳定业务键**：全量快照与之后所有变更共享它，下游 upsert 时才能正确衔接。
- 行事件的 `event_id` 每条都不同（含位点 + 行序号）。如果按 `event_id` 去重并"保留所有"，状态表会累积每条历史变更；如果"保留第一条"，则永远停留在最早状态。两者都错。

### 为什么 DDL 不能和行事件共用策略

DDL 的 `dedup_key` 带位点、全局唯一，按它去重即可保留每条 DDL。早期版本所有 DDL 共用 `source::ddl`，会被压成一条 —— 已修复，当前版本每条 DDL 都有独立的 `dedup_key`。

### 重复跑 snapshot 的坑

`snapshot` 命令是**追加写**，且 bootstrap 已存在时会复用同一个 `snapshot_id`。因此重跑快照时，同一行的：

- `event_id` **相同**（由 `snapshot_id` 决定）
- `version` **不同**（快照水位不同，新的更大）

结论：

- ✅ 按 `dedup_key` upsert + `version` 取最大 → 新快照正确覆盖旧快照，幂等。
- ❌ 按 `event_id` 去重并"保留先到的一条" → 旧快照挡住新快照，数据陈旧。

> 生产环境建议：重跑全量前先清空 `out/events.jsonl` 与 `state/*.json`，或用独立的输出目录。

---

## 6. version 比较规则

`version` 形如 `binlog.000007:483460`，由 `binlog_file` 和 `binlog_pos` 拼接。**不要直接当普通字符串或浮点数比较**，正确做法：

```
比较(a, b):
  1. 拆分 "file:pos" → (file_a, pos_a), (file_b, pos_b)
  2. 先比较 file：binlog 文件名是 6 位零填充（binlog.000007），
     同前缀下字典序 == 数值序；若格式不同，取点号后数字按数值比较
  3. file 相同则比较 pos（数值）
  4. 相等视为同一版本
```

伪代码：

```python
def parse_version(v: str):
    file, pos = v.rsplit(":", 1)
    seq = int(file.rsplit(".", 1)[-1])  # binlog.000007 -> 7
    return (seq, int(pos))

def is_newer(candidate: str, current: str) -> bool:
    return parse_version(candidate) > parse_version(current)
```

由于 snapshot 水位 `<=` 后续所有增量位点，同一行的 `version(snapshot) < version(第一条增量)`，天然满足"增量覆盖快照"。

---

## 7. 字段值映射与时间

| MySQL 类型 | JSON 值 |
|---|---|
| 整数（含 unsigned / BIGINT UNSIGNED 最大值） | number |
| DECIMAL | string（保留精度，如 `"1234.678901"`，不做浮点转换） |
| CHAR / VARCHAR / TEXT | string |
| ENUM | string（**标签**，如 `"b"`，与 snapshot 的 `JSON_OBJECT` 一致，不是下标） |
| SET | string（逗号分隔标签，如 `"a,c"`） |
| DATE | string `"YYYY-MM-DD"` |
| DATETIME | string `"YYYY-MM-DD HH:MM:SS[.ffffff]"`（不带时区，按存储值原样） |
| TIMESTAMP | string `"YYYY-MM-DD HH:MM:SS[.ffffff]"`（**UTC**，与 snapshot 一致） |
| TIME | string `"HH:MM:SS[.ffffff]"` |
| BLOB / BINARY / VARBINARY | string（**固定 base64**，与内容是否为合法 UTF-8 无关，保证确定性） |
| JSON 类型 | object / array（解析后） |
| NULL | null |

`event_time` 是 UTC RFC3339（带 `+00:00`），来自 binlog 事件头；行内 `created_at` / `updated_at` 这类时间字段是列值本身，**不要用 `event_time` 覆盖它们**。

时间语义要点：

- snapshot 与增量都在 `sqlx` 会话 `time_zone=+00:00` 下取值，因此 **TIMESTAMP 两边都是 UTC 且同一时刻**，格式统一为空格分隔（无 `T`/`Z`），可直接按字符串比较。
- DATETIME 无时区语义，按源库存储值原样输出。
- 若源库本身用非 UTC 的 `time_zone` 写入 TIMESTAMP，请以 `event_time` 或自行转换处理，不要假设列值是本地时间。

---

## 8. 下游落库建议（状态表模式）

以关系库为例，每张监控表建一张镜像表：

```
主键：(source_id, schema, table, pk)   -- 等价于 dedup_key
列：  version, op, event_time, gtid, payload(JSON), updated_at
```

消费流程：

```
for line in tail -f out/events.jsonl [+ 归档文件]:
    e = json.loads(line)
    if e.op == "ddl":
        insert into ddl_log(event_id, raw_sql, ...) 
            on duplicate key event_id = event_id   # 按 event_id 幂等
        continue                                   # DDL 不写状态表
    # snapshot / insert / update / delete
    if e.op == "delete":
        delete from mirror where dedup_key = e.dedup_key and version < e.version
        continue
    upsert into mirror(dedup_key, version, op, payload, ...)
        values (e.dedup_key, e.version, e.op, e.after or e.before, ...)
        on duplicate key update 
            mirror.version = e.version 
        where e.version > mirror.version          # 关键：只在新版本更大时覆盖
```

要点：

- `delete` 也要带 `version` 条件，防止旧删除事件盖掉新插入。
- 若下游用 Redis，key 用 `dedup_key`，value 内存 `version`，Lua 脚本内比较后覆盖，保证原子性。
- 若需要审计/事件溯源，则按 `event_id` 全量 append 到独立日志表，与状态表并存。

### 需要跨表原子时

上面的逐条 upsert 只保证单行幂等，不保证「一个事务里的多张表要么全生效要么全不生效」
（例如转账：A 减、B 加）。要拿到事务原子性，按 `txn_id` 攒批：

```
buf = []
for line in stream:
    e = json.loads(line)
    buf.append(e)
    if e.txn_seq == e.txn_size - 1:      # 事务收齐
        with db.transaction():
            for x in buf: apply(x)
        buf = []
```

注意三点：

1. **一定要用 `txn_seq == txn_size - 1` 判断收齐**，不要等「下一条事件 txn_id 变了」——
   流末尾不会有下一条。
2. 同一 `txn_id` 可能因重连重放而再次出现，`buf` 必须先按 `dedup_key`+`version` 幂等再去重，
   否则原子批里会带上重复事件（结果仍然正确，但会触发唯一键冲突）。
3. 单事件事务（`txn_size == 1`）占绝大多数，不要为它引入额外延迟；攒批逻辑应做到
   `txn_size == 1` 时直接应用。

---

## 9. 已知限制与注意事项

| 事项 | 说明 |
|---|---|
| 无单列主键的表被跳过 | 无法生成稳定 `dedup_key`。当前跳过的表：`t_combine_map`（无主键）、`t_role_api_permissions`、`t_role_menus`、`t_role_permissions`、`t_user_roles`（复合主键）。需要同步请给它们加单列主键 |
| `UPDATE` 修改了主键 | `dedup_key` 取 `after` 的新主键，下游按 dedup_key upsert 时**旧主键那行不会自动删除**。建议业务不要更新主键；若必须，下游需用 `before.pk` 额外删除旧行 |
| `TRUNCATE TABLE` | 输出 `ddl_type="truncate_table"` 的 DDL，但不会生成逐行 delete。下游需识别该 ddl_type 并清空对应镜像表 |
| 表元数据缺失 | 该表行事件会被跳过（计 `rill_cdc_rows_skipped_total`）并打 WARN。典型于 DDL 刷新失败，需重跑 snapshot 或修正表结构 |
| 源库开启事务压缩 | `binlog_transaction_compression=ON` 时事务被压成不透明 payload，无法解码。CDC **会主动终止**（不跳过，否则会产生不可检测的数据缺口），需关闭后重跑 snapshot |
| 源库开启部分 JSON 更新 | `binlog_row_value_options=PARTIAL_JSON` 时 UPDATE 只带 JSON diff，行镜像不完整。同样**主动终止** |
| `XA PREPARE` | 被当作事务结束标记刷出缓冲（MySQL 在 prepare 阶段就已写 binlog）。XA 的事务语义（prepare/rollback）不被追踪，若使用 XA 请告知 |
| 未识别的 binlog 事件 | 不终止进程（避免 MySQL 新增事件类型打挂服务），但会 WARN 并累加 `rill_cdc_unhandled_events_total{event_type=...}`。该指标非零时需确认是否影响数据完整性 |
| `binlog_row_image` | 配置要求 FULL。MINIMAL 模式下 `before` / `after` 只含变更列或主键，下游不能假设整行完整 |
| 非事务表 | `include_non_transactional=false`，MyISAM 等非事务引擎变更不保证捕获 |
| GTID | 当前源库未开启，`gtid` 均为 null；开启后事件自动携带 |
| 多源接入 | 用 `source_id` 隔离；不同来源的 `dedup_key` 前缀不同，天然不冲突 |
| 位点查询 | `state/demo-state.json` 的 `file` / `position` 为最后提交位点；`state/demo-bootstrap.json` 保存快照水位与 `snapshot_id` |
| 监控指标 | 配置 `[metrics] enabled=true` 后暴露 `http://127.0.0.1:9098/metrics`，含事件数、DDL 数、重连数、大事务落盘、跳过行数、未识别事件数、checkpoint 位点与延迟 |

---

## 10. 上线前自检清单

- [ ] 解析器能容忍字段缺失（可选字段用 `skip_serializing_if`，不会输出 `"field": null`）
- [ ] 行事件按 `dedup_key` + `version` 幂等，`version` 用 §6 的规则比较
- [ ] 需要跨表原子时，按 `txn_id` 攒批并在 `txn_seq == txn_size - 1` 时整体提交（§8）
- [ ] 快照事件（无 `txn_id`）不会误入攒批逻辑
- [ ] DDL 按 `event_id` 幂等，append 保留，不写状态表
- [ ] `delete` 带 `version` 条件，能正确处理"删除后又插入"
- [ ] 轮转后能读到归档文件（若需要历史），或明确只读活动文件的最新状态
- [ ] 重复消费同一批事件不产生重复数据（模拟断线重放验证一次）
- [ ] 处理 `raw_sql_base64` 分支（`encoding == "base64"`）
- [ ] 时间字段使用源库字符串，不用 `event_time` 替代
