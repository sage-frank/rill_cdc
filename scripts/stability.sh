#!/usr/bin/env bash
# 稳定性长跑：持续写入 + 随机强杀 + 自动续传，最后校验「不丢行」。
#
#   scripts/stability.sh --minutes 5     # 冒烟式验证
#   scripts/stability.sh --minutes 4320  # 72 小时
#
# 每轮：插入一批行 → 随机时刻 SIGKILL → 重启继续。结束后插入一条探针行，
# 等它出现在输出里，再比对「库里所有 id」与「输出里出现过的 id」：
# 允许重复（at-least-once），但**不允许缺失**——缺行说明位点提交早于数据落盘。
#
# 依赖：docker、python3。

set -uo pipefail

MINUTES=5
MAX_SIZE_MB=4096
MAX_SIZE_BYTES=0
while [ $# -gt 0 ]; do
  case "$1" in
    --minutes) MINUTES="${2:-5}"; shift 2 ;;
    --max-size-mb) MAX_SIZE_MB="${2:-4096}"; shift 2 ;;
    --max-size-bytes) MAX_SIZE_BYTES="${2:-0}"; shift 2 ;;
    *) echo "未知参数 $1"; exit 2 ;;
  esac
done

PORT="${STAB_PORT:-33308}"
MYSQL_CT="rill-stab-mysql"
ROOT_PW='Rill#2026'
APP_PW='RillCdc2026'
DIR=".stability"
BIN="${RCDC_BIN:-./target/release/rill_cdc}"; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) [ -z "${RCDC_BIN:-}" ] && BIN="./target/release/rill_cdc.exe" ;; esac
DEADLINE=$(( $(date +%s) + MINUTES * 60 ))

RED=$'\033[31m'; GREEN=$'\033[32m'; YELLOW=$'\033[33m'; NC=$'\033[0m'
dk() { MSYS_NO_PATHCONV=1 docker "$@"; }
cleanup() { dk rm -f "$MYSQL_CT" >/dev/null 2>&1 || true; }
trap cleanup EXIT

[ -x "$BIN" ] || { echo "找不到 $BIN"; exit 1; }
rm -rf "$DIR"; mkdir -p "$DIR/out" "$DIR/state"
dk rm -f "$MYSQL_CT" >/dev/null 2>&1

printf '%s准备源库%s\n' "$YELLOW" "$NC"
dk run -d --name "$MYSQL_CT" -e MYSQL_ROOT_PASSWORD="$ROOT_PW" -e MYSQL_DATABASE=demo \
  -p "$PORT:3306" mysql:8.0 \
  --server-id=1 --log-bin=binlog --binlog-format=ROW --binlog-row-image=FULL \
  --binlog-transaction-compression=OFF --binlog-row-value-options= \
  --gtid-mode=ON --enforce-gtid-consistency=ON >/dev/null || exit 1
for _ in $(seq 1 90); do dk logs "$MYSQL_CT" 2>&1 | grep -q "port: 3306" && break; sleep 2; done
q() { dk exec -i "$MYSQL_CT" mysql -uroot -p"$ROOT_PW" -N -e "$1" demo 2>&1 | grep -v "Using a password"; }
e() { dk exec -i "$MYSQL_CT" mysql -uroot -p"$ROOT_PW" -e "$1" demo 2>&1 | grep -v "Using a password"; }

e "CREATE TABLE t_evt (id BIGINT PRIMARY KEY, payload VARCHAR(64) NOT NULL) ENGINE=InnoDB;
CREATE USER IF NOT EXISTS 'rill'@'%' IDENTIFIED BY '$APP_PW';
GRANT SELECT, RELOAD, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'rill'@'%';" >/dev/null
[ "$(q 'SELECT COUNT(*) FROM t_evt')" = "0" ] || { echo "初始化失败"; exit 1; }

cat > "$DIR/c.toml" <<EOF
source_id = "stab"
url_env = "STAB_URL"
server_id = 900004
row_image = "full"
state_file = "state/state.json"
bootstrap_file = "state/bootstrap.json"
gtid_file = "state/gtid.json"

[selection]
mode = "all"
schemas = ["demo"]

[output]
file = "out/events.jsonl"
flush = "per_tx"
max_size_mb = $MAX_SIZE_MB
max_size_bytes = $MAX_SIZE_BYTES
retry_on_write_error = true

[start]
mode = "saved"

[metrics]
enabled = false
EOF
export STAB_URL="mysql://rill:$APP_PW@127.0.0.1:$PORT/demo"
RCDC() { "$BIN" --config "$DIR/c.toml" "$@"; }

RCDC snapshot > "$DIR/snapshot.log" 2>&1 || { echo "快照失败"; tail -3 "$DIR/snapshot.log"; exit 1; }

# 随机强杀重启循环
next_id=1
round=0
printf '%s开始长跑：%s 分钟%s\n' "$YELLOW" "$MINUTES" "$NC"
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  round=$((round + 1))
  RCDC run > "$DIR/run-$round.log" 2>&1 &
  PID=$!
  # 每次灌 200 行，间隔随机 1~3 秒后再杀，制造「正在处理中被杀」的时序
  batch=200
  end_id=$((next_id + batch - 1))
  e "INSERT INTO t_evt (id, payload)
     WITH RECURSIVE s(n) AS (SELECT $next_id UNION ALL SELECT n+1 FROM s WHERE n < $end_id)
     SELECT n, CONCAT('r$round-', n) FROM s;" >/dev/null
  next_id=$((end_id + 1))
  sleep "$(awk -v s=$RANDOM 'BEGIN{srand(s); printf "%.1f", 1 + rand()*2}')"
  kill -9 $PID 2>/dev/null || true
  case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) MSYS_NO_PATHCONV=1 taskkill /F /IM rill_cdc.exe >/dev/null 2>&1 || true ;; esac
  wait $PID 2>/dev/null || true
done

# 收尾：插入探针，反复重启直到探针出现在输出里（证明已追平）
printf '%s收尾：追平滞后并校验%s\n' "$YELLOW" "$NC"
probe=$next_id
e "INSERT INTO t_evt (id, payload) VALUES ($probe, 'probe');" >/dev/null
for attempt in $(seq 1 30); do
  RCDC run > "$DIR/final.log" 2>&1 &
  PID=$!
  sleep 4
  kill -9 $PID 2>/dev/null || true
  case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) MSYS_NO_PATHCONV=1 taskkill /F /IM rill_cdc.exe >/dev/null 2>&1 || true ;; esac
  wait $PID 2>/dev/null || true
  # pk 自 0.4.0 起统一为「列名 → 值」对象，探针是单列主键 t_evt.id。
  # 长跑会触发 max_size_mb 轮转（归档为 events.jsonl.N），所以要在全部文件里找。
  cat "$DIR"/out/events.jsonl* 2>/dev/null | grep -q "\"pk\":{\"id\":$probe}" && break
done

python - "$DIR/out" "$probe" "$round" <<'PY'
import glob, json, os, sys
outdir, probe, rounds = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
# 归档名是 events.jsonl.N；活动文件 events.jsonl 本身也带点，不能简单按 "." 切。
def key(p):
    name = os.path.basename(p)
    parts = name.split(".", 2)
    if len(parts) == 3 and parts[2].isdigit():
        return (0, int(parts[2]))
    return (1, 0)
files = sorted(glob.glob(os.path.join(outdir, "events.jsonl*")), key=key)
total, bad, ops = 0, 0, {}
# 用位图而非 set 记录覆盖：72h 会长到千万级主键，set 的 Python int 开销会吃掉几百 MB。
cover = bytearray(probe + 1)
for path in files:
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if not line:
            continue
        try:
            ev = json.loads(line)
        except Exception:
            bad += 1
            continue
        if ev.get("table") != "t_evt":
            continue
        total += 1
        ops[ev["op"]] = ops.get(ev["op"], 0) + 1
        pk = ev.get("pk")
        v = pk.get("id") if isinstance(pk, dict) else pk
        if isinstance(v, int) and 1 <= v <= probe:
            cover[v] = 1
covered = sum(cover)
missing = [i for i in range(1, probe + 1) if not cover[i]]
seen_note = "（含轮转归档）"
print(f"  强杀轮次        : {rounds}")
print(f"  输出文件数      : {len(files)}{seen_note}")
print(f"  事件行数        : {total}（{ops}）")
print(f"  覆盖主键        : {covered} / {probe}")
print(f"  缺失主键        : {len(missing)}" + (f"  例: {missing[:5]}" if missing else ""))
print(f"  重复行          : {total - covered}")
print(f"  损坏行          : {bad}")
ok = not missing and bad == 0 and cover[probe] == 1
print("  结论            :", "不丢行、文件可解析" if ok else "存在丢行或损坏，说明位点提交早于落盘")
sys.exit(0 if ok else 1)
PY
rc=$?
[ "$rc" -eq 0 ] && printf '%s  PASS%s\n' "$GREEN" "$NC" || printf '%s  FAIL%s\n' "$RED" "$NC"
exit "$rc"
