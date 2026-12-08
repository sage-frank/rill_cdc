#!/usr/bin/env bash
# 真实 ENOSPC 验证（Linux 容器 + 4MB tmpfs）。
#
# 为什么必须在 Linux 里做：Windows 上无法安全制造「卷满」（加 ACL 只会得到 EACCES，
# 那属于不可重试错误，走的是直接退出分支，验不到重试路径）。
#
# 断言：
#   1. 写满后进程存活（不是退出等重启）
#   2. 日志出现 output write failed，且 metrics 里 output_stalled=1
#   3. 腾出空间后自动恢复，日志出现 recovered
#   4. 文件最后一行完整（末尾是换行），逐行可解析——半行必须已被截断
#
# 依赖：docker、python3；Linux 版二进制在 rill-build 卷的 /build/release/rill_cdc。

set -uo pipefail

PORT="${ENOSPC_PORT:-33307}"
MYSQL_CT="rill-enospc-mysql"
TEST_CT="rill-enospc-app"
ROOT_PW='Rill#2026'
APP_PW='RillCdc2026'
OUT_DIR=".enospc"

RED=$'\033[31m'; GREEN=$'\033[32m'; YELLOW=$'\033[33m'; NC=$'\033[0m'
FAILED=0
step() { printf '\n%s==== %s ====%s\n' "$YELLOW" "$1" "$NC"; }
pass() { printf '%s  PASS%s %s\n' "$GREEN" "$NC" "$1"; }
fail() { printf '%s  FAIL%s %s\n' "$RED" "$NC" "$1"; FAILED=$((FAILED + 1)); }
dk() { MSYS_NO_PATHCONV=1 docker "$@"; }

cleanup() {
  dk rm -f "$TEST_CT" >/dev/null 2>&1 || true
  dk rm -f "$MYSQL_CT" >/dev/null 2>&1 || true
}

rm -rf "$OUT_DIR"; mkdir -p "$OUT_DIR"
dk rm -f "$TEST_CT" >/dev/null 2>&1; dk rm -f "$MYSQL_CT" >/dev/null 2>&1

# ---------------------------------------------------------------- 源库
step "启动源库（明文即可，TLS 已由 e2e 覆盖）"
dk run -d --name "$MYSQL_CT" -e MYSQL_ROOT_PASSWORD="$ROOT_PW" -e MYSQL_DATABASE=demo \
  -p "$PORT:3306" mysql:8.0 \
  --server-id=1 --log-bin=binlog --binlog-format=ROW \
  --binlog-row-image=FULL --binlog-transaction-compression=OFF \
  --binlog-row-value-options= --gtid-mode=ON --enforce-gtid-consistency=ON >/dev/null \
  || { echo "启动源库失败"; exit 1; }

for _ in $(seq 1 90); do dk logs "$MYSQL_CT" 2>&1 | grep -q "port: 3306" && break; sleep 2; done
mysql_h() { dk exec -i "$MYSQL_CT" mysql -uroot -p"$ROOT_PW" demo -e "$1" 2>&1 | grep -v "Using a password"; }
mysql_h "CREATE TABLE IF NOT EXISTS t_burst (id BIGINT PRIMARY KEY, payload VARCHAR(64) NOT NULL) ENGINE=InnoDB;
CREATE USER IF NOT EXISTS 'rill'@'%' IDENTIFIED BY '$APP_PW';
GRANT SELECT, RELOAD, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'rill'@'%';
CREATE TABLE IF NOT EXISTS seq (n INT PRIMARY KEY) ENGINE=InnoDB;
INSERT IGNORE INTO seq VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);" >/dev/null
pass "源库就绪（端口 $PORT）"

# ---------------------------------------------------------------- 被测进程
step "在 4MB tmpfs 上启动同步进程"
dk run -d --name "$TEST_CT" \
  --tmpfs /data:size=4m \
  -v rill-build:/build:ro \
  --add-host=host.docker.internal:host-gateway \
  rust:1.89-bookworm bash -c '
set -u
cat > /tmp/c.toml <<EOF
source_id = "enospc"
url_env = "RCDC_URL"
server_id = 900003
row_image = "full"
state_file = "/tmp/state.json"
bootstrap_file = "/tmp/bootstrap.json"
gtid_file = "/tmp/gtid.json"

[selection]
mode = "all"
schemas = ["demo"]

[output]
file = "/data/events.jsonl"
flush = "per_tx"
max_size_mb = 4096
retry_on_write_error = true
write_retry_max_backoff_secs = 3

[start]
mode = "saved"

[metrics]
enabled = true
listen = "127.0.0.1:9099"
EOF
export RCDC_URL="mysql://rill:'"$APP_PW"'@host.docker.internal:'"$PORT"'/demo"

# 先占掉一半空间，让可用空间不足以一次写完整个事务。
dd if=/dev/zero of=/data/filler.bin bs=64K count=32 status=none
df -h /data | tail -1 | sed "s/^/DISK /"

# start.mode = saved 要求状态文件存在，因此先做一次（几乎为空的）快照建立水位。
/build/release/rill_cdc --config /tmp/c.toml snapshot > /tmp/snap.log 2>&1
echo "RESULT snapshot_exit=$?"

/build/release/rill_cdc --config /tmp/c.toml run > /tmp/run.log 2>&1 &
PID=$!
sleep 4
touch /tmp/ready

for i in $(seq 1 240); do grep -q "output write failed" /tmp/run.log && break; sleep 0.5; done
if grep -q "output write failed" /tmp/run.log; then echo "RESULT stalled=yes"; else echo "RESULT stalled=no"; fi
if kill -0 $PID 2>/dev/null; then echo "RESULT alive=yes"; else echo "RESULT alive=no"; fi
echo "RESULT df_while_full=$(df -h /data | tail -1 | awk "{print \$4}")"
curl -s --max-time 3 http://127.0.0.1:9099/metrics 2>/dev/null \
  | grep -E "^rill_cdc_output_(stalled|write_errors_total|write_retries_total)" | sed "s/^/METRIC /"

# 腾出空间，验证能否自动恢复（位点没前进过，所以事件还在内存里）。
rm -f /data/filler.bin
for i in $(seq 1 240); do grep -q "output write recovered" /tmp/run.log && break; sleep 0.5; done
if grep -q "output write recovered" /tmp/run.log; then echo "RESULT recovered=yes"; else echo "RESULT recovered=no"; fi

# 真实位点是否前进：恢复后 checkpoint 必须继续推进。
grep -o "checkpoint[^,\"]*" /tmp/run.log | tail -1 | sed "s/^/RESULT /"

sleep 1
kill -9 $PID 2>/dev/null
wait $PID 2>/dev/null
echo "RESULT lines=$(wc -l < /data/events.jsonl)"
echo "RESULT lastbyte=$(tail -c 1 /data/events.jsonl | od -An -tx1 | tr -d " \n")"
cp /data/events.jsonl /tmp/events-copy.jsonl 2>/dev/null
' >/dev/null || { echo "启动被测容器失败"; cleanup; exit 1; }

# 等被测进程就绪，再灌注数据（确保事件是在进程运行时产生的）
for _ in $(seq 1 120); do
  dk exec "$TEST_CT" bash -c 'test -f /tmp/ready' >/dev/null 2>&1 && break
  sleep 1
done
dk exec "$TEST_CT" bash -c 'test -f /tmp/ready' >/dev/null 2>&1 \
  && pass "被测进程已就绪" || fail "被测进程未能就绪"

step "灌入一个大事务（约 2MB 事件），触发 ENOSPC"
mysql_h "BEGIN;
INSERT INTO t_burst (id, payload)
SELECT a.n*1000+b.n*100+c.n*10+d.n+1, CONCAT('burst-', a.n*1000+b.n*100+c.n*10+d.n+1)
FROM seq a, seq b, seq c, seq d
LIMIT 5000;  -- 约 2.6MB：大于可用 2MB（必失败），小于总量 4MB（腾空后能成功）
COMMIT;" >/dev/null
mysql_h "SELECT COUNT(*) AS burst_rows FROM t_burst" | tail -1 | sed 's/^/  库内行数: /'

step "等待被测容器给出结论"
for _ in $(seq 1 180); do
  dk inspect -f '{{.State.Running}}' "$TEST_CT" 2>/dev/null | grep -q false && break
  sleep 2
done

dk logs "$TEST_CT" 2>&1 | grep -E "^(RESULT|METRIC|DISK)" | sed 's/^/  /' > "$OUT_DIR/result.txt"
cat "$OUT_DIR/result.txt"

r() { grep -q "^  $1" "$OUT_DIR/result.txt"; }
r "RESULT stalled=yes"   && pass "写满时进入重试（未退出）" || fail "未观测到写失败重试"
r "RESULT alive=yes"     && pass "进程存活" || fail "进程已退出（应为存活重试）"
r "RESULT recovered=yes" && pass "腾出空间后自动恢复" || fail "未能自动恢复"
r 'METRIC rill_cdc_output_stalled 1' && pass "指标 output_stalled=1" || fail "指标未反映停滞"
if grep -q "RESULT lastbyte=0a" "$OUT_DIR/result.txt"; then
  pass "文件末尾是完整行（换行结尾，半行已截断）"
else
  fail "文件以半行结尾：$(grep 'lastbyte' "$OUT_DIR/result.txt")"
fi

# 逐行解析：任何一行不是合法 JSON 都算失败
if dk cp "$TEST_CT:/tmp/events-copy.jsonl" "$OUT_DIR/events.jsonl" >/dev/null 2>&1; then
  python - "$OUT_DIR/events.jsonl" <<'PY'
import json, sys
bad = total = 0
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.strip()
    if not line:
        continue
    total += 1
    try:
        json.loads(line)
    except Exception:
        bad += 1
print(f"  事件 {total} 行，损坏 {bad} 行")
sys.exit(0 if bad == 0 and total > 0 else 1)
PY
  [ $? -eq 0 ] && pass "JSONL 每行均可解析" || fail "存在损坏行"
else
  fail "无法取回输出文件"
fi

step "结果"
[ "$FAILED" -eq 0 ] && printf '%s  全部通过%s\n' "$GREEN" "$NC" \
                     || printf '%s  失败 %d 项%s\n' "$RED" "$FAILED" "$NC"
cleanup
exit "$FAILED"
