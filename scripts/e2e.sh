#!/usr/bin/env bash
# 真实 MySQL 端到端测试：起容器 → 走完 preflight / 快照 / 强杀续传 / 增量 / purge 全链路。
#
# 用法：
#   scripts/e2e.sh            # 跑完销毁容器
#   scripts/e2e.sh --keep     # 跑完保留容器，便于排查
#
# 依赖：docker、openssl、python3。二进制默认取 ./target/release/rill_cdc（Windows 为 .exe），
# 可用 RCDC_BIN 覆盖（例如容器内的 Linux 产物）。

set -uo pipefail

E2E_DIR="${E2E_DIR:-.e2e}"
PORT="${E2E_PORT:-33306}"
CONTAINER="rill-e2e-mysql"
ROOT_PW='Rill#2026'
APP_PW='RillCdc2026'
KEEP=0
[ "${1:-}" = "--keep" ] && KEEP=1

RED=$'\033[31m'; GREEN=$'\033[32m'; YELLOW=$'\033[33m'; NC=$'\033[0m'
FAILED=0
step() { printf '\n%s==== %s ====%s\n' "$YELLOW" "$1" "$NC"; }
pass() { printf '%s  PASS%s %s\n' "$GREEN" "$NC" "$1"; }
fail() { printf '%s  FAIL%s %s\n' "$RED" "$NC" "$1"; FAILED=$((FAILED + 1)); }
die()  { printf '%s致命:%s %s\n' "$RED" "$NC" "$1"; [ "$KEEP" -eq 0 ] && cleanup; exit 1; }

# docker 调用统一关掉 Git Bash 的路径转换，否则容器内绝对路径会被改写。
dk() { MSYS_NO_PATHCONV=1 docker "$@"; }

detect_bin() {
  if [ -n "${RCDC_BIN:-}" ]; then echo "$RCDC_BIN"; return; fi
  case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*) echo "./target/release/rill_cdc.exe" ;;
    *) echo "./target/release/rill_cdc" ;;
  esac
}
BIN="$(detect_bin)"
[ -x "$BIN" ] || die "找不到可执行文件 $BIN（先 cargo build --release，或用 RCDC_BIN 指定）"

cleanup() {
  dk rm -f "$CONTAINER" >/dev/null 2>&1 || true
}

# ---------------------------------------------------------------- 1. 起库
step "准备证书与 MySQL 容器"
rm -rf "$E2E_DIR"; mkdir -p "$E2E_DIR/certs" "$E2E_DIR/state" "$E2E_DIR/out"

openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
  -keyout "$E2E_DIR/certs/ca-key.pem" -out "$E2E_DIR/certs/ca.pem" \
  -subj "/CN=rill-e2e-ca" -addext "basicConstraints=critical,CA:TRUE" 2>/dev/null || die "生成 CA 失败"
openssl req -newkey rsa:2048 -nodes -keyout "$E2E_DIR/certs/server-key.pem" \
  -out "$E2E_DIR/certs/server.csr" -subj "/CN=mysql.e2e.test" 2>/dev/null
printf 'subjectAltName=DNS:localhost,DNS:mysql.e2e.test,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' \
  > "$E2E_DIR/certs/san.cnf"
openssl x509 -req -in "$E2E_DIR/certs/server.csr" -CA "$E2E_DIR/certs/ca.pem" \
  -CAkey "$E2E_DIR/certs/ca-key.pem" -CAcreateserial -days 3650 \
  -extfile "$E2E_DIR/certs/san.cnf" -out "$E2E_DIR/certs/server-cert.pem" 2>/dev/null || die "签发服务端证书失败"

cp tests/e2e/init.sql "$E2E_DIR/init.sql" || die "找不到 tests/e2e/init.sql"
ABSDIR="$(cd "$E2E_DIR" && pwd)"
# 容器挂载用 MSYS 风格路径；二进制（Windows 版）必须用 D:/... 风格，否则文件不存在。
BINDIR="$(cygpath -m "$ABSDIR" 2>/dev/null || echo "$ABSDIR")"
dk rm -f "$CONTAINER" >/dev/null 2>&1
dk run -d --name "$CONTAINER" \
  -e MYSQL_ROOT_PASSWORD="$ROOT_PW" -e MYSQL_DATABASE=demo \
  -p "$PORT:3306" \
  -v "$ABSDIR/certs:/certs:ro" \
  -v "$ABSDIR/init.sql:/docker-entrypoint-initdb.d/10-init.sql:ro" \
  mysql:8.0 \
  --server-id=1 --log-bin=binlog --binlog-format=ROW \
  --binlog-row-image=FULL --binlog-row-metadata=FULL \
  --binlog-transaction-compression=OFF --binlog-row-value-options= \
  --gtid-mode=ON --enforce-gtid-consistency=ON \
  --require-secure-transport=ON \
  --ssl-ca=/certs/ca.pem --ssl-cert=/certs/server-cert.pem --ssl-key=/certs/server-key.pem \
  --max-allowed-packet=64M >/dev/null || die "启动容器失败"
pass "容器已启动（端口 $PORT）"

# 首次初始化会先起临时实例再重启，等正式实例监听 3306。
for _ in $(seq 1 90); do
  if dk logs "$CONTAINER" 2>&1 | grep -q "port: 3306"; then break; fi
  sleep 2
done
dk logs "$CONTAINER" 2>&1 | grep -q "port: 3306" || die "MySQL 未能就绪"
mysql_exec() { dk exec -i "$CONTAINER" mysql -uroot -p"$ROOT_PW" demo -e "$1" 2>&1 | grep -v "Using a password"; }
mysql_q()   { dk exec -i "$CONTAINER" mysql -uroot -p"$ROOT_PW" -N -e "$1" demo 2>&1 | grep -v "Using a password"; }

mysql_exec "CREATE USER IF NOT EXISTS 'rill'@'%' IDENTIFIED BY '$APP_PW' REQUIRE SSL;
GRANT SELECT, RELOAD, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'rill'@'%';" >/dev/null
SEED_BIG=$(mysql_q "SELECT COUNT(*) FROM t_big")
[ "$SEED_BIG" = "50000" ] || die "种子数据异常：t_big=$SEED_BIG"
# 主键集合以库里的真实数据为准：CROSS JOIN + LIMIT 的取值顺序不保证连续。
mysql_q "SELECT id FROM t_big ORDER BY id" > "$E2E_DIR/big-ids.txt"
pass "初始化完成（t_big=$SEED_BIG, t_order=$(mysql_q 'SELECT COUNT(*) FROM t_order')）"

# ---------------------------------------------------------------- 2. 配置
cat > "$E2E_DIR/config.toml" <<EOF
source_id = "e2e"
url_env = "E2E_MYSQL_URL"
server_id = 900002
row_image = "full"
state_file = "state/state.json"
bootstrap_file = "state/bootstrap.json"
gtid_file = "state/gtid.json"

[tls]
mode = "verify_ca"
ca_file = "certs/ca.pem"

[selection]
mode = "all"
schemas = ["demo"]

[output]
file = "out/events.jsonl"
flush = "per_tx"
max_size_mb = 256
retry_on_write_error = true
write_retry_max_backoff_secs = 5

[start]
mode = "saved"

[metrics]
enabled = false
EOF
export E2E_MYSQL_URL="mysql://rill:$APP_PW@127.0.0.1:$PORT/demo"
RCDC() { "$BIN" --config "$E2E_DIR/config.toml" "$@"; }

# ---------------------------------------------------------------- 3. preflight
step "S1 preflight（TLS verify_ca）"
if RCDC preflight > "$E2E_DIR/s1.log" 2>&1 && grep -q "connection is encrypted" "$E2E_DIR/s1.log"; then
  pass "TLS 生效：$(grep -o 'cipher=[A-Z0-9_]*' "$E2E_DIR/s1.log" | head -1)"
else
  fail "preflight 未通过或未加密"; tail -5 "$E2E_DIR/s1.log"
fi
if grep -q "demo.t_nopk" "$E2E_DIR/s1.log" && ! grep -q "demo.t_composite" "$E2E_DIR/s1.log"; then
  pass "复合主键表已纳入（仅无主键表被跳过）"
else
  fail "主键能力判定不符合预期（t_composite 应被纳入、t_nopk 应被跳过）"
  grep "skip table" "$E2E_DIR/s1.log" | sed 's/^/    /'
fi

# ---------------------------------------------------------------- 4. 快照 + 强杀续传
step "S2 快照中途 SIGKILL 后自动续传"
timeout -s KILL 1.5 "$BIN" --config "$E2E_DIR/config.toml" snapshot > "$E2E_DIR/s2a.log" 2>&1
echo "  强杀退出码=$?（137 表示 SIGKILL，若 124/0 说明跑太快没杀到，仍继续验证结果）"
RCDC snapshot > "$E2E_DIR/s2b.log" 2>&1 || { fail "续传失败"; tail -5 "$E2E_DIR/s2b.log"; }

python - "$E2E_DIR/out/events.jsonl" "$E2E_DIR/big-ids.txt" <<'PY'
import json, sys
path = sys.argv[1]
expect_ids = {line.strip() for line in open(sys.argv[2], encoding="utf-8") if line.strip()}
expect = len(expect_ids)
ids, bad, total = set(), 0, 0
for line in open(path, encoding="utf-8"):
    line = line.strip()
    if not line:
        continue
    try:
        e = json.loads(line)
    except Exception:
        bad += 1
        continue
    if e["table"] == "t_big" and e["phase"] == "snapshot":
        total += 1
        pk = e["pk"]
        # 主键在事件里是「列名 → 值」对象；单列时取出唯一值。
        ids.add(str(next(iter(pk.values()))) if isinstance(pk, dict) else str(pk))
missing = sorted(expect_ids - ids)
print(f"  t_big 去重主键={len(ids)} 库内={expect} 缺失={len(missing)} "
      f"重复行={total - len(ids)} 损坏行={bad}")
if missing[:3]:
    print(f"  缺失样例: {missing[:3]}")
sys.exit(0 if not missing and bad == 0 else 1)
PY
[ $? -eq 0 ] && pass "快照无缺失、无损坏行" || fail "快照有缺失主键或损坏行"

# ---------------------------------------------------------------- 5. 增量
step "S3 增量：事务边界 / DML / DDL"
"$BIN" --config "$E2E_DIR/config.toml" run > "$E2E_DIR/s3.log" 2>&1 &
RUN_PID=$!
sleep 4
mysql_exec "
BEGIN;
INSERT INTO t_order (order_no, amount, status) VALUES ('SO-E2E-1', 10.00, 1);
UPDATE t_order SET amount = 20.00 WHERE order_no = 'SO-E2E-1';
COMMIT;
DELETE FROM t_order WHERE order_no = 'SO-E2E-1';
INSERT INTO t_composite VALUES (9, 99, 1);
UPDATE t_composite SET granted = 0 WHERE role_id = 9 AND menu_id = 99;
ALTER TABLE t_user ADD COLUMN vip TINYINT NOT NULL DEFAULT 0;
" >/dev/null
sleep 3
kill -9 $RUN_PID 2>/dev/null || true
for _ in $(seq 1 20); do kill -0 $RUN_PID 2>/dev/null || break; sleep 0.3; done
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) MSYS_NO_PATHCONV=1 taskkill /F /IM rill_cdc.exe >/dev/null 2>&1 || true ;; esac
wait $RUN_PID 2>/dev/null || true

python - "$E2E_DIR/out/events.jsonl" <<'PY'
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.strip()
    if not line:
        continue
    e = json.loads(line)
    if e["phase"] == "incremental":
        rows.append(e)
ops = {}
for e in rows:
    ops[e["op"]] = ops.get(e["op"], 0) + 1
print(f"  增量事件 {len(rows)} 条：{ops}")
txn = [e for e in rows if e.get("txn_size") == 2]
ok_txn = len(txn) >= 2 and {e["txn_seq"] for e in txn} >= {0, 1}
ok_ops = ops.get("insert", 0) >= 1 and ops.get("update", 0) >= 1 and ops.get("delete", 0) >= 1
ok_ddl = ops.get("ddl", 0) >= 1
comp = [e for e in rows if e.get("table") == "t_composite"]
ok_comp = bool(comp) and all(
    isinstance(e.get("pk"), dict) and set(e["pk"]) == {"menu_id", "role_id"}
    and "menu_id=99" in e["dedup_key"] and "role_id=9" in e["dedup_key"]
    for e in comp
)
print(f"  事务边界={ok_txn} 增删改齐全={ok_ops} DDL 已捕获={ok_ddl} "
      f"复合主键事件={len(comp)}条/{'正确' if ok_comp else '异常'}")
if comp:
    print(f"  复合主键样例: pk={comp[0].get('pk')} dedup_key={comp[0]['dedup_key']}")
sys.exit(0 if (ok_txn and ok_ops and ok_ddl and ok_comp) else 1)
PY
[ $? -eq 0 ] && pass "增量链路正确（含 txn_seq 与 DDL）" || fail "增量事件不符合预期"

# ---------------------------------------------------------------- 6. purge
step "S4 位点被 purge：应致命退出而非静默空转"
# 清空所有 binlog：checkpoint 指向的文件消失，必然触发 purge 分支。
mysql_exec "RESET BINARY LOGS AND GTIDS;" >/dev/null || mysql_exec "RESET MASTER;" >/dev/null
if timeout 60 "$BIN" --config "$E2E_DIR/config.toml" run > "$E2E_DIR/s4.log" 2>&1; then
  fail "purge 后仍在运行（应报错退出）"
else
  if grep -qiE "purged|no longer available|1236" "$E2E_DIR/s4.log"; then
    pass "purge 明确报错：$(grep -oiE 'binlog[^ ]* is no longer available' "$E2E_DIR/s4.log" | head -1)"
  else
    fail "退出但错误信息不含 purge 线索"; tail -4 "$E2E_DIR/s4.log"
  fi
fi

# ---------------------------------------------------------------- 结果
step "结果"
if [ "$FAILED" -eq 0 ]; then
  printf '%s  全部通过%s\n' "$GREEN" "$NC"
else
  printf '%s  失败 %d 项%s（日志在 %s）\n' "$RED" "$FAILED" "$NC" "$E2E_DIR"
fi
if [ "$KEEP" -eq 1 ]; then
  echo "  容器保留：dk() { docker $* ; }  →  docker exec -it $CONTAINER bash"
else
  cleanup
  echo "  容器已销毁"
fi
exit "$FAILED"
