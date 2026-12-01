#!/usr/bin/env bash
# End-to-end comparison: original Java jar vs. Rust binary against a real Kafka + Redis.
#
#   JAVA_JAR=... BROKER=127.0.0.1:19092 TOPIC=dts_topic EXPECTED=<pushes> [MODE=queue|http] xcheck/e2e.sh
#
# Kafka must expose SASL_PLAINTEXT/PLAIN for user "admin-sid" / "secret" (DTS-style
# "<username>-<sid>" login), Redis must listen on 127.0.0.1:6379. The topic must already
# contain the records (examples/produce_fixtures.rs). Each consumer pushes into its own
# Redis list (MODE=queue) or POSTs to a local recording HTTP endpoint (MODE=http); afterwards
# the pushed payloads and the save points are compared.
set -euo pipefail
cd "$(dirname "$0")/.."
JAR="${JAVA_JAR:?}"; BROKER="${BROKER:-127.0.0.1:19092}"; TOPIC="${TOPIC:-dts_topic}"
EXPECTED="${EXPECTED:?number of expected pushes}"
OUT="${OUT:-/tmp/e2e/run}"; mkdir -p "$OUT"
BIN="${BIN:-target/release/dts-consumer}"
MODE="${MODE:-queue}"
HTTP_PORT=18080

if [ "$MODE" = http ]; then
  python3 xcheck/http_sink.py "$HTTP_PORT" "$OUT" > "$OUT/http_sink.log" 2>&1 &
  SINK=$!
  trap 'kill $SINK 2>/dev/null' EXIT
  sleep 1
fi

pushed() { # $1 = name
  if [ "$MODE" = http ]; then
    [ -f "$OUT/http_$1.txt" ] && wc -l < "$OUT/http_$1.txt" | tr -d ' ' || echo 0
  else
    redis-cli llen "q_$1"
  fi
}

config() { # $1 = name
  cat > "$OUT/$1.config" <<EOF
redis_host=127.0.0.1
redis_port=6379
save_point_key=sp_$1
username=admin
password=secret
sid_name=sid
group_name=g_$1
topic=$TOPIC
broker_url=$BROKER
initial_checkpoint_name=1
focus_tables=rb_user,rb_order,,t3,rb_"q",表
send_queue=$([ "$MODE" = queue ] && echo "q_$1")
send_url=http://127.0.0.1:$HTTP_PORT/$1
log_path=$OUT/$1.log
EOF
}

run() { # $1 = name, rest = command
  local name=$1; shift
  redis-cli del "q_$name" "sp_$name" >/dev/null
  rm -f "$OUT/http_$name.txt"
  config "$name"
  local start=$(python3 -c 'import time;print(time.time())')
  /usr/bin/time -l "$@" "$OUT/$name.config" > "$OUT/$name.stdout" 2> "$OUT/$name.time" &
  local tpid=$!
  sleep 0.5
  local pid=$(pgrep -P $tpid | head -1)
  local peak=0 n=0
  while :; do
    n=$(pushed "$name")
    rss=$(ps -o rss= -p "$pid" 2>/dev/null | tr -d ' ' || echo 0)
    [ -n "$rss" ] && [ "$rss" -gt "$peak" ] && peak=$rss
    [ "$n" -ge "$EXPECTED" ] && break
    kill -0 "$pid" 2>/dev/null || { echo "$name exited early"; cat "$OUT/$name.stdout" | tail -5; exit 1; }
    sleep 0.2
  done
  local end=$(python3 -c 'import time;print(time.time())')
  # idle footprint after catching up
  sleep 10
  idle_rss=$(ps -o rss= -p "$pid" | tr -d ' ')
  local cpu_before=$(ps -o time= -p "$pid" | tr -d ' ')
  sleep 20
  local cpu_after=$(ps -o time= -p "$pid" | tr -d ' ')
  # SIGINT like an operator would; a non-interactive shell starts background jobs with
  # SIGINT ignored and the JVM honours that, so fall back to SIGTERM.
  kill -INT "$pid"
  for _ in $(seq 30); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
  kill -TERM "$pid" 2>/dev/null || true
  wait $tpid || true
  local maxrss=$(awk '/maximum resident set size/{print $1}' "$OUT/$name.time")
  local user=$(awk '/user/{for(i=1;i<=NF;i++) if($i=="user") print $(i-1)}' "$OUT/$name.time" | head -1)
  local sys=$(awk '/sys/{for(i=1;i<=NF;i++) if($i=="sys") print $(i-1)}' "$OUT/$name.time" | head -1)
  python3 - "$name" "$start" "$end" "$EXPECTED" "$maxrss" "$idle_rss" "$user" "$sys" "$cpu_before" "$cpu_after" <<'PY'
import sys
name, start, end, n, maxrss, idle, user, sys_, c0, c1 = sys.argv[1:]
def secs(t):
    p = [float(x) for x in t.replace('-', ':').split(':')]
    s = 0
    for x in p: s = s * 60 + x
    return s
dt = float(end) - float(start)
print(f"{name:5s} drained {int(n)} pushes in {dt:6.1f}s ({int(n)/dt:8.0f}/s) | peak RSS {int(maxrss)/1048576:7.1f} MB | "
      f"idle RSS {int(idle)/1024:7.1f} MB | CPU total {float(user)+float(sys_):6.1f}s | idle CPU {(secs(c1)-secs(c0))/20*100:4.1f}%")
PY
}

echo "== java"; run java java -jar "$JAR"
echo "== rust"; run rust "$BIN"

norm() { sed -E 's/recordprocessor\.FieldValue@[0-9a-f]+/recordprocessor.FieldValue@HASH/g'; }
for n in java rust; do
  if [ "$MODE" = http ]; then norm < "$OUT/http_$n.txt"; else redis-cli --raw lrange "q_$n" 0 -1 | norm; fi > "$OUT/pushed_$n.txt"
done
if cmp -s "$OUT/pushed_java.txt" "$OUT/pushed_rust.txt"; then
  echo "OK: pushed payloads identical ($(wc -l < "$OUT/pushed_rust.txt" | tr -d ' ') entries, mode=$MODE)"
else
  echo "MISMATCH: diff $OUT/pushed_java.txt $OUT/pushed_rust.txt"; exit 1
fi
if [ "$MODE" = http ]; then
  cmp -s "$OUT/http_java.headers" "$OUT/http_rust.headers" && echo "OK: Content-Type identical ($(cat "$OUT/http_rust.headers"))" \
    || { echo "MISMATCH: headers"; cat "$OUT"/http_*.headers; exit 1; }
fi
# Java writes a save point every 50 records only; Rust also writes one on shutdown, so its
# final save point is the last record (same format). Both must parse the same way.
last=$(grep ' \[\] ' xcheck/rust_out.txt | grep -v ' ERR$' | tail -1)
last_ts=$((1700000000 + 10#${last:0:5})); last_id=$(echo "$last" | awk '{print $4}')
sj=$(redis-cli get sp_java); sr=$(redis-cli get sp_rust)
echo "save points: java=$sj (every 50) rust=$sr (last record: $last_ts@$last_id)"
[ "$sr" = "$last_ts@$last_id@$TOPIC-0" ] && [[ "$sj" =~ ^[0-9]+@-?[0-9]+@$TOPIC-0$ ]] && [ "${sj%%@*}" -le "$last_ts" ] \
  && echo "OK: save points" || { echo "MISMATCH: save points"; exit 1; }
