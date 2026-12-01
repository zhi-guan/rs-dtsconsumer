#!/usr/bin/env bash
# Save point / reconnect behaviour of the Rust consumer against a real Kafka + Redis.
#
#   cargo build --release --example produce_fixtures
#   kafka-topics.sh ... --create --topic rel_topic --config retention.ms=-1
#   DTS_TIMESTAMPS=1 target/release/examples/produce_fixtures 127.0.0.1:19092 rel_topic 1
#   BIN=target/release/dts-consumer HOOKS_BIN=<built with --features test-hooks> xcheck/reliability.sh
#
# 1. stop:      drain, SIGINT -> save point = last record; restart -> (almost) nothing re-pushed
# 2. reconnect: forced reconnect after 10000 records -> no replay from the startup checkpoint
# 3. failure:   HTTP endpoint fails request N -> exit 255, save point = record before it;
#               restart -> every record delivered, including the failed one
set -euo pipefail
cd "$(dirname "$0")/.."
BROKER="${BROKER:-127.0.0.1:19092}"; TOPIC="${TOPIC:-rel_topic}"
BIN="${BIN:-target/release/dts-consumer}"; HOOKS_BIN="${HOOKS_BIN:?binary built with --features test-hooks}"
OUT="${OUT:-/tmp/e2e/rel}"; mkdir -p "$OUT"; rm -f "$OUT"/*
PORT=18081
# last fixture written by produce_fixtures (rust_out.txt lines with " [] " and no ERR)
LAST_TS=$((1700000000 + 10#$(grep ' \[\] ' xcheck/rust_out.txt | grep -v ' ERR$' | tail -1 | cut -c1-5)))

config() { # $1 name, $2 mode
  cat > "$OUT/$1.config" <<CFG
redis_host=127.0.0.1
save_point_key=sp_$1
username=admin
password=secret
sid_name=sid
group_name=g_$1
topic=$TOPIC
broker_url=$BROKER
initial_checkpoint_name=1
focus_tables=rb_user,rb_order,,t3,rb_"q"
send_queue=$([ "$2" = queue ] && echo "q_$1")
send_url=http://127.0.0.1:$PORT/$1
log_path=$OUT/$1.log
CFG
}
count() { # $1 name, $2 mode
  if [ "$2" = queue ]; then redis-cli llen "q_$1"; else [ -f "$OUT/http_$1.txt" ] && wc -l < "$OUT/http_$1.txt" | tr -d ' ' || echo 0; fi
}
payloads() { # $1 name, $2 mode (BLOB columns print a random FieldValue@hash, like Java)
  if [ "$2" = queue ]; then redis-cli --raw lrange "q_$1" 0 -1; else cat "$OUT/http_$1.txt"; fi \
    | sed -E 's/recordprocessor\.FieldValue@[0-9a-f]+/recordprocessor.FieldValue@HASH/g'
}
wait_stable() { # $1 name, $2 mode, $3 pid: until the count stops growing for 6s
  local last=-1 n
  while :; do
    n=$(count "$1" "$2")
    [ "$n" = "$last" ] && return
    kill -0 "$3" 2>/dev/null || return
    last=$n; sleep 6
  done
}
stop() { kill -INT "$1" 2>/dev/null || true; wait "$1" || true; }
ts_of() { redis-cli get "sp_$1" | cut -d@ -f1; }
fail() { echo "FAIL: $*"; exit 1; }

echo "== 1. graceful stop"
redis-cli del q_stop sp_stop >/dev/null; config stop queue
"$BIN" "$OUT/stop.config" > "$OUT/stop.stdout" & pid=$!
wait_stable stop queue $pid; stop $pid
TOTAL=$(count stop queue)
echo "pushed $TOTAL, save point $(redis-cli get sp_stop) (last record ts $LAST_TS)"
[ "$TOTAL" -gt 0 ] && [ $((TOTAL % 50)) -ne 0 ] || echo "(note: total is a multiple of 50)"
[ "$(ts_of stop)" = "$LAST_TS" ] || fail "save point is not the last record"
"$BIN" "$OUT/stop.config" >> "$OUT/stop.stdout" & pid=$!
sleep 8; stop $pid
extra=$(( $(count stop queue) - TOTAL ))
echo "re-pushed after restart: $extra"
[ "$extra" -le 1 ] || fail "too many duplicates after restart"
echo "OK"

echo "== 2. reconnect after 10000 records"
redis-cli del q_rc sp_rc >/dev/null; config rc queue
DTS_CONSUMER_TEST_RECONNECT_AFTER=10000 "$HOOKS_BIN" "$OUT/rc.config" > "$OUT/rc.stdout" & pid=$!
sleep 12; wait_stable rc queue $pid; stop $pid
n=$(count rc queue); uniq=$(payloads rc queue | sort -u | wc -l | tr -d ' ')
grep -E 'reconnect|forced' "$OUT/rc.stdout" | cut -c1-200
echo "pushed $n, distinct $uniq, expected $TOTAL"
[ "$uniq" = "$TOTAL" ] || fail "records missing"
[ $((n - TOTAL)) -le 1 ] || fail "replayed $((n - TOTAL)) records on reconnect"
echo "OK"

echo "== 3. HTTP failure at request 5000"
redis-cli del sp_hf >/dev/null; config hf http
FAIL_AT=5000 python3 xcheck/http_sink.py $PORT "$OUT" > "$OUT/sink.log" 2>&1 & sink=$!
trap 'kill $sink 2>/dev/null' EXIT
sleep 1
code=0; "$BIN" "$OUT/hf.config" > "$OUT/hf.stdout" || code=$?
n=$(count hf http)
echo "exit code $code, delivered $n, save point $(redis-cli get sp_hf)"
[ "$code" = 255 ] || fail "exit code"
[ "$n" = 4999 ] || fail "delivered"
last_ok=$(tail -1 "$OUT/http_hf.txt" | python3 -c 'import json,sys;print(json.load(sys.stdin)["recordTimestamp"])')
# the save point is the last delivered record, or a filtered record after it (never the failed one)
echo "last delivered record ts $last_ok"
[ "$(ts_of hf)" -ge "$last_ok" ] || fail "save point before the last delivered record"
"$BIN" "$OUT/hf.config" >> "$OUT/hf.stdout" & pid=$!
wait_stable hf http $pid; stop $pid
n=$(count hf http); uniq=$(payloads hf http | sort -u | wc -l | tr -d ' ')
echo "after restart: delivered $n, distinct $uniq, expected $TOTAL"
[ "$uniq" = "$TOTAL" ] || fail "records lost"
[ $((n - TOTAL)) -le 1 ] || fail "duplicates $((n - TOTAL))"
echo "OK"
echo "ALL OK"
