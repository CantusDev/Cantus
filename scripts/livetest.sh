#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CANTUS_BIN="${CANTUS_BIN:-$ROOT/target/debug/cantus}"
CONFORMANCE_BIN="${CONFORMANCE_BIN:-$ROOT/target/debug/cantus-plugin-conformance}"
PASSWORD="conformance-pass"
TMP="$(mktemp -d)"
PID=""

cleanup() {
    if [[ -n "$PID" ]] && kill -0 "$PID" 2>/dev/null; then
        kill "$PID" 2>/dev/null || true
        wait "$PID" 2>/dev/null || true
    fi
    rm -rf "$TMP"
}
trap cleanup EXIT

cargo build --quiet --manifest-path "$ROOT/Cargo.toml" --bin cantus
cargo build --quiet --manifest-path "$ROOT/Cargo.toml" -p cantus-plugin-conformance --bin cantus-plugin-conformance

PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"

mkdir -p "$TMP/plugins/conformance-reference"
cp "$ROOT/crates/cantus-plugin-conformance/fixtures/reference_plugin.py" "$TMP/plugins/conformance-reference/main.py"
cat > "$TMP/plugins/conformance-reference/plugin.toml" <<'EOF'
name = "conformance-reference"
manifest_version = 1
version = "0.1.0"
author = "Cantus"
description = "Conformance live test plugin"

[runtime]
kind = "ipc_process"
command = ["python3", "main.py"]
EOF

cat > "$TMP/cantus.toml" <<EOF
[server]
port = $PORT
address = "127.0.0.1"

[cantus.server]
password = "$PASSWORD"

[cantus.server.sources]
soundcloud = false
bandcamp = false
local = false
http = false

[metrics.prometheus]
enabled = true
endpoint = "/metrics"
EOF

(
    cd "$TMP"
    exec "$CANTUS_BIN" >server.out 2>server.err
) &
PID=$!

BASE="http://127.0.0.1:$PORT"
READY=0
for _ in $(seq 1 100); do
    if curl -fsS -H "Authorization: $PASSWORD" "$BASE/v4/info" >/dev/null 2>&1; then
        READY=1
        break
    fi
    if ! kill -0 "$PID" 2>/dev/null; then
        break
    fi
    sleep 0.1
done

fail() {
    echo "FAIL: $*" >&2
    echo "--- server.out ---" >&2
    cat "$TMP/server.out" >&2 || true
    echo "--- server.err ---" >&2
    cat "$TMP/server.err" >&2 || true
    exit 1
}

[[ "$READY" == "1" ]] || fail "server did not become ready"

CODE="$(curl -s -o /dev/null -w '%{http_code}' "$BASE/v4/info")"
[[ "$CODE" == "401" ]] || fail "unauthenticated /v4/info returned $CODE"

STATUS="$(curl -fsS -H "Authorization: $PASSWORD" "$BASE/v4/plugins/status")"
grep -q '"name":"conformance-reference"' <<<"$STATUS" || fail "plugin missing from status: $STATUS"
grep -q '"protocol":1' <<<"$STATUS" || fail "plugin protocol is not 1: $STATUS"
grep -q '"state":"running"' <<<"$STATUS" || fail "plugin is not running: $STATUS"
grep -q '"routePlanner":true' <<<"$STATUS" || fail "route planner capability missing: $STATUS"
grep -q '"logPath":"logs/plugins/conformance-reference.log"' <<<"$STATUS" || fail "log path missing from status: $STATUS"

LOGS=""
for _ in $(seq 1 50); do
    LOGS="$(curl -fsS -H "Authorization: $PASSWORD" "$BASE/v4/plugins/conformance-reference/logs")"
    if grep -q "reference stderr ready" <<<"$LOGS"; then
        break
    fi
    sleep 0.1
done
grep -q "reference stderr ready" <<<"$LOGS" || fail "plugin stderr was not captured: $LOGS"
grep -q "reference ready" <<<"$LOGS" || fail "structured log notification was not captured: $LOGS"

BODY="$(curl -fsS -H "Authorization: $PASSWORD" "$BASE/v4/plugins/conformance-reference/health")"
[[ "$BODY" == "ok" ]] || fail "plugin HTTP proxy returned '$BODY'"

ROOT_CODE="$(curl -s -o /dev/null -w '%{http_code}' "$BASE/v4/conformance-root/demo")"
[[ "$ROOT_CODE" == "401" ]] || fail "unauthenticated plugin root route returned $ROOT_CODE"
ROOT_BODY="$(curl -fsS -H "Authorization: $PASSWORD" "$BASE/v4/conformance-root/demo")"
[[ "$ROOT_BODY" == "ok" ]] || fail "plugin root route returned '$ROOT_BODY'"
ROOT_METHOD="$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "Authorization: $PASSWORD" "$BASE/v4/conformance-root/demo")"
[[ "$ROOT_METHOD" == "405" ]] || fail "plugin root route wrong method returned $ROOT_METHOD"
STREAM_BODY="$(curl -fsS -H "Authorization: $PASSWORD" "$BASE/v4/conformance-stream/demo")"
[[ "$STREAM_BODY" == "ok" ]] || fail "plugin streaming root route returned '$STREAM_BODY'"

METRICS="$(curl -fsS "$BASE/metrics")"
grep -q 'cantus_plugin_up{plugin="conformance-reference"} 1' <<<"$METRICS" || fail "plugin metric missing: $METRICS"
grep -q 'lavalink_sessions_total' <<<"$METRICS" || fail "session metric missing: $METRICS"
grep -q 'lavalink_events_sent_total' <<<"$METRICS" || fail "event metric missing: $METRICS"
grep -q 'lavalink_session_event_drops_total' <<<"$METRICS" || fail "drop metric missing: $METRICS"

sleep 0.5
grep -Rqs "reference stderr ready" "$TMP"/logs/cantus.log* || fail "plugin line missing from main log"
[[ -f "$TMP/logs/plugins/conformance-reference.log" ]] || fail "raw plugin log file missing"

"$CONFORMANCE_BIN" -- python3 "$TMP/plugins/conformance-reference/main.py" >"$TMP/conformance.out" 2>&1 || {
    cat "$TMP/conformance.out" >&2
    fail "conformance suite rejected the reference plugin"
}
grep -q "0 failed" "$TMP/conformance.out" || {
    cat "$TMP/conformance.out" >&2
    fail "conformance suite reported failures"
}

kill -0 "$PID" 2>/dev/null || fail "server exited during the livetest"

echo "LIVETEST PASS"
echo "  status, logs, proxy, root routes, streaming, metrics, main log, raw log, and plugin conformance"
