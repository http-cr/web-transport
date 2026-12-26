#!/usr/bin/env bash
#
# Tests this shard against aioquic (draft 2) and webtransport-go (draft 16) in both
# directions.
#
#     tools/interop.sh CLIENT SERVER [GO [PORT]]
#
# CLIENT and SERVER are the compiled tools/interop_client.cr and tools/server.cr, and GO is
# tools/interop_go. Without it, or if it is empty, only aioquic is used, because the drafts
# after 7 need an ngtcp2 with reliable resets. aioquic has to be installed for $PYTHON
# (python3). Fails unless every scenario of every run passes.
set -euo pipefail

[ $# -ge 2 ] || { echo "usage: tools/interop.sh CLIENT SERVER [GO [PORT]]" >&2; exit 2; }
client="$1" server="$2" go="${3:-}" port="${4:-24100}"
python="${PYTHON:-python3}"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
certificates="$root/spec/fixtures"
aioquic="$root/tools/interop_aioquic.py"
work="$(mktemp -d)"
pid=
stop() { [ -z "$pid" ] || kill "$pid" 2>/dev/null || true; wait 2>/dev/null || true; pid=; }
trap 'stop; rm -rf "$work"' EXIT

# run DESCRIPTION CHECKS SERVER... -- CLIENT...
run() {
  local description="$1" checks="$2" command=()
  shift 2
  while [ "$1" != -- ]; do command+=("$1"); shift; done
  shift
  echo "== $description"
  "${command[@]}" >"$work/server.log" 2>&1 &
  pid=$!
  for _ in $(seq 600); do
    grep -q '^READY' "$work/server.log" && break
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  if ! grep -q '^READY' "$work/server.log"; then
    cat "$work/server.log"
    echo "FAILED: the server did not start: $description" >&2
    exit 1
  fi
  if ! "$@" >"$work/client.log" 2>&1 ||
    [ "$(tail -n 1 "$work/client.log")" != PASSED ] ||
    [ "$(grep -c '^ok: ' "$work/client.log")" -ne "$checks" ]; then
    cat "$work/client.log"
    echo "-- server:"
    cat "$work/server.log"
    echo "FAILED: $description" >&2
    exit 1
  fi
  cat "$work/client.log"
  stop
}

run "Crystal client, aioquic server" 12 \
  "$python" "$aioquic" server 127.0.0.1 "$port" "$certificates/server.crt" "$certificates/server.key" -- \
  "$client" 127.0.0.1 "$port" "$certificates/ca.crt" 2
run "aioquic client, Crystal server" 22 \
  "$server" 127.0.0.1 "$((port + 1))" "$certificates/server.crt" "$certificates/server.key" -- \
  "$python" "$aioquic" client 127.0.0.1 "$((port + 1))" "$certificates/ca.crt"
run "Crystal client, Crystal server" 12 \
  "$server" 127.0.0.1 "$((port + 2))" "$certificates/server.crt" "$certificates/server.key" -- \
  "$client" 127.0.0.1 "$((port + 2))" "$certificates/ca.crt" newest
if [ -n "$go" ]; then
  run "Crystal client, webtransport-go server" 12 \
    "$go" server 127.0.0.1 "$((port + 3))" "$certificates/server.crt" "$certificates/server.key" -- \
    "$client" 127.0.0.1 "$((port + 3))" "$certificates/ca.crt" 16
  run "webtransport-go client, Crystal server" 16 \
    "$server" 127.0.0.1 "$((port + 4))" "$certificates/server.crt" "$certificates/server.key" -- \
    "$go" client 127.0.0.1 "$((port + 4))" "$certificates/ca.crt"
fi
echo "All interoperability tests passed"
