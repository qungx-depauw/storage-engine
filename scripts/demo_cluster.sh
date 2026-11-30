#!/usr/bin/env bash
# Starts the 3-node demo cluster.
#
#   ./scripts/demo_cluster.sh            macOS: opens one Terminal window per node
#   ./scripts/demo_cluster.sh --bg       any OS: runs the 3 nodes in the background,
#                                        logs in ./cluster_logs/n1.log, n2.log, n3.log
#   ./scripts/demo_cluster.sh --stop     stops background nodes
#
# Set ENGINE_USE_MINIO=1 first (and `docker compose -f docker/docker-compose.yml up -d`)
# to send SSTables to the real object-store bucket.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/build/engine_node"
M="n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003"
USE_MINIO="${ENGINE_USE_MINIO:-}"

[ -x "$BIN" ] || { echo "build first: $BIN not found"; exit 1; }

if [ "${1:-}" = "--stop" ]; then
  pkill -f "engine_node --id" && echo "nodes stopped" || echo "no nodes running"
  exit 0
fi

if [ "${1:-}" = "--bg" ]; then
  mkdir -p "$ROOT/cluster_logs"
  for n in n1 n2 n3; do
    ENGINE_USE_MINIO="$USE_MINIO" nohup "$BIN" --id "$n" --members "$M" --flush-kb 1 \
      --data "$ROOT/cluster_data/$n" > "$ROOT/cluster_logs/$n.log" 2>&1 &
  done
  sleep 1.5
  echo "3 nodes running. Watch a node:  tail -f cluster_logs/n1.log"
  echo "Client:  ./build/engine_client --node 127.0.0.1:7001"
  echo "Stop:    ./scripts/demo_cluster.sh --stop"
  exit 0
fi

if [ "$(uname)" != "Darwin" ]; then
  echo "Windows mode needs macOS. Use --bg, or open 3 terminals and run engine_node by hand."
  exit 1
fi
for n in n1 n2 n3; do
  CMD="cd '$ROOT' && export ENGINE_USE_MINIO='$USE_MINIO' && ./build/engine_node --id $n --members $M --flush-kb 1"
  osascript -e "tell application \"Terminal\" to do script \"$CMD\"" >/dev/null
done
osascript -e 'tell application "Terminal" to activate' >/dev/null
echo "Opened 3 Terminal windows (n1, n2, n3). Arrange them side by side, then in this terminal run:"
echo "  ./build/engine_client --node 127.0.0.1:7001"
