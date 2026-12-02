#!/bin/bash
# calib-userlock.sh - fork-only calibration for the e2e case of issue #4791 (not part of any upstream branch).
#   Starts the CI redis image, optionally tcp-delay-proxy.py in front of it, and one zot with htpasswd and a
#   redis metaDB; sends one authenticated GET /v2/ (creates the profile), then P x K concurrent ones with the
#   same account through one `curl --parallel`, and records the status codes, the time and the registry's
#   "failed to acquire redis lock" lines. One line per run in <out dir>/results.txt.
# Usage: calib-userlock.sh <zot binary> <label> <out dir>
#   env DELAYS (ms, default "0 2 5 10 20"), PARS (clients, default "16 32 64 128"), K (requests per client,
#   default 4), REPEATS (default 2).
# Mutating: starts and removes the container calib-redis, uses loopback ports 16379, 16380, 18080, writes
#   <out dir>. Runs on a throwaway GitHub-hosted runner.
set -u
BIN=$(realpath "$1") LABEL=$2 OUT=$3
HERE=$(cd "$(dirname "$0")" && pwd)
DELAYS=${DELAYS:-"0 2 5 10 20"} PARS=${PARS:-"16 32 64 128"} K=${K:-4} REPEATS=${REPEATS:-2}
mkdir -p "$OUT/logs"
T=$(mktemp -d)
docker run -d --name calib-redis -p 16379:6379 ghcr.io/project-zot/ci-images/redis:7.4.2 >/dev/null
trap 'docker rm -f calib-redis >/dev/null 2>&1; rm -rf "$T"' EXIT
for _ in $(seq 50); do docker exec calib-redis redis-cli ping 2>/dev/null | grep -q PONG && break; sleep 0.2; done
htpasswd -bBn test test123 > "$T/htpasswd"
echo "# label delay_ms clients requests codes(count) seconds lock_errors" > "$OUT/results.txt"
for D in $DELAYS; do for P in $PARS; do for r in $(seq "$REPEATS"); do
  docker exec calib-redis redis-cli flushall >/dev/null
  RPORT=16379 PP=
  if [ "$D" != 0 ]; then
    python3 -I "$HERE/tcp-delay-proxy.py" 16380 16379 "$D" & PP=$!; RPORT=16380
    for _ in $(seq 50); do (exec 3<>/dev/tcp/127.0.0.1/16380) 2>/dev/null && break; sleep 0.1; done
  fi
  log="$OUT/logs/$LABEL-d$D-p$P-r$r.log"
  cat > "$T/config.json" <<EOF
{
  "distSpecVersion": "1.1.1",
  "storage": {
    "rootDirectory": "$T/zot-d$D-p$P-r$r",
    "remoteCache": true,
    "cacheDriver": { "name": "redis", "url": "redis://127.0.0.1:$RPORT" }
  },
  "http": { "address": "127.0.0.1", "port": "18080", "auth": { "htpasswd": { "path": "$T/htpasswd" } } },
  "log": { "level": "debug", "output": "$log" }
}
EOF
  "$BIN" serve "$T/config.json" > "$OUT/logs/$LABEL-d$D-p$P-r$r.stdout" 2>&1 & ZP=$!
  for _ in $(seq 100); do [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/v2/)" = 401 ] && break; sleep 0.1; done
  first=$(curl -s -o /dev/null -w '%{http_code}' -u test:test123 http://127.0.0.1:18080/v2/)
  : > "$T/curl.cfg"
  for _ in $(seq $((P * K))); do printf 'url = "http://127.0.0.1:18080/v2/"\noutput = "/dev/null"\n' >> "$T/curl.cfg"; done
  s=$(date +%s.%N)
  codes=$(curl -s --parallel --parallel-immediate --parallel-max "$P" -u test:test123 -w '%{http_code}\n' -K "$T/curl.cfg" | sort | uniq -c | awk '{printf "%s(%s) ", $2, $1}')
  e=$(date +%s.%N)
  kill $ZP; wait $ZP 2>/dev/null
  [ -n "$PP" ] && { kill $PP; wait $PP 2>/dev/null; }
  locks=$(grep -c "failed to acquire redis lock" "$log"); bolt=$(grep -c "will default to boltdb" "$log")
  printf '%s %s %s %s first=%s %s%.1f locks=%s boltdb=%s\n' "$LABEL" "$D" "$P" $((P * K)) "$first" "$codes" "$(echo "$e - $s" | bc)" "$locks" "$bolt" | tee -a "$OUT/results.txt"
done; done; done
