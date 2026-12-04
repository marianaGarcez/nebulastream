#!/usr/bin/env bash
# Deploy the EDBT 2026 queries against a local single-node worker.
#
#   ./Queries/EDBT/deploy.sh                  deploy all of them
#   ./Queries/EDBT/deploy.sh Query1 Query9    deploy only the named ones
#
# Runs everything inside the dev container, so the only prerequisite is a built tree (the nes-single-node-worker and
# nes-cli targets) and a running Docker daemon. Results land in Output/EDBT/.
#
#   NES_IMAGE  the dev image (default nebulastream/nes-development:poc-meos-a4628bf, MEOS on Leo's
#              extensible-data-types-poc dependencies)
#   NES_BUILD  the build tree (default <repo>/build-docker); it may lie outside the repository
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
IMAGE="${NES_IMAGE:-nebulastream/nes-development:poc-meos-a4628bf}"
BUILD="$(cd "${NES_BUILD:-$REPO/build-docker}" && pwd)"
QUERIES=("$@")
if [ ${#QUERIES[@]} -eq 0 ]; then
    QUERIES=(Query0 Query1 Query2 Query3 Query4 Query4tgeo Query5 Query6 Query9)
fi

mkdir -p "$REPO/Output/EDBT"

docker run --rm -v "$REPO":/work -v "$BUILD":/build -w /work "$IMAGE" bash -c '
set -uo pipefail
WORKER=/build/nes-single-node-worker/nes-single-node-worker
CLI=/build/nes-frontend/apps/nes-cli

for bin in "$WORKER" "$CLI"; do
    [ -x "$bin" ] || { echo "missing $bin - build the nes-single-node-worker and nes-cli targets first" >&2; exit 1; }
done

# Worker config keys follow "--" and take --key=value form; bare "--key value" is rejected.
"$WORKER" -- --grpc=localhost:8080 --data_address=localhost:9090 > /tmp/worker.log 2>&1 &
WPID=$!
trap "kill $WPID 2>/dev/null" EXIT

# The worker is ready once its gRPC port accepts connections (it logs nothing on start)
ready=0
for i in $(seq 1 30); do
    if (exec 3<>/dev/tcp/127.0.0.1/8080) 2>/dev/null; then ready=1; break; fi
    kill -0 $WPID 2>/dev/null || break
    sleep 1
done
[ $ready = 1 ] || { echo "worker failed to start:" >&2; tail -20 /tmp/worker.log >&2; exit 1; }

for q in '"${QUERIES[*]}"'; do
    id=$("$CLI" -t "Queries/EDBT/$q.yaml" start 2>/tmp/cli.err | tail -1)
    [ -n "$id" ] || { echo "$q failed to submit:" >&2; tail -5 /tmp/cli.err >&2; continue; }
    printf "%-11s submitted as %s\n" "$q" "$id"
    sleep 4
done

# Let the last windows close and flush before tearing the worker down.
sleep 6

echo
echo "Results in Output/EDBT/ (first line of each file is the schema header):"
for f in Output/EDBT/*.json; do
    [ -e "$f" ] || continue
    printf "  %-45s %s rows\n" "$(basename "$f")" "$(( $(wc -l < "$f") - 1 ))"
done
'
