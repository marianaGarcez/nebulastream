#!/usr/bin/env bash
# Deploy the SIGMOD 2025 demo queries against a local single-node worker.
#
#   ./Queries/deploy.sh            deploy all eight queries
#   ./Queries/deploy.sh Q3 Q7      deploy only the named ones
#
# Runs everything inside the dev container, so the only prerequisite is a built tree and a
# running Docker daemon. Results land in Output/.
#
#   NES_IMAGE  the dev image (default nebulastream/nes-development:poc-meos-a4628bf, MEOS on Leo's
#              extensible-data-types-poc dependencies)
#   NES_BUILD  the build tree (default <repo>/build-docker); it may lie outside the repository
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="${NES_IMAGE:-nebulastream/nes-development:poc-meos-a4628bf}"
BUILD="$(cd "${NES_BUILD:-$REPO/build-docker}" && pwd)"
QUERIES=("$@")
if [ ${#QUERIES[@]} -eq 0 ]; then
    QUERIES=(Q1 Q2 Q3 Q4 Q5 Q6 Q7 Q8)
fi

mkdir -p "$REPO/Output"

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
    id=$("$CLI" -t "Queries/$q.yaml" start 2>/dev/null | tail -1)
    printf "%-4s submitted as %s\n" "$q" "$id"
    sleep 6
done

# Let the last windows close and flush before tearing the worker down.
sleep 8

echo
echo "Results in Output/ (first line of each file is the schema header):"
for f in Output/*.json; do
    [ -e "$f" ] || continue
    printf "  %-40s %s rows\n" "$(basename "$f")" "$(( $(wc -l < "$f") - 1 ))"
done
'
