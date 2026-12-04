#!/usr/bin/env bash
# Build if needed, deploy the EDBT 2026 queries, and print what each one answered.
#
#   ./Queries/EDBT/run.sh                  all queries
#   ./Queries/EDBT/run.sh Query1 Query9    only the named ones
#
#   NES_BUILD  the build tree (default <repo>/build-docker). Any build of the same engine works, e.g. the SIGMOD demo's:
#              NES_BUILD=~/dev/nebulastream-demo/build-docker ./Queries/EDBT/run.sh
#   NES_INPUT  a CSV to read instead of the SNCB sample, e.g. the full SNCB data; a header line is dropped into a copy
#              beside it (<name>.noheader.csv), made once, as the CSV parser reads every line as a record
#   NES_JOBS   parallel compile jobs when it has to build (default 6; lower it if the compiler runs out of memory)
#   NES_SHOW   rows printed per query (default 20; every row stays in Output/EDBT/)
#   NES_IMAGE  the dev image (default nebulastream/nes-development:poc-meos-a4628bf)
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
IMAGE="${NES_IMAGE:-nebulastream/nes-development:poc-meos-a4628bf}"
BUILD="${NES_BUILD:-$REPO/build-docker}"
JOBS="${NES_JOBS:-6}"

if [ ! -x "$BUILD/nes-single-node-worker/nes-single-node-worker" ] || [ ! -x "$BUILD/nes-frontend/apps/nes-cli" ]; then
    echo "== Building nes-single-node-worker and nes-cli in $BUILD (the first build takes a while)"
    mkdir -p "$BUILD"
    # A git worktree keeps its metadata in the main repository; the build reads it, so it is mounted at the same path
    GITDIR="$(cd "$REPO" && cd "$(git rev-parse --git-common-dir)" && pwd)"
    docker run --rm -v "$REPO":/work -v "$GITDIR":"$GITDIR" -v "$(cd "$BUILD" && pwd)":/build -w /build "$IMAGE" bash -c "
        set -e
        [ -f /build/build.ninja ] || cmake -G Ninja -S /work -B /build -DCMAKE_BUILD_TYPE=RelWithDebInfo
        ninja -C /build -j$JOBS nes-single-node-worker nes-cli"
fi

if [ -n "${NES_INPUT:-}" ]; then
    if head -1 "$NES_INPUT" | grep -q '[A-Za-z]'; then
        stripped="${NES_INPUT%.csv}.noheader.csv"
        if [ ! -s "$stripped" ] || [ "$stripped" -ot "$NES_INPUT" ]; then
            echo "== Dropping the header line of $NES_INPUT into $stripped"
            tail -n +2 "$NES_INPUT" > "$stripped"
        fi
        NES_INPUT="$stripped"
    fi
    echo "== Input: $NES_INPUT ($(wc -l < "$NES_INPUT" | tr -d ' ') rows)"
    export NES_INPUT
fi

echo "== Deploying (query, id, final status, time to run over the input)"
rm -f "$REPO"/Output/EDBT/*.json
NES_BUILD="$BUILD" NES_IMAGE="$IMAGE" "$REPO/Queries/EDBT/deploy.sh" "$@"

echo
echo "== Results"
python3 - "$REPO/Output/EDBT" <<'PY'
import json, os, sys
folder = sys.argv[1]
LIMIT = int(os.environ.get("NES_SHOW", "20"))
for name in sorted(os.listdir(folder)):
    if not name.endswith(".json"):
        continue
    lines = [l for l in open(os.path.join(folder, name)).read().splitlines()[1:] if l.strip()]
    print(f"\n--- {name}: {len(lines)} rows" + (f" (first {LIMIT} shown, all in Output/EDBT/{name})" if len(lines) > LIMIT else ""))
    lines = lines[:LIMIT]
    rows = []
    for line in lines:
        row = json.loads(line)
        # A trajectory is long: show its number of points and its first and last one
        for key, value in row.items():
            if isinstance(value, dict) and "sequence" in value:
                points = value["sequence"]
                ends = lambda p: f"({p['lon']} {p['lat']} @{p['ts']})"
                row[key] = f"{len(points)} points {ends(points[0])} .. {ends(points[-1])}" if points else "0 points"
            elif isinstance(value, dict) and ("neighbors" in value or "pairs" in value):
                # TOP_K's answer: each candidate as id:distance, or id1-id2:distance for a pair
                items = value.get("neighbors", value.get("pairs"))
                row[key] = " ".join(
                    (f"{c['id']}" if "id" in c else f"{c['id1']}-{c['id2']}") + f":{round(c['distance'], 5)}" for c in items)
            elif isinstance(value, str) and value.startswith("[POINT"):
                # A MEOS trajectory as text: its number of instants and its first one
                instants = value.strip("[]").split(", ")
                row[key] = f"{len(instants)} instants, first {instants[0]}"
            elif isinstance(value, float):
                row[key] = round(value, 5)
        rows.append(row)
    if not rows:
        continue
    keys = list(rows[0].keys())
    widths = {k: max(len(k), *(len(str(r[k])) for r in rows)) for k in keys}
    print("  " + "  ".join(k.ljust(widths[k]) for k in keys))
    for r in rows:
        print("  " + "  ".join(str(r[k]).ljust(widths[k]) for k in keys))
PY
