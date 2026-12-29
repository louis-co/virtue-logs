#!/bin/sh
# Emit one JSON report per fixture and engine order. Supply two local binaries.
set -eu
if [ "$#" -ne 2 ]; then
    echo "usage: $0 open-vlogs victoria-logs-prod" >&2
    exit 2
fi
virtue=$1
reference=$2
driver=$(dirname "$0")/run.py
# Pin one UTC day even when the sweep crosses midnight.
day=$(python3 -c 'import datetime as d; print(d.datetime.now(d.timezone.utc).date() - d.timedelta(days=1))')
for order in '' '--reference-first'; do
    while read -r kind cpus writers batch rows; do
        python3 -B "$driver" --binary "$virtue" --reference "$reference" \
            --day "$day" --kind "$kind" --cpus "$cpus" --writers "$writers" --batch "$batch" \
            --rows "$rows" --include-buffered --runs 5 ${order:+"$order"}
    done <<'CASES'
service 1 1 1 400
service 1 1 64 30000
service 2 4 512 100000
service 4 8 2000 200000
wide 1 1 64 10000
wide 4 8 1000 40000
sparse 1 1 64 30000
sparse 4 8 1000 100000
CASES
done
