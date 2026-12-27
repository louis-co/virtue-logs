#!/bin/sh
# Opt-in. Uses already-built local images on the selected test Docker daemon.
# Creates disposable Compose projects with new names and removes only those.
set -eu
cd "$(dirname "$0")"
unset COMPOSE_FILE COMPOSE_PROFILES COMPOSE_ENV_FILES COMPOSE_PROJECT_NAME
work=$(mktemp -d)
project=
: > "$work/empty.env"
export OPEN_VLOGS_PORT=29428 OPEN_VLOGS_AGENT_PORT=29429 OPEN_VLOGS_INSERT_PORT=29430
compose() {
    docker compose --env-file "$work/empty.env" -p "$project" -f "$file" --profile agent "$@"
}
cleanup() {
    code=$?
    trap - EXIT HUP INT TERM
    if [ -n "$project" ]; then
        if [ "$code" -ne 0 ]; then
            compose ps -a >&2 || :
            compose logs --tail 25 >&2 || :
        fi
        compose down -v || code=1
    fi
    rm -rf "$work"
    exit "$code"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
post() {
    curl -qfsS --noproxy '*' --max-time 8 -H 'AccountID: 71' -H 'ProjectID: 4' \
        --data-binary "{\"_msg\":\"$2\",\"service\":\"smoke\"}" \
        "http://127.0.0.1:$1/insert/jsonline?_stream_fields=service"
}
query() {
    curl -qfsS --noproxy '*' --max-time 8 -H 'AccountID: 71' -H "ProjectID: $1" \
        --data-urlencode 'query={service="smoke"} | fields _msg | sort by (_msg)' \
        "http://127.0.0.1:$OPEN_VLOGS_PORT/select/logsql/query"
}
verify() {
    attempt=0
    while [ "$attempt" -lt 45 ]; do
        result=$(query 4) || result=
        if [ "$result" = "$1" ]; then
            other=$(query 5)
            test -z "$other" || { echo "Unexpected event in another tenant" >&2; exit 1; }
            return
        fi
        attempt=$((attempt + 1))
        sleep 1
    done
    printf 'Expected\n%s\nReceived\n%s\n' "$1" "$result" >&2
    exit 1
}
start() {
    compose up --no-build --pull never -d --wait --wait-timeout 90
    running=$(compose ps -q)
    test -n "$running"
    for id in $running; do
        state=$(docker inspect --format '{{.Config.User}} {{.HostConfig.ReadonlyRootfs}} {{.State.Health.Status}}' "$id")
        test "$state" = '65532:65532 true healthy' || { echo "$id $state" >&2; exit 1; }
    done
}
docker image inspect open-vlogs:local ovagent:local >/dev/null
expected='{"_msg":"direct"}
{"_msg":"relay"}'
for role in single cluster; do
    file=compose.yaml
    receiver=open-vlogs
    writePort=$OPEN_VLOGS_PORT
    if [ "$role" = cluster ]; then
        file=compose.cluster.yaml
        receiver=insert
        writePort=$OPEN_VLOGS_INSERT_PORT
    fi
    project="ov-test-$role-$(basename "$work" | tr -cd '[:alnum:]' | tr '[:upper:]' '[:lower:]')"
    start
    post "$writePort" direct
    post "$OPEN_VLOGS_AGENT_PORT" relay
    verify "$expected"
    # Leave the receiver down until after the agent exits. Only the spool
    # volume can supply the third record after project recreation.
    compose stop "$receiver"
    post "$OPEN_VLOGS_AGENT_PORT" queued
    compose down
    start
    verify '{"_msg":"direct"}
{"_msg":"queued"}
{"_msg":"relay"}'
    compose down -v
    project=
    echo "Verified $role with recovery of database and relay volumes"
done
