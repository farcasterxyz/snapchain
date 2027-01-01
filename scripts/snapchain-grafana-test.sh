#!/bin/bash

# Tests for how snapchain.sh sets up Grafana. Runs the real script against real
# Grafana and statsd containers, so it needs docker, curl and jq.
#
#   ./scripts/snapchain-grafana-test.sh
#
# Each scenario gets its own home directory, compose project and ports, and they
# run in parallel. Stubs keep the script away from the rest of the machine: it
# never starts a node, edits the crontab or prunes the docker host.

set -euo pipefail

REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
REAL_DOCKER="$(command -v docker)"
REAL_CURL="$(command -v curl)"
REAL_HOME="$HOME"
WORK_DIR="$(mktemp -d)"
RUN_ID="snapchain-grafana-test-$$"
SCENARIOS="fresh_install autoupgrade_of_exposed_node autoupgrade_replaces_explicit_default_login
autoupgrade_keeps_operator_password"

cleanup() {
    for scenario in $SCENARIOS; do
        HOME="$REAL_HOME" "$REAL_DOCKER" compose -p "$RUN_ID-$scenario" down -v >/dev/null 2>&1 || true
    done
    rm -rf "$WORK_DIR" 2>/dev/null || true
}
trap cleanup EXIT

setup() {
    local name="$1"
    PORT="$2"
    export HOME="$WORK_DIR/$name"
    export COMPOSE_PROJECT_NAME="$RUN_ID-$name"
    export REPO_DIR PORT REAL_DOCKER REAL_CURL REAL_HOME
    NODE_DIR="$HOME/snapchain"
    mkdir -p "$NODE_DIR" "$HOME/bin"

    # Takes the macOS path through the script, which does not re-exec with sudo.
    printf '#!/bin/bash\necho Darwin\n' > "$HOME/bin/uname"
    printf '#!/bin/bash\nexit 0\n' > "$HOME/bin/crontab"

    cat > "$HOME/bin/docker" <<'EOF'
#!/bin/bash
[[ "$1" == "system" ]] && exit 0
HOME="$REAL_HOME" exec "$REAL_DOCKER" "$@"
EOF
    cat > "$HOME/bin/docker-compose" <<'EOF'
#!/bin/bash
[[ "${!#}" == "snapchain" ]] && exit 0
HOME="$REAL_HOME" exec "$REAL_DOCKER" compose "$@"
EOF
    # Serves the files under test in place of the @latest release tag.
    cat > "$HOME/bin/curl" <<'EOF'
#!/bin/bash
url="${!#}"
case "$url" in
https://raw.githubusercontent.com/*)
    path="${url#*@latest/}"
    path="${path%%\?*}"
    while [[ "$1" != "-o" ]]; do shift; done
    sed "s/:3000:3000'/:$PORT:3000'/" "$REPO_DIR/$path" > "$2"
    ;;
*) exec "$REAL_CURL" "$@" ;;
esac
EOF
    chmod +x "$HOME/bin/"*
    export PATH="$HOME/bin:$PATH"

    cat > "$NODE_DIR/.env" <<EOF
AGREE_NO_REWARDS_FOR_ME=true
HUB_OPERATOR_FID=1
SKIP_CRONTAB=true
SKIP_SELF_UPGRADE=true
STATSD_PUBLISH=$((PORT + 100))
EOF
    printf 'STATSD_ADMIN_PUBLISH=%s' "$((PORT + 200))" >> "$NODE_DIR/.env"
    cp "$REPO_DIR/scripts/snapchain.sh" "$NODE_DIR/snapchain.sh"
}

# Starts Grafana the way releases before the lockdown did: published on every
# interface, anonymous viewing on, stock login.
start_exposed_grafana() {
    cd "$NODE_DIR"
    mkdir -p grafana/data
    chmod 777 grafana grafana/data
    sed -e 's/\${MONITORING_BIND:-127.0.0.1}://' -e "s/3000:3000'/$PORT:3000'/" \
        "$REPO_DIR/docker-compose.mainnet.yml" > docker-compose.yml
    printf '[auth.anonymous]\nenabled = true\norg_name = Main Org.\norg_role = Viewer\n' > grafana/grafana.ini
    docker-compose up -d statsd grafana
    wait_until_healthy
    assert_eq "precondition: published on all interfaces" "0.0.0.0" "$(bound_addresses | head -n 1)"
    assert_eq "precondition: stock login works" "200" "$(status_as admin:admin)"
}

wait_until_healthy() {
    for _ in $(seq 1 90); do
        [[ "$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$PORT/api/health")" == "200" ]] && return 0
        sleep 1
    done
    echo "FAIL: Grafana did not become healthy"
    exit 1
}

run_script() {
    bash "$NODE_DIR/snapchain.sh" "$1" </dev/null
    cd "$NODE_DIR"
    wait_until_healthy
}

bound_addresses() {
    docker inspect "$(docker-compose ps -q grafana)" |
        jq -r '.[0].HostConfig.PortBindings["3000/tcp"][].HostIp | if . == "" then "0.0.0.0" else . end'
}

status_as() {
    curl -s -o /dev/null -w '%{http_code}' -u "${1:-none:none}" "http://127.0.0.1:$PORT/api/org"
}

status_anonymous() {
    curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$PORT/api/org"
}

saved_creds() {
    grep '^GRAFANA_CREDS=' "$NODE_DIR/.env" | cut -d= -f2- || true
}

assert_eq() {
    if [[ "$2" == "$3" ]]; then
        echo "ok: $1"
    else
        echo "FAIL: $1 (expected '$2', got '$3')"
        FAILED=1
    fi
}

assert_locked_down() {
    assert_eq "Grafana is published on loopback only" "127.0.0.1" "$(bound_addresses)"
    assert_eq "anonymous requests are rejected" "401" "$(status_anonymous)"
    assert_eq "admin:admin is rejected" "401" "$(status_as admin:admin)"
}

assert_generated_login() {
    assert_eq "GRAFANA_CREDS from .env logs in" "200" "$(status_as "$(saved_creds)")"
    assert_eq ".env is readable by its owner only" "-rw-------" "$(ls -l "$NODE_DIR/.env" | cut -c1-10)"
    assert_eq "existing .env keys survive" "1" "$(grep -c "^STATSD_ADMIN_PUBLISH=$((PORT + 200))\$" "$NODE_DIR/.env")"
}

fresh_install() {
    echo >> "$NODE_DIR/.env"
    run_script upgrade
    assert_locked_down
    assert_generated_login
    assert_eq "the dashboard is installed" "1" \
        "$(curl -s -u "$(saved_creds)" "http://127.0.0.1:$PORT/api/search?type=dash-db" | jq length)"

    local creds
    creds="$(saved_creds)"
    run_script upgrade
    assert_eq "a second upgrade keeps the login" "$creds" "$(saved_creds)"
    assert_eq "the login still works" "200" "$(status_as "$creds")"
}

autoupgrade_of_exposed_node() {
    start_exposed_grafana
    docker-compose exec -T statsd touch /opt/graphite/storage/marker
    run_script autoupgrade
    assert_locked_down
    assert_generated_login
    assert_eq "stored metrics survive" "/opt/graphite/storage/marker" \
        "$(docker-compose exec -T statsd ls /opt/graphite/storage/marker 2>&1)"
}

autoupgrade_replaces_explicit_default_login() {
    start_exposed_grafana
    printf '\nGRAFANA_CREDS=admin:admin' >> "$NODE_DIR/.env"
    run_script autoupgrade
    assert_locked_down
    assert_generated_login
    assert_eq ".env has a single GRAFANA_CREDS" "1" "$(grep -c '^GRAFANA_CREDS=' "$NODE_DIR/.env")"
}

autoupgrade_keeps_operator_password() {
    start_exposed_grafana
    curl -s -o /dev/null -X PUT -u admin:admin -H 'Content-Type: application/json' \
        -d '{"oldPassword":"admin","newPassword":"operator-pass","confirmNew":"operator-pass"}' \
        "http://127.0.0.1:$PORT/api/user/password"
    run_script autoupgrade
    assert_locked_down
    assert_eq "the operator's password still works" "200" "$(status_as admin:operator-pass)"
    assert_eq "no login is written to .env" "" "$(saved_creds)"
}

run_scenario() {
    FAILED=0
    setup "$1" "$2"
    "$1"
    return "$FAILED"
}

"$REAL_DOCKER" compose -f "$REPO_DIR/docker-compose.mainnet.yml" pull -q statsd grafana

port=13000
pids=""
for scenario in $SCENARIOS; do
    port=$((port + 1))
    (run_scenario "$scenario" "$port") > "$WORK_DIR/$scenario.log" 2>&1 &
    pids="$pids $!"
done

failures=0
set -- $pids
for scenario in $SCENARIOS; do
    if wait "$1"; then
        echo "PASS $scenario"
    else
        echo "FAIL $scenario"
        failures=$((failures + 1))
    fi
    grep -E '^(ok|FAIL):' "$WORK_DIR/$scenario.log" | sed 's/^/  /' || true
    if [[ -n "${VERBOSE:-}" ]]; then
        sed 's/^/    | /' "$WORK_DIR/$scenario.log"
    fi
    shift
done

[[ "$failures" == 0 ]]
