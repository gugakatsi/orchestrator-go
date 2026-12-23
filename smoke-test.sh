#!/usr/bin/env bash
# Run from the repository root: bash smoke-test.sh
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HOST=127.0.0.1
MANAGER_PORT="${MANAGER_PORT:-5555}"
WORKER_BASE_PORT="${WORKER_BASE_PORT:-5556}"
WORKER_COUNT="${WORKER_COUNT:-3}"
TIMEOUT="${TIMEOUT:-180}"
IMAGE="${IMAGE:-nginx:alpine}"
PIDS=()
DOCKER_READY=0
TASK_NAME=""

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
step() { printf '\n==> %s\n' "$*"; }

for tool in go docker curl python3; do
    command -v "$tool" >/dev/null || die "Missing dependency: $tool"
done
[[ -f "$ROOT/lib/go.mod" ]] || die "Place this script next to the repository's lib/ directory."

# Check inputs and refuse to interfere with services already listening.
python3 - "$MANAGER_PORT" "$WORKER_BASE_PORT" "$WORKER_COUNT" "$TIMEOUT" <<'PY'
import socket, sys
manager, base, count, timeout = map(int, sys.argv[1:])
if not (1 <= count <= 32 and timeout > 0):
    sys.exit("WORKER_COUNT must be 1–32 and TIMEOUT must be positive.")
ports = [manager] + list(range(base, base + count))
if len(set(ports)) != len(ports) or any(not 1 <= p <= 65535 for p in ports):
    sys.exit("Ports must be distinct and in 1–65535.")
for port in ports:
    try:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", port))
    except OSError as exc:
        sys.exit(f"Port {port} unavailable: {exc}")
PY

RUN_DIR="$(mktemp -d "${TMPDIR:-/tmp}/cube-smoke.XXXXXXXX")"
# Normalize the path; every service uses this isolated working directory.
RUN_DIR="$(cd "$RUN_DIR" && pwd)"
BIN="$RUN_DIR/cube"
MANAGER="$HOST:$MANAGER_PORT"
TASK_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
EVENT_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
TASK_NAME="cube-smoke-$TASK_ID"

cleanup() {
    local rc=$?
    trap - EXIT INT TERM
    set +eu
    for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null; done
    for pid in "${PIDS[@]}"; do wait "$pid" 2>/dev/null; done
    if [[ "$DOCKER_READY" == 1 ]]; then
        # Only touch this run's randomly named container, never prune Docker.
        if docker container inspect "$TASK_NAME" >/dev/null 2>&1; then
            docker container rm -f "$TASK_NAME" >/dev/null || printf 'WARN: remove %s manually\n' "$TASK_NAME" >&2
        fi
    fi
    if [[ "$rc" != 0 ]]; then
        printf '\nSmoke test failed (exit %s). Recent logs:\n' "$rc" >&2
        for file in "$RUN_DIR"/*.log; do
            [[ -f "$file" ]] || continue
            printf '\n--- %s ---\n' "$file" >&2
            tail -30 "$file" >&2
        done
    fi
    printf '\nLogs and isolated test files: %s\n' "$RUN_DIR"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

step "Checking Docker and pulling $IMAGE"
docker info >/dev/null || die "Start Docker Desktop / Docker Engine first."
DOCKER_READY=1
# Pre-pull so Cube's polling loop is less likely to hit its first health-check cycle.
docker pull "$IMAGE" >"$RUN_DIR/pull.log" 2>&1 || die "Image pull failed."

step "Building Cube"
(cd "$ROOT/lib" && go build -o "$BIN" .) >"$RUN_DIR/build.log" 2>&1

cd "$RUN_DIR"
# BoltDB files stay outside the repository and away from existing task databases.
start_service() {
    local logfile="$1"
    shift
    "$BIN" "$@" >"$logfile" 2>&1 &
    PIDS+=("$!")
}

assert_alive() {
    local pid
    for pid in "${PIDS[@]}"; do
        kill -0 "$pid" 2>/dev/null || die "Cube process $pid exited unexpectedly."
    done
}

wait_http() {
    local address="$1" deadline=$((SECONDS + 30))
    until curl -fsS --max-time 2 "http://$address/tasks" >/dev/null 2>&1; do
        assert_alive
        (( SECONDS < deadline )) || die "API not ready: $address"
        sleep 1
    done
}

step "Starting $WORKER_COUNT workers"
WORKERS=""
for ((i=0; i<WORKER_COUNT; i++)); do
    port=$((WORKER_BASE_PORT + i))
    name="worker-$((i + 1))"
    start_service "$RUN_DIR/$name.log" worker \
        --host "$HOST" --port "$port" --name "$name" --dbtype persistent
    wait_http "$HOST:$port"
    WORKERS="${WORKERS:+$WORKERS,}$HOST:$port"
done

step "Starting manager at $MANAGER (Round Robin)"
start_service "$RUN_DIR/manager.log" manager \
    --host "$HOST" --port "$MANAGER_PORT" --workers "$WORKERS" \
    --scheduler roundrobin --dbType persistent
wait_http "$MANAGER"

step "Submitting task $TASK_ID"
python3 - "$EVENT_ID" "$TASK_ID" "$TASK_NAME" "$IMAGE" > task.json <<'PY'
import datetime, json, sys
event_id, task_id, name, image = sys.argv[1:]
json.dump({
    "ID": event_id,
    "State": 2,
    "Timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z"),
    "Task": {
        "ID": task_id,
        "Name": name,
        "State": 1,
        "Image": image,
        "ExposedPorts": {"80/tcp": {}},
        "HealthCheck": "/"
    }
}, sys.stdout, indent=2)
PY
"$BIN" run --manager "$MANAGER" --filename "$RUN_DIR/task.json"

# The current CLI can exit successfully even when an HTTP request is rejected.
# Check the actual API state instead of trusting its printed success message.
read_state() {
    curl -fsS --max-time 5 "http://$MANAGER/tasks" |
        python3 -c '
import json, sys
tasks = json.load(sys.stdin) or []
record = next((t for t in tasks if t and t.get("ID") == sys.argv[1]), None)
print(record.get("State", "missing") if record else "missing")
' "$TASK_ID"
}

wait_state() {
    local expected="$1" deadline=$((SECONDS + TIMEOUT)) state=""
    while (( SECONDS < deadline )); do
        assert_alive
        if state="$(read_state 2>/dev/null)"; then
            [[ "$state" == "$expected" ]] && return 0
            [[ "$state" != 4 ]] || die "Manager reported Failed for $TASK_ID."
        fi
        sleep 2
    done
    die "Timed out waiting for state $expected (last state: ${state:-unknown})."
}

step "Waiting for Running (2)"
wait_state 2
"$BIN" status --manager "$MANAGER"

step "Verifying the actual container and HTTP service"
[[ "$(docker inspect --format '{{.State.Running}}' "$TASK_NAME")" == true ]] ||
    die "Manager reported Running but container is not running."
# Worker.UpdateTasks currently runs only once at startup, so inspect Docker
# directly rather than depending on HostPorts being populated in Cube.
PORT="$(docker inspect --format '{{(index (index .NetworkSettings.Ports "80/tcp") 0).HostPort}}' "$TASK_NAME")"
[[ "$PORT" =~ ^[0-9]+$ ]] || die "No published host port for 80/tcp."
deadline=$((SECONDS + 30))
until curl -fsS --max-time 3 "http://$HOST:$PORT/" > "$RUN_DIR/http-response.html"; do
    assert_alive
    (( SECONDS < deadline )) || die "Container HTTP endpoint did not respond."
    sleep 1
done
printf 'HTTP endpoint responded: http://%s:%s/\n' "$HOST" "$PORT"

step "Stopping task through Cube"
"$BIN" stop --manager "$MANAGER" "$TASK_ID"
wait_state 3
"$BIN" status --manager "$MANAGER"

# The current worker can report Completed even when Docker removal failed.
if docker container inspect "$TASK_NAME" >/dev/null 2>&1; then
    die "Manager reported Completed but the container still exists."
fi
docker info >/dev/null || die "Docker daemon became unavailable during verification."

step "PASS: task submitted, ran, served HTTP, stopped and was removed"
