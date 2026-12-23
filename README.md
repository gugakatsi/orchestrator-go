[README.md](https://github.com/user-attachments/files/36760201/README.md)# Cube — Container Orchestrator in Go

Cube is a learning-oriented container orchestration system written in Go. It explores how a control plane distributes workloads across worker nodes, executes containers through Docker, tracks task state, schedules workloads and persists task metadata.

The focus is on understanding orchestration internals rather than replacing Kubernetes or Docker Swarm.

## Features

- Manager and independent worker processes communicating over HTTP
- Docker image pulling, container creation, start, stop, removal and inspection
- Task lifecycle validation and asynchronous task queues
- Pluggable Round Robin and experimental E-PVM scheduling
- CPU, memory, disk and load metrics (macOS via gopsutil; Linux via procfs)
- In-memory and BoltDB-backed task/event stores
- Manager-side polling and experimental health checks and restart handling
- Cobra command-line interface for running and stopping tasks and viewing status

## Architecture

```mermaid
flowchart TD
    CLI["Cube CLI"] -->|HTTP| API["Manager API"]
    API --> Q["Pending queue"]
    Q --> S["Scheduler"]
    S -->|Task event / HTTP| W1["Worker 1"]
    S -->|Task event / HTTP| W2["Worker 2"]
    S -->|Task event / HTTP| W3["Worker 3"]
    API --> DB["Task and event stores"]
    W1 --> D1["Docker Engine"]
    W2 --> D2["Docker Engine"]
    W3 --> D3["Docker Engine"]
    W1 --> WD1["Local task store"]
    W2 --> WD2["Local task store"]
    W3 --> WD3["Local task store"]
    W1 -.->|Polled task state / metrics| API
    W2 -.->|Polled task state / metrics| API
    W3 -.->|Polled task state / metrics| API
```

On a single development machine all workers can share the same Docker daemon. On separate hosts, each worker can use its own daemon.

### Task lifecycle

The manager receives a task event, places it in its pending queue, selects a worker and forwards the event. The worker persists the task, checks the state transition, runs the container and records its resulting state. The manager periodically polls workers for updates.

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Scheduled
    Scheduled --> Scheduled
    Scheduled --> Running
    Scheduled --> Failed
    Running --> Running
    Running --> Completed
    Running --> Failed
    Completed --> [*]
    Failed --> [*]
```

| State | JSON value |
| --- | ---: |
| Pending | 0 |
| Scheduled | 1 |
| Running | 2 |
| Completed | 3 |
| Failed | 4 |

The outer task event describes the request; the nested task carries the task specification and its state. Submission and stopping are asynchronous: an accepted request does not mean the Docker operation has finished.

## Requirements

- Go toolchain compatible with `lib/go.mod` (currently declares Go 1.27.0)
- A running Docker Engine or Docker Desktop installation, with permission to use the selected Docker context
- Network access to download Go modules and Docker images
- For the automated smoke test: Bash, curl, Python 3 and the Docker CLI

macOS is the primary local development configuration in this revision. Linux metrics collection exists, but the metrics API and scheduler still assume macOS statistics; use Round Robin for the basic demonstration.

## Quick start: automated smoke test

Place the accompanying `smoke-test.sh` beside this README in the repository root (the directory containing `lib/`).

```bash
bash smoke-test.sh
```

The script:

1. Checks dependencies, Docker and available ports.
2. Pulls the demo image and builds the Cube binary.
3. Starts three worker processes on ports 5556–5558.
4. Starts the manager on port 5555 using Round Robin.
5. Submits an nginx task through the Cube CLI.
6. Polls the manager until the task is Running; verifies Docker and tests the published HTTP service.
7. Sends a stop request and verifies Completed and actual container removal.
8. Stops the processes it launched and removes only its uniquely named test container if it remains.

The script creates a temporary directory for the binary, task JSON, logs and fresh BoltDB files. It prints that directory on exit and leaves it available for debugging. Existing repository databases are untouched. The pulled image is left in the Docker cache.

Optional settings:

```bash
MANAGER_PORT=6550 WORKER_BASE_PORT=6551 WORKER_COUNT=2 TIMEOUT=240 bash smoke-test.sh
```

Defaults: manager port 5555, first worker port 5556, three workers, 180 seconds per task-state wait, and `nginx:alpine`. If overriding `IMAGE`, use a long-running HTTP server image that serves HTTP 200 at `/` on container port 80. Run Docker locally, as the test probes its published port via localhost.

## Manual usage

From the repository root:

```bash
cd lib
go build -o cube .
./cube --help
```

Open separate terminals in `lib/` (or use separate working directories for persistent databases).

**Terminal 1: worker**

```bash
./cube worker --host 127.0.0.1 --port 5556 --name worker-1 --dbtype memory
```

**Terminal 2: another worker**

```bash
./cube worker --host 127.0.0.1 --port 5557 --name worker-2 --dbtype memory
```

**Terminal 3: manager**

```bash
./cube manager --host 127.0.0.1 --port 5555 \
  --workers 127.0.0.1:5556,127.0.0.1:5557 \
  --scheduler roundrobin --dbType memory
```

### Run a task

In another terminal, create `task.json` (use fresh UUIDs and a unique name for subsequent submissions):

```json
{
  "ID": "bb1d59ef-9fc1-4e4b-a44d-db571eeed203",
  "State": 2,
  "Task": {
    "ID": "266592cd-960d-4091-981c-8c25c44b1018",
    "Name": "cube-demo-nginx",
    "State": 1,
    "Image": "nginx:alpine",
    "Cpu": 0,
    "Memory": 0,
    "ExposedPorts": {
      "80/tcp": {}
    },
    "HealthCheck": "/"
  }
}
```

```bash
./cube run --manager 127.0.0.1:5555 --filename task.json
./cube status --manager 127.0.0.1:5555
```

Allow time for the manager and worker polling cycles and the image pull. The task specification allows CPU limits in cores and memory limits in bytes (zero means no explicit limit). Explicit port bindings and disk quotas are not fully implemented. Exposed ports are published dynamically by Docker.

Check the assigned port and test the service:

```bash
docker port cube-demo-nginx 80/tcp
# Replace PORT with the published host port.
curl http://127.0.0.1:PORT/
```

### Stop a task

```bash
./cube stop --manager 127.0.0.1:5555 266592cd-960d-4091-981c-8c25c44b1018
./cube status --manager 127.0.0.1:5555
```

Wait for Completed before terminating the manager and workers with Ctrl+C. If the task fails or a container remains, inspect Docker and remove only the demo container with `docker rm -f cube-demo-nginx`.

### CLI reference

| Command | Purpose | Important flags |
| --- | --- | --- |
| `cube manager` | Start the control plane | `--host`, `--port`, `--workers`, `--scheduler`, `--dbType` |
| `cube worker` | Start a worker agent | `--host`, `--port`, `--name`, `--dbtype` |
| `cube run` | Submit a task event file | `--manager`, `--filename` |
| `cube status` | List tasks | `--manager` |
| `cube stop <task-id>` | Request task termination | `--manager` |
| `cube node` | Intended to list cluster nodes | `--manager` (manager route not implemented yet) |

Note the case-sensitive database flags: **`--dbType`** for the manager, **`--dbtype`** for the worker. Supported store types are `memory` and `persistent`. Manager persistent files are `tasks.db` and `events.db`; worker files are named `<worker-name>_tasks.db`.

## HTTP API

| Method | Path | Manager | Worker |
| --- | --- | --- | --- |
| POST | /tasks | Queue task event | Queue nested task |
| GET | /tasks | List persisted tasks | List local tasks |
| DELETE | /tasks/{taskID} | Queue stop event | Queue stop request |
| GET | /stats | — | Worker metrics |

Submission returns HTTP 201; successful acceptance of a stop request returns HTTP 204. These responses confirm queue acceptance, not completion.

```bash
curl -X POST http://127.0.0.1:5555/tasks \
  -H 'Content-Type: application/json' \
  --data @task.json

curl http://127.0.0.1:5555/tasks
curl http://127.0.0.1:5556/stats
```

## Repository layout

```text
.
├── README.md
├── smoke-test.sh
├── Orchestrator-go/     # Learning notes
└── lib/                # Go module (cube)
    ├── main.go
    ├── cmd/            # Cobra CLI
    ├── manager/        # Control plane and HTTP API
    ├── worker/         # Task execution, HTTP API and host metrics
    ├── scheduler/      # Candidate selection and scoring
    ├── node/           # Remote worker representation
    ├── task/           # Task domain model and Docker adapter
    ├── store/          # Memory and BoltDB storage
    └── utils/          # HTTP retry helper
```

## Scheduling and metrics

Round Robin is the baseline scheduler. E-PVM is an experimental resource-aware scheduler using worker metrics and a placement cost function. Resource filtering, CPU cost calculation and treatment of unreachable workers still need correction before the latter can be relied on.

Worker metrics describe the host OS. With Docker Desktop, host metrics do not necessarily represent the capacity available inside Docker's Linux VM.

## Development and roadmap

```bash
cd lib
go build .
go test ./...
go test -race ./...
```

The source currently has no Go test files. The smoke test is a starting point for integration testing, not a substitute for concurrency or failure-recovery tests.

- [ ] Make task queues, shared state and stores safe for concurrent use.
- [ ] Separate desired and observed task state; make start/stop/restart idempotent.
- [ ] Fix worker inspection polling and guard failed/missing container responses.
- [ ] Normalize metrics and fix resource scoring, units and Round Robin indexing.
- [ ] Add worker registration, heartbeats, readiness and stale-node detection.
- [ ] Add bounded HTTP timeouts, error handling and reliable retries.
- [ ] Complete port bindings, health-check behavior and restart transitions.
- [ ] Register the manager's /nodes endpoint and complete the node CLI.
- [ ] Add unit tests, integration tests and CI.
- [ ] Implement recovery of worker assignments and task queues after manager restart.

## Current limitations

Cube is an educational prototype. The existing HTTP APIs are unauthenticated; run them on loopback or a trusted isolated network only. Fixed polling intervals cause scheduling delays. Health checks and restart behavior are experimental: the worker currently calls its inspection update routine only once on startup, so published ports may not be reflected in the manager's task records. The basic smoke test uses direct Docker inspection for that reason. Persistent stores do not by themselves provide full recovery of manager assignments or queued work.

## License

The repository's existing license file is empty; licensing terms have not yet been specified.

