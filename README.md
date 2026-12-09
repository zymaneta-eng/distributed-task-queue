# ⚡ Distributed Task Queue & Resilient Worker Engine (`distributed-task-queue`)

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/)
[![License: Proprietary Commercial](https://img.shields.io/badge/License-Proprietary%20Commercial-blue.svg)](#-commercial-licensing--deployment)
[![Code Style: Ruff](https://img.shields.io/badge/code%20style-ruff-000000.svg)](https://github.com/astral-sh/ruff)

> **Public Architecture & Showcase Repository:** This repository presents the architecture, capabilities, and CLI/test previews of the commercial `distributed-task-queue` package. Source code is maintained privately and provided under a commercial license (see [Commercial Licensing & Deployment](#-commercial-licensing--deployment)).

An asynchronous **distributed task queue and resilient background worker orchestration engine** built in Python (`asyncio`, Pydantic v2, `redis.asyncio`, Typer, and Rich). It provides priority-ordered job dispatching, atomic distributed idempotency locking, exponential backoff retries with randomized jitter, automatic Dead-Letter Queue (DLQ) quarantine and replay, worker-pool circuit breaking, graceful shutdown draining, and OpenMetrics / Prometheus telemetry export.

---

## 🎯 Who It Is For & Target Workloads

Designed for **backend engineering teams, fintech platforms, computer-vision pipelines, and integration services** that need deterministic fault isolation for workloads running outside synchronous HTTP request cycles:

1. **Outbound Webhook Delivery & Partner Integrations**:
   - Absorb transient `5xx` / connection failures using exponential backoff with jitter and fail-fast circuit breaking (`deliver_webhook_event`).
2. **Computer Vision & Spatial Processing Pipelines**:
   - Dispatch latency-sensitive frame feature extraction and visual odometry trajectory jobs (`track_visual_odometry_frames`) through the `critical` priority queue ahead of background batch traffic.
3. **Financial Settlement & Partner Payout Reconciliation**:
   - Enforce atomic idempotency deduplication keys so synchronous CPU-bound settlement batches (`reconcile_partner_payouts`, offloaded via `asyncio.to_thread`) do not double-execute under duplicate submissions.
4. **Poison-Pill Isolation & Operational Recovery**:
   - Automatically quarantine corrupted or unrecoverable payloads (`poison_pill_task`) into a Dead-Letter Queue with full Python stack traces for CLI inspection and one-command replay.

---

## ✨ Key Features

- **Strict Multi-Tier Priority Scheduling (`TaskPriority`)**:
  - Three priority queues (`critical`, `default`, `low` with priority rank weights `1`, `5`, `10`). Workers poll queues in strict priority order (configurable via `--queues`) and promote due scheduled/retry jobs back into their original priority tier.
- **Atomic Idempotency Deduplication (`acquire_idempotency_lock`)**:
  - Acquires `SET dtq:idemp:<key> "1" NX EX 3600` in Redis (or monotonic TTL lock in `InMemoryBroker`) when a worker begins processing. Duplicate tasks carrying an active `idempotency_key` are suppressed cleanly (`{"skipped_duplicate": True}`), while failed or circuit-deferred attempts automatically release the lock so legitimate retries and DLQ replays can execute.
- **Exponential Retry Backoff with Multiplicative Jitter (`RetryPolicy`)**:
  - Configurable `max_retries` (default `3`), `initial_delay` (`1.0s`), `max_delay` (`60.0s`), `backoff_factor` (`2.0`), and `jitter` (`True`). Computes `min(max_delay, initial_delay * (backoff_factor ** (attempt - 1)))` with `±20%` uniform jitter (`0.8x`–`1.2x`) to prevent thundering-herd retry storms.
- **Dead-Letter Queue (DLQ) Quarantine & Replay (`DLQRecord`)**:
  - Tasks exceeding `max_retries` are isolated into `dtq:dlq` with original `TaskPayload` (`args`, `kwargs`, `priority`, `idempotency_key`), `failure_reason`, full `stack_trace`, `worker_id`, and `total_attempts`. Supports CLI listing, traceback inspection, atomic replay (`requeue_dlq_task`), and purge.
- **Worker-Pool Circuit Breaker (`CircuitBreaker`)**:
  - State machine (`CLOSED` → `OPEN` → `HALF_OPEN`) guarding task execution with configurable `failure_threshold` (default `5`), `recovery_timeout` (`30.0s`), and `half_open_max_probes` (`1`). Open-circuit rejections release idempotency locks and reschedule tasks for `retry_after` seconds without consuming retry attempts.
- **Dual-Backend Broker Abstraction (`TaskBroker`)**:
  - `RedisBroker` (`redis.asyncio`) uses Redis Lists (`dtq:queue:<priority>`), Sorted Sets (`dtq:delayed`), Hashes (`dtq:in_flight`, `dtq:dlq`, `dtq:workers`), TTL Strings (`dtq:result:<task_id>`, 24h TTL), and `SET NX EX` locks (`dtq:idemp:<key>`).
  - `InMemoryBroker` (`asyncio.Lock` + `deque`) provides a zero-dependency backend for deterministic unit tests, CI pipelines, and the built-in `dtq simulate` verification suite.
- **Async & Threadpool Task Registry (`@task` / `TaskRegistry`)**:
  - Awaits `async def` coroutines natively and offloads synchronous `def` functions via `asyncio.to_thread`, enforced by per-task `asyncio.wait_for` execution timeouts.
- **Graceful Draining, Heartbeats & Prometheus Telemetry**:
  - `WorkerPool` emits periodic `WorkerHeartbeat` records (`worker_id`, `hostname`, `concurrency`, `active_tasks`, `completed_tasks`, `failed_tasks`, `uptime_seconds`), handles `SIGINT`/`SIGTERM` draining (`drain()`), and exports Prometheus/OpenMetrics text via `telemetry.py` (`render_prometheus_metrics` & `LatencyTracker`).

---

## 🏗 System Architecture

```mermaid
flowchart TD
    subgraph ClientTier["Client Application Tier"]
        APP["Application / Producer"]
        CLIENT["TaskQueueClient\n(enqueue, get_status, wait_for_result)"]
        APP --> CLIENT
    end

    subgraph BrokerTier["TaskBroker Tier (RedisBroker / InMemoryBroker)"]
        subgraph Queues["Priority Lists (dtq:queue:*)"]
            QCRIT["critical"]
            QDEF["default"]
            QLOW["low"]
        end
        DELAY["Delayed Sorted Set\n(dtq:delayed)"]
        INFLIGHT["In-Flight Registry\n(dtq:in_flight)"]
        IDEMP["Atomic Idempotency Locks\n(dtq:idemp:* — SET NX EX)"]
        RESULTS["Task Result Store\n(dtq:result:* — 24h TTL)"]
        DLQ["Dead-Letter Queue\n(dtq:dlq)"]
        WORKERS["Worker Heartbeats\n(dtq:workers)"]
    end

    subgraph WorkerTier["WorkerPool Supervisor (src/distributed_task_queue)"]
        POOL["WorkerPool\n(Concurrency: N Consumers)"]
        CB["CircuitBreaker\n(CLOSED / OPEN / HALF_OPEN)"]
        REG["TaskRegistry (@task)\n(async coroutine / asyncio.to_thread)"]
        HB["Heartbeat Loop\n(WorkerHeartbeat)"]
    end

    CLIENT -->|"enqueue(TaskPayload)"| QCRIT
    CLIENT -->|"enqueue(TaskPayload)"| QDEF
    CLIENT -->|"enqueue(TaskPayload)"| QLOW
    CLIENT -->|"delay_seconds > 0"| DELAY
    CLIENT -->|"wait_for_result()"| RESULTS

    DELAY -->|"Promote due tasks"| Queues
    Queues -->|"Strict priority dequeue()"| POOL
    POOL -->|"Track active job"| INFLIGHT
    POOL -->|"1. acquire_idempotency_lock()"| IDEMP
    POOL -->|"2. allow_execution()"| CB
    POOL -->|"3. asyncio.wait_for(execute)"| REG
    POOL -->|"ack(COMPLETED / DLQ)"| RESULTS
    POOL -->|"nack(requeue=True, delay)"| DELAY
    POOL -->|"Retries exhausted: send_to_dlq()"| DLQ
    POOL --> HB
    HB -->|"record_heartbeat()"| WORKERS
```

---

## 🔄 Task Execution & Retry Lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING: client.enqueue()
    PENDING --> RUNNING: WorkerPool.dequeue()

    RUNNING --> IDEMPOTENCY_GUARD: Check idempotency_key
    IDEMPOTENCY_GUARD --> COMPLETED: Lock exists (ack skipped_duplicate=True)
    IDEMPOTENCY_GUARD --> CIRCUIT_GUARD: Lock acquired (or no key)

    CIRCUIT_GUARD --> DELAYED_REQUEUE: CircuitBreakerOpenError (release lock, nack with retry_after)
    CIRCUIT_GUARD --> EXECUTING: Circuit CLOSED or HALF_OPEN probe allowed

    EXECUTING --> COMPLETED: Success within timeout (record_success, ack)
    EXECUTING --> FAILURE_HANDLING: Exception or TimeoutError (record_failure, release lock)

    FAILURE_HANDLING --> DELAYED_REQUEUE: attempts <= max_retries (RetryPolicy.calculate_delay)
    DELAYED_REQUEUE --> PENDING: Scheduled timestamp reached

    FAILURE_HANDLING --> DLQ: attempts > max_retries (send_to_dlq + ack state=DLQ)
    DLQ --> PENDING: dtq dlq replay (attempts reset to 0)

    COMPLETED --> [*]
```

---

## 🚀 Quick Start (Licensed Package Deployment)

> The commands below apply after receiving access to the licensed source package or private repository. This public repository contains architecture documentation and visual previews only.

### 1. Set Up Environment & Install Dependencies

From the root directory of the delivered source package:

```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# Linux / macOS:
# source .venv/bin/activate

pip install -r requirements.txt
pip install -e .   # installs `distributed_task_queue` and the `dtq` CLI entry point
cp .env.example .env
```

### 2. Run the Zero-Dependency End-to-End Resilience Simulation

Verify priority scheduling, transient webhook retry backoff, idempotency lock deduplication, poison-pill DLQ quarantine, and DLQ replay in a single terminal session using `InMemoryBroker` (no Redis server required):

```bash
dtq simulate
# Equivalent module invocation:
python -m distributed_task_queue.cli simulate
```

### 3. Launch a Redis-Backed Worker Pool & Inspect Telemetry

```bash
# Start an 8-coroutine worker pool connected to Redis:
dtq worker --concurrency 8 --queues "critical,default,low" --broker-url "redis://localhost:6379/0"

# In another terminal, inspect queue depths, active worker heartbeats, and DLQ counts:
dtq status --broker-url "redis://localhost:6379/0"

# Export OpenMetrics / Prometheus text metrics:
dtq metrics --broker-url "redis://localhost:6379/0"
```

### 4. Deploy with Docker Compose (Redis 7 + Worker Pool)

```bash
docker compose up -d --build
docker compose logs -f worker
```

---

## 💻 Python SDK Usage (Defining & Enqueuing Tasks)

### 1. Registering Async & CPU-Bound Tasks (`@task`)

```python
from distributed_task_queue import RetryPolicy, TaskPriority, task


@task(
    name="track_visual_odometry_frames",
    priority=TaskPriority.CRITICAL,
    retry_policy=RetryPolicy(max_retries=2, initial_delay=0.5),
    timeout_sec=15.0,
)
async def track_visual_odometry_frames(video_id: str, frame_count: int = 120) -> dict:
    # Async I/O or coroutine pipeline
    return {"video_id": video_id, "processed_frames": frame_count, "status": "TRAJECTORY_ESTIMATED"}


@task(
    name="reconcile_partner_payouts",
    priority=TaskPriority.DEFAULT,
    retry_policy=RetryPolicy(max_retries=2),
    timeout_sec=20.0,
)
def reconcile_partner_payouts(batch_id: str, total_orders: int = 250) -> dict:
    # Synchronous function automatically executed via asyncio.to_thread()
    return {"batch_id": batch_id, "reconciled_orders": total_orders, "status": "SETTLED"}
```

### 2. Submitting Jobs & Polling Results (`TaskQueueClient`)

```python
import asyncio
from distributed_task_queue import RedisBroker, TaskPriority, TaskQueueClient


async def main() -> None:
    broker = RedisBroker("redis://localhost:6379/0")
    client = TaskQueueClient(broker)

    try:
        task_id = await client.enqueue(
            "reconcile_partner_payouts",
            batch_id="BATCH-0042",
            total_orders=300,
            idempotency_key="recon_batch_0042_q4",
            priority=TaskPriority.DEFAULT,
        )
        result = await client.wait_for_result(task_id, timeout=15.0)
        print(f"Task {result.task_id}: state={result.state.value}, output={result.result}")
    finally:
        await broker.close()


asyncio.run(main())
```

---

## 🖥 Developer CLI Reference

Both `dtq` and `python -m distributed_task_queue.cli` expose the same Typer/Rich command suite (importing `demo_tasks.py` automatically so all 4 reference tasks are registered):

| Command | Options | Description |
|---------|---------|-------------|
| `dtq worker` | `-c, --concurrency INT` (`4`), `-q, --queues TEXT` (`critical,default,low`), `-b, --broker-url TEXT` | Start an asynchronous worker pool process and drain gracefully on `Ctrl+C`. |
| `dtq status` | `-b, --broker-url TEXT` | Render Rich tables for priority queue depths, active worker heartbeats, and DLQ summary. |
| `dtq metrics` | `-b, --broker-url TEXT` | Print Prometheus / OpenMetrics gauges and counters (`dtq_queue_depth`, `dtq_tasks_completed_total`, `dtq_tasks_failed_total`, `dtq_dlq_quarantine_total`, `dtq_active_workers`). |
| `dtq simulate` | *(none)* | Execute the 6-step in-memory resilience simulation and print a `PASS`/`FAIL` verification report. |
| `dtq dlq list` | `-l, --limit INT` (`20`), `-b, --broker-url TEXT` | List quarantined tasks in the Dead-Letter Queue. |
| `dtq dlq inspect <TASK_ID>` | `-b, --broker-url TEXT` | Display syntax-highlighted Python exception traceback and JSON payload by `task_id` or `dlq_id`. |
| `dtq dlq replay <TASK_ID>` | `-b, --broker-url TEXT` | Reset attempt counter and re-queue a quarantined DLQ record back into its priority queue. |
| `dtq dlq purge` | `-b, --broker-url TEXT` | Delete all quarantined records from the Dead-Letter Queue. |

---

## ⚙️ Configuration (`.env`)

`.env.example` provides the standard deployment configuration template (export environment variables in your shell or container environment, as `python-dotenv` is not auto-loaded at import time):

| Variable | Default | Runtime Scope & Description |
|----------|---------|-----------------------------|
| `REDIS_URL` | `redis://localhost:6379/0` | Read directly by CLI commands when `--broker-url` is omitted. If unset, CLI commands fall back to an in-process `InMemoryBroker`. |
| `WORKER_CONCURRENCY` | `4` | Reference worker concurrency setting (passed via `--concurrency` / `-c` or `WorkerPool(concurrency=...)`). |
| `WORKER_QUEUES` | `critical,default,low` | Comma-separated priority queue poll order (passed via `--queues` / `-q` or `WorkerPool(queues=...)`). |
| `HEARTBEAT_INTERVAL_SEC` | `5.0` | Worker heartbeat emission interval (`WorkerPool(heartbeat_interval_sec=5.0)`). |
| `DEFAULT_TASK_TIMEOUT_SEC` | `30.0` | Per-task execution timeout ceiling (`@task(timeout_sec=30.0)` / `TaskPayload.max_execution_time_sec`). |
| `CIRCUIT_BREAKER_FAILURE_THRESHOLD` | `5` | Consecutive failures required to trip `CircuitBreaker(failure_threshold=5)` to `OPEN`. |
| `CIRCUIT_BREAKER_RECOVERY_TIMEOUT` | `30.0` | Cooldown window in seconds before transitioning from `OPEN` to `HALF_OPEN` (`CircuitBreaker(recovery_timeout=30.0)`). |

---

## 🧪 Running Tests & Linter

The automated test suite comprises **30 passing pytest checks** across 7 test modules covering `InMemoryBroker`, `RetryPolicy` backoff/jitter math, `CircuitBreaker` transitions, `TaskQueueClient` idempotency and polling timeouts, `WorkerPool` sync/async execution and per-task timeouts, graceful shutdown draining, and all CLI commands:

```bash
python -m pytest -q
ruff check src tests
ruff format --check src tests
```

---

## 📌 Known Limitations & Roadmap

- **Worker-Local Circuit Breaker State**: `CircuitBreaker` tracks consecutive failure counts in each `WorkerPool` process memory rather than in a shared Redis key; multi-host fleet-wide circuit state synchronization is planned as a Redis-backed extension.
- **Broker Metrics Granularity**: `InMemoryBroker.get_metrics()` tracks live `pending_count`, `in_flight_count`, `completed_count`, `failed_count`, and `dlq_count` per queue, whereas `RedisBroker.get_metrics()` currently queries live queue depth (`LLEN`) and DLQ size (`HLEN`) while cumulative task counters are reported per worker via `WorkerHeartbeat`.
- **Multi-Process Broker Selection & Scaling**: When neither `REDIS_URL` nor `--broker-url` is provided, CLI commands instantiate a process-local `InMemoryBroker` (intended for `dtq simulate` and tests). For multi-process worker/CLI usage, point all commands to Redis; if scaling multiple worker containers via `docker compose up -d --scale worker=N`, remove the static `container_name: dtq-worker-pool` from `docker-compose.yml`.

---

## 🖼️ User Interface & System Preview

*Captured directly from the automated pytest suite and `distributed_task_queue.cli` terminal interface.*

![Automated pytest suite execution showing 30 passed tests in 7.28s](screenshots/01_tests.png)

![Typer/Rich CLI help output listing worker, status, metrics, simulate, and dlq commands](screenshots/04_cli_1.png)

All screenshots (2): [screenshots/](screenshots/README.md)

---

## 💼 Commercial Licensing & Deployment

This production module is developed and maintained by **Nataliia Zyma**.

The core engine is closed-source proprietary software available for **commercial licensing**, **custom enterprise integration**, or **turnkey business deployment**:
- **Direct Email:** [`zymaneta@gmail.com`](mailto:zymaneta@gmail.com)
- **GitHub:** [@zymaneta-eng](https://github.com/zymaneta-eng)
- **Turnkey Integration:** Full setup with your existing infrastructure, custom business rules, and SLA monitoring within 48–72 hours.
- **SLA & Response:** Enterprise inquiries are reviewed and answered within 2–4 business hours.
