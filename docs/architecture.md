# Architecture

This document describes the internal architecture of Pipeline Forge.

## Overview

Pipeline Forge is designed as a layered system with clear separation of concerns:

```
┌────────────────────────────────────────────────────────────────────┐
│                           CLI Layer                                │
│                    (pipeline_forge/cli/main.py)                    │
├────────────────────────────────────────────────────────────────────┤
│                                                                    │
│  ┌────────────────────────────────────────────────────────────┐    │
│  │                    Core Pipeline Engine                    │    │
│  │                                                            │    │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │    │
│  │  │   Pipeline   │  │    Task      │  │   Config     │      │    │
│  │  │   (State     │  │  (Execution  │  │   (YAML      │      │    │
│  │  │   Machine)   │  │   Unit)      │  │   Parsing)   │      │    │
│  │  └──────┬───────┘  └──────────────┘  └──────────────┘      │    │
│  │         │                                                  │    │
│  │         ▼                                                  │    │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │    │
│  │  │  Dependency  │  │   Executor   │  │    Retry     │      │    │
│  │  │  Resolver    │  │  (Async)     │  │   Manager    │      │    │
│  │  └──────────────┘  └──────────────┘  └──────────────┘      │    │
│  │                                                            │    │
│  │  ┌──────────────┐                                          │    │
│  │  │   Circuit    │                                          │    │
│  │  │   Breaker    │                                          │    │
│  │  └──────────────┘                                          │    │
│  └────────────────────────────────────────────────────────────┘    │
│                                                                    │
├────────────────────────────────────────────────────────────────────┤
│                        Dashboard Layer                             │
│  ┌───────────────────┐    ┌───────────────────┐                    │
│  │ Terminal Dashboard│    │ Metrics Collector │                    │
│  │ (Rich TUI)        │    │                   │                    │
│  └───────────────────┘    └───────────────────┘                    │
├────────────────────────────────────────────────────────────────────┤
│                     Distributed Layer (Alpha)                      │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐          │
│  │  Scheduler   │    │  Work Queue  │    │    Node      │          │
│  │ (Work Steal) │    │  (Atomic)    │    │  (Worker)    │          │
│  └──────────────┘    └──────────────┘    └──────────────┘          │
├────────────────────────────────────────────────────────────────────┤
│                         Plugin Layer                               │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐          │
│  │  BasePlugin  │    │  Transform   │    │  Connector   │          │
│  │              │    │  Plugin      │    │  Plugin      │          │
│  └──────────────┘    └──────────────┘    └──────────────┘          │
└────────────────────────────────────────────────────────────────────┘
```

---

## Component Details

### CLI Layer

**Location:** `pipeline_forge/cli/main.py`

The CLI provides the user interface via argparse. Supported commands:

| Command     | Description                       |
|-------------|-----------------------------------|
| `run`       | Execute a pipeline from YAML file |
| `validate`  | Validate pipeline configuration   |
| `init`      | Initialize a new pipeline project |
| `dashboard` | Start standalone dashboard server |

---

### Core Pipeline Engine

**Location:** `pipeline_forge/core/`

#### Pipeline (`pipeline.py`)

The central orchestrator managing pipeline lifecycle:

**States:**
```
PENDING → RUNNING → COMPLETED
              ↓
           FAILED
              ↓
         CORRUPTED (if state inconsistency detected)
```

**Key Features:**
- State snapshots after each task for recovery
- Corruption detection (e.g., completed pipeline with running tasks)
- Automatic recovery from last valid snapshot

#### Task (`task.py`)

Represents a single unit of work:

**States:**
```
PENDING → RUNNING → COMPLETED
              ↓
           FAILED → RETRYING → PENDING (retry loop)
              ↓
         CANCELLED
```

**Task Configuration:**
```yaml
name: task_name
command: "shell command"
timeout: 300
dependencies: ["other_task"]
retry:
  max_attempts: 3
  backoff_factor: 1.5
environment:
  KEY: value
```

#### Dependency Resolver (`dependency_resolver.py`)

Implements topological sorting with cycle detection:

1. Build dependency graph from task list
2. Detect cycles using DFS
3. Return execution order (topologically sorted)
4. Error on circular dependencies

#### Executor (`executor.py`)

Manages concurrent task execution:

- Semaphore-based concurrency control
- Creates execution context per task
- Tracks execution history for loop detection
- Integrates retry handler and circuit breaker

#### Retry Manager (`retry.py`)

Implements exponential backoff with jitter:

```
delay = base_delay × (exponential_base ^ attempt) × backoff_multiplier
delay = min(delay, max_delay)
if jitter:
    delay *= random(0.5, 1.0)
```

**Configuration:**
```python
RetryConfig(
    max_attempts=3,
    base_delay=1.0,
    max_delay=60.0,
    exponential_base=2.0,
    jitter=True
)
```

#### Circuit Breaker (`circuit_breaker.py`)

Prevents cascading failures:

**States:**
```
CLOSED → OPEN (after failure_threshold failures)
   ↑        ↓
   └── HALF_OPEN (after recovery_timeout)
           ↓
       CLOSED (after success_threshold successes)
```

---

### Dashboard Layer

**Location:** `pipeline_forge/dashboard/`

#### Terminal Dashboard (`terminal_dashboard.py`)

Real-time terminal UI using Rich library:

- Runs in separate thread
- Updates at configurable refresh interval
- Shows task status, duration, retry counts
- Displays error messages inline

#### Metrics Collector (`metrics_collector.py`)

Collects execution metrics:

- Task start/end times
- Duration per task
- Retry counts
- CPU/memory usage (when available)

---

### Distributed Layer (Alpha)

**Location:** `pipeline_forge/distributed/`

> **Status:** Architecture complete, production hardening in progress.

#### Scheduler (`scheduler.py`)

Coordinates task distribution across nodes:

- Round-robin node selection (basic)
- Work stealing when load imbalance detected
- Node health monitoring via heartbeats

#### Work Queue (`work_queue.py`)

Thread-safe distributed queue:

- Atomic lock for enqueue/dequeue
- Steal from queue tail (minimizes contention)
- Tracks pending, completed, failed tasks

#### Node (`node.py`)

Worker node abstraction:

- Receives tasks from scheduler
- Reports health via heartbeats
- Returns results to coordinator

---

### Plugin Layer

**Location:** `pipeline_forge/plugins/`

#### BasePlugin (`base.py`)

Abstract base for all plugins:

```python
class BasePlugin(ABC):
    @abstractmethod
    def validate_config(self) -> bool: ...
    def initialize(self) -> None: ...
    def cleanup(self) -> None: ...
```

#### TransformPlugin

For data transformation tasks:

```python
class TransformPlugin(BasePlugin):
    @abstractmethod
    def transform(self, data: Any) -> Any: ...
    def get_schema(self) -> Optional[Dict]: ...
```

#### ConnectorPlugin

For data source/sink connections:

```python
class ConnectorPlugin(BasePlugin):
    @abstractmethod
    def connect(self) -> bool: ...
    @abstractmethod
    def disconnect(self) -> None: ...
    def test_connection(self) -> bool: ...
```

---

## Data Flow

### Local Execution

```
1. CLI parses YAML config
2. Pipeline loads tasks
3. DependencyResolver orders tasks
4. Executor runs tasks (respecting concurrency limit)
   └─ For each task:
      ├─ Check circuit breaker
      ├─ Create execution context
      ├─ Run with RetryManager
      ├─ Update task state
      └─ Save pipeline snapshot
5. Dashboard displays progress (if enabled)
6. Pipeline returns result
```

### Distributed Execution (Alpha)

```
1. CLI parses YAML config with distributed flag
2. Scheduler receives task list
3. Scheduler assigns tasks to nodes (round-robin)
4. Nodes execute tasks locally
5. Work stealing rebalances load
   └─ Idle nodes steal from busy nodes' queue tails
6. Results aggregated at coordinator
7. Dashboard shows cluster-wide progress
```

---

## Configuration Schema

**Pipeline YAML:**
```yaml
name: string (required)
version: string (required)

tasks:
  - name: string (required)
    command: string (required for shell tasks)
    timeout: integer (seconds)
    dependencies: [string]
    retry:
      max_attempts: integer
      backoff_factor: float
    environment:
      KEY: value

settings:
  parallel_tasks: integer (default: 4)
  log_level: DEBUG|INFO|WARNING|ERROR
  dashboard_enabled: boolean
```

---

## Error Handling

### Task Failures

1. Task fails → Retry with backoff
2. Max retries exceeded → Task marked FAILED
3. Circuit breaker records failure
4. Pipeline snapshot saved
5. Dependent tasks skipped

### State Corruption

Detected when:
- Pipeline COMPLETED but tasks still RUNNING
- More completed tasks than total tasks
- Dependency violations during execution

Recovery:
1. Find last valid snapshot
2. Restore pipeline state
3. Continue from last completed task

---

## Technology Stack

| Component          | Technology         |
|--------------------|--------------------|
| CLI                | argparse, Click    |
| Config parsing     | PyYAML, jsonschema |
| Terminal UI        | Rich               |
| Async execution    | asyncio            |
| Process monitoring | psutil             |
| File watching      | watchdog           |
| HTTP requests      | requests           |

---

## Future Architecture

See [ROADMAP.md](ROADMAP.md) for planned architectural changes:

- REST API layer
- Web dashboard (WebSocket-based)
- Kubernetes operator
- Plugin marketplace
