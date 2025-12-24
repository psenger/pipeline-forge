<p align="center">
  <img src="docs/assets/logo.svg" alt="Pipeline Forge Logo" width="200" />
</p>

<h1 align="center">Pipeline Forge</h1>

<p align="center">
  <strong>Build, orchestrate, and monitor data pipelines with confidence.</strong>
</p>

<p align="center">
  <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/python-3.8%2B-blue.svg" alt="Python 3.8+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-green.svg" alt="License: MIT"></a>
  <a href="#project-status"><img src="https://img.shields.io/badge/status-alpha-orange.svg" alt="Status: Alpha"></a>
</p>

<p align="center">
  <a href="#what-is-pipeline-forge">What is it?</a> •
  <a href="#features">Features</a> •
  <a href="#quick-start">Quick Start</a> •
  <a href="#architecture">Architecture</a> •
  <a href="#use-cases">Use Cases</a> •
  <a href="#documentation">Docs</a>
</p>

---

## What is Pipeline Forge?

> *"My ETL job failed at 3 AM. Again. Which step? No idea."*

Pipeline Forge is a CLI framework that brings sanity to data pipeline orchestration. Define your workflows in simple YAML, get automatic dependency resolution, built-in retry logic, circuit breakers, and a real-time terminal dashboard—all without the operational overhead of heavyweight orchestrators.

**Pipeline Forge is for teams who want Airflow-level visibility without Airflow-level complexity.**

---

## Features

### Core Pipeline Engine
- **YAML-based configuration** — Human-readable pipeline definitions
- **Dependency resolution** — Automatic topological sorting with cycle detection
- **Parallel execution** — Configurable concurrent task limits
- **Shell & Python tasks** — Run any command or Python function

### Reliability & Fault Tolerance
- **Retry with exponential backoff** — Configurable attempts, delays, and jitter
- **Circuit breaker pattern** — Prevent cascading failures automatically
- **State snapshots** — Recover from corruption with checkpoint restoration
- **Timeout protection** — No more hung tasks

### Distributed Execution
- **Work stealing scheduler** — Automatic load balancing across nodes
- **Node health monitoring** — Detect and route around failures
- **Atomic task queues** — Thread-safe distributed coordination

### Observability
- **Real-time terminal dashboard** — Watch execution as it happens
- **Task metrics** — Duration, retry count, CPU/memory usage
- **Execution history** — Full audit trail of every run

---

## Quick Start

### 1. Install

```bash
pip install -r requirements.txt
```

### 2. Create a Pipeline

```yaml
# my_pipeline.yaml
name: hello_pipeline
version: "1.0"

tasks:
  - name: extract
    command: "echo 'Extracting data...'"
    timeout: 60

  - name: transform
    command: "echo 'Transforming data...'"
    dependencies: ["extract"]
    timeout: 120

  - name: load
    command: "echo 'Loading data...'"
    dependencies: ["transform"]
    timeout: 60

settings:
  parallel_tasks: 2
  log_level: INFO
```

### 3. Run

```bash
python -m pipeline_forge.cli.main run my_pipeline.yaml --dashboard
```

<p align="center">
  <img src="docs/assets/dashboard-screenshot.gif" alt="Pipeline Forge Dashboard" width="600" />
</p>

→ See [Getting Started Guide](docs/getting_started.md) for complete walkthrough.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                        Pipeline Forge CLI                         │
│                    python -m pipeline_forge.cli.main              │
├──────────────────────────────────────────────────────────────────┤
│                                                                    │
│  ┌──────────────┐    ┌──────────────┐    ┌───────────────────┐   │
│  │    Config    │    │   Pipeline   │    │     Terminal      │   │
│  │    Parser    │───▶│    Engine    │───▶│    Dashboard      │   │
│  │  (YAML/JSON) │    │              │    │   (Rich TUI)      │   │
│  └──────────────┘    └──────┬───────┘    └───────────────────┘   │
│                             │                                      │
│              ┌──────────────┼──────────────┐                      │
│              ▼              ▼              ▼                      │
│       ┌──────────┐   ┌──────────┐   ┌──────────┐                 │
│       │ Executor │   │  Retry   │   │ Circuit  │                 │
│       │          │   │ Manager  │   │ Breaker  │                 │
│       └────┬─────┘   └──────────┘   └──────────┘                 │
│            │                                                       │
│            ▼                                                       │
│  ┌───────────────────────────────────────────────────────────┐   │
│  │                    Task Execution                          │   │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐       │   │
│  │  │ Task 1  │  │ Task 2  │  │ Task 3  │  │ Task N  │       │   │
│  │  └─────────┘  └─────────┘  └─────────┘  └─────────┘       │   │
│  └───────────────────────────────────────────────────────────┘   │
│                                                                    │
├──────────────────────────────────────────────────────────────────┤
│                     Distributed Layer (Optional)                   │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐        │
│  │  Scheduler   │───▶│  Work Queue  │───▶│    Nodes     │        │
│  │ (Work Steal) │    │   (Atomic)   │    │  (Workers)   │        │
│  └──────────────┘    └──────────────┘    └──────────────┘        │
└──────────────────────────────────────────────────────────────────┘
```

| Component | Technology | Purpose |
|-----------|------------|---------|
| CLI | Click, argparse | Command-line interface |
| Config | PyYAML, jsonschema | Pipeline definition parsing |
| Dashboard | Rich | Real-time terminal UI |
| Execution | asyncio | Concurrent task running |
| Reliability | Custom | Retry, circuit breaker, recovery |

---

## Use Cases

### Data Engineers
> "I need to orchestrate ETL jobs with proper error handling and monitoring."

Define extract-transform-load workflows with automatic retries, dependency management, and real-time visibility into execution status.

### DevOps Engineers
> "I want to automate deployment pipelines without standing up Airflow."

Run build, test, and deploy tasks with circuit breakers to prevent cascading failures and detailed logs for debugging.

### ML Engineers
> "I need reproducible training pipelines with checkpointing."

Chain data prep, training, evaluation, and deployment tasks with state snapshots for recovery and metrics collection.

### Platform Teams
> "We need self-service pipeline infrastructure for internal teams."

Provide a lightweight, YAML-based pipeline framework that teams can adopt without complex infrastructure setup.

---

## Documentation

| Guide | Description |
|-------|-------------|
| [Getting Started](docs/getting_started.md) | Installation and first pipeline |
| [API Reference](docs/api_reference.md) | Python API documentation |
| [Examples](docs/examples/) | Sample pipelines for common patterns |
| [Performance Tuning](docs/performance_tuning.md) | Optimization guide |
| [Troubleshooting](docs/troubleshooting.md) | Common issues and solutions |

---

## Project Status

Pipeline Forge is currently in **Alpha**. Core functionality works, but APIs may change.

### What Works
- [x] YAML pipeline definition and validation
- [x] Dependency resolution with cycle detection
- [x] Task execution with parallel workers
- [x] Retry with exponential backoff
- [x] Circuit breaker pattern
- [x] Terminal dashboard (basic)
- [x] State snapshots and recovery

### In Progress
- [ ] Plugin system (base classes defined)
- [ ] Distributed execution (architecture complete)
- [ ] Metrics collection and export
- [ ] Enhanced CLI commands

### Planned
- [ ] Web dashboard
- [ ] REST API
- [ ] Kubernetes operator
- [ ] Pre-built connectors (S3, databases, etc.)

→ See [ROADMAP.md](docs/ROADMAP.md) for detailed plans.

---

## CLI Commands

```bash
# Run a pipeline
python -m pipeline_forge.cli.main run <pipeline.yaml>

# Run with dashboard
python -m pipeline_forge.cli.main run <pipeline.yaml> --dashboard

# Validate configuration
python -m pipeline_forge.cli.main validate <pipeline.yaml>

# Initialize new project
python -m pipeline_forge.cli.main init <project_name>

# Start standalone dashboard
python -m pipeline_forge.cli.main dashboard --port 8080
```

---

## Contributing

Contributions are welcome! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

```bash
# Clone the repository
git clone https://github.com/your-org/pipeline-forge.git
cd pipeline-forge

# Install dependencies
pip install -r requirements.txt

# Run tests (coming soon)
pytest
```

---

## License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.

---

## Acknowledgments

- Built with [Click](https://click.palletsprojects.com/) and [Rich](https://rich.readthedocs.io/)
- Inspired by Apache Airflow, Prefect, and Luigi
- Circuit breaker pattern from Michael Nygard's *Release It!*

---

<p align="center">
  <sub>Built with precision for data teams who value reliability.</sub>
</p>
