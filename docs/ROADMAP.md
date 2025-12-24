# Pipeline Forge Roadmap

This document outlines planned features and improvements for Pipeline Forge.

## Current Release: Alpha (v1.0.0-alpha)

### Available Now
- YAML pipeline definition and parsing
- Task dependency resolution with cycle detection
- Parallel task execution with configurable workers
- Retry with exponential backoff and jitter
- Circuit breaker pattern for fault tolerance
- State snapshots for corruption recovery
- Terminal dashboard (basic)
- CLI commands: `run`, `validate`, `init`, `dashboard`

---

## Planned Features

### Phase 1: Enhanced CLI (Next)
- [ ] `pipeline-forge plugins list` — List available plugins
- [ ] `pipeline-forge plugins install <name>` — Install plugins
- [ ] `pipeline-forge logs --task <name>` — View task logs
- [ ] `pipeline-forge analyze dependencies <file>` — Visualize dependency graph

### Phase 2: Observability
- [ ] `pipeline-forge health-check` — System health diagnostics
- [ ] `pipeline-forge metrics` — Export execution metrics
- [ ] `pipeline-forge profile` — CPU/memory profiling
- [ ] Enhanced terminal dashboard with progress bars

### Phase 3: Distributed Execution
- [ ] `pipeline-forge cluster status` — View cluster state
- [ ] `pipeline-forge node add/remove` — Manage worker nodes
- [ ] Work stealing scheduler (production-ready)
- [ ] Node health monitoring and failover

### Phase 4: Enterprise Features
- [ ] Web dashboard
- [ ] REST API for pipeline management
- [ ] Kubernetes operator
- [ ] Pre-built connectors (S3, PostgreSQL, Snowflake, etc.)
- [ ] RBAC and audit logging

---

## How to Contribute

See [CONTRIBUTING.md](../CONTRIBUTING.md) for guidelines on contributing to planned features.

## Feature Requests

Open an issue with the `enhancement` label to suggest new features.
