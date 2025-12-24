# Getting Started with Pipeline Forge

Pipeline Forge is a CLI framework for building, orchestrating, and monitoring data processing pipelines. This guide will get you running your first pipeline in under 5 minutes.

## Prerequisites

- **Python 3.8+** — [Download Python](https://www.python.org/downloads/)
- **pip** — Included with Python 3.4+

Verify your Python version:
```bash
python --version
# Should output: Python 3.8.x or higher
```

---

## Installation

### From Source (Current Method)

```bash
# Clone the repository
git clone https://github.com/your-org/pipeline-forge.git
cd pipeline-forge

# Install dependencies
pip install -r requirements.txt
```

### Verify Installation

```bash
python -m pipeline_forge.cli.main --version
# Should output: pipeline-forge 1.0.0

python -m pipeline_forge.cli.main --help
# Should display available commands
```

---

## Quick Start: Your First Pipeline

### Step 1: Create a Pipeline File

Create `my_pipeline.yaml`:

```yaml
name: hello_pipeline
version: "1.0"

tasks:
  - name: greet
    command: "echo 'Hello from Pipeline Forge!'"
    timeout: 30

  - name: farewell
    command: "echo 'Goodbye!'"
    dependencies: ["greet"]
    timeout: 30

settings:
  parallel_tasks: 1
  log_level: INFO
```

### Step 2: Validate the Pipeline

```bash
python -m pipeline_forge.cli.main validate my_pipeline.yaml
```

Expected output:
```
Pipeline validation successful
```

### Step 3: Run the Pipeline

```bash
python -m pipeline_forge.cli.main run my_pipeline.yaml
```

Expected output:
```
2024-01-01 12:00:00 - pipeline.hello_pipeline - INFO - Starting pipeline execution: hello_pipeline
2024-01-01 12:00:00 - pipeline.hello_pipeline - INFO - Executing task: greet
Hello from Pipeline Forge!
2024-01-01 12:00:01 - pipeline.hello_pipeline - INFO - Task completed: greet
2024-01-01 12:00:01 - pipeline.hello_pipeline - INFO - Executing task: farewell
Goodbye!
2024-01-01 12:00:02 - pipeline.hello_pipeline - INFO - Task completed: farewell
2024-01-01 12:00:02 - pipeline.hello_pipeline - INFO - Pipeline execution completed: hello_pipeline
```

### Step 4: Run with Dashboard (Optional)

```bash
python -m pipeline_forge.cli.main run my_pipeline.yaml --dashboard
```

This displays a real-time terminal dashboard showing task progress:

![Dashboard Demo](assets/dashboard-screenshot.gif)

---

## CLI Commands Reference

| Command     | Description                | Example                                                    |
|-------------|----------------------------|------------------------------------------------------------|
| `run`       | Execute a pipeline         | `python -m pipeline_forge.cli.main run pipeline.yaml`      |
| `validate`  | Validate pipeline config   | `python -m pipeline_forge.cli.main validate pipeline.yaml` |
| `init`      | Create new project         | `python -m pipeline_forge.cli.main init my_project`        |
| `dashboard` | Start standalone dashboard | `python -m pipeline_forge.cli.main dashboard --port 8080`  |

### Common Options

```bash
# Set log level
python -m pipeline_forge.cli.main run pipeline.yaml --log-level DEBUG

# Run with dashboard
python -m pipeline_forge.cli.main run pipeline.yaml --dashboard

# Enable distributed mode (Alpha)
python -m pipeline_forge.cli.main run pipeline.yaml --distributed
```

---

## Pipeline Configuration

### Task Definition

```yaml
tasks:
  - name: task_name          # Required: unique identifier
    command: "shell command" # Required: command to execute
    timeout: 300             # Optional: timeout in seconds (default: 300)
    dependencies: []         # Optional: list of task names this depends on
    retry:                   # Optional: retry configuration
      max_attempts: 3
      backoff_factor: 1.5
    environment:             # Optional: environment variables
      MY_VAR: "value"
```

### Settings

```yaml
settings:
  parallel_tasks: 4          # Max concurrent tasks (default: 4)
  log_level: INFO            # DEBUG, INFO, WARNING, ERROR
  dashboard_enabled: true    # Show dashboard during run
```

---

## Example: ETL Pipeline

A practical data processing pipeline:

```yaml
name: customer_etl
version: "1.0"

tasks:
  - name: extract_customers
    command: "python scripts/extract.py --source customers.csv"
    timeout: 120

  - name: extract_orders
    command: "python scripts/extract.py --source orders.csv"
    timeout: 120

  - name: transform
    command: "python scripts/transform.py"
    dependencies: ["extract_customers", "extract_orders"]
    timeout: 300
    retry:
      max_attempts: 3
      backoff_factor: 2.0

  - name: load
    command: "python scripts/load.py --target warehouse"
    dependencies: ["transform"]
    timeout: 180

  - name: notify
    command: "python scripts/notify.py --channel slack"
    dependencies: ["load"]
    timeout: 60

settings:
  parallel_tasks: 2  # extract_customers and extract_orders run in parallel
  log_level: INFO
```

**Execution order:**
1. `extract_customers` and `extract_orders` run in parallel
2. `transform` runs after both extracts complete
3. `load` runs after transform
4. `notify` runs after load

---

## Troubleshooting

### Pipeline Fails to Start

**Error:** `Pipeline configuration invalid`

**Solution:**
```bash
# Validate configuration
python -m pipeline_forge.cli.main validate pipeline.yaml
```

Check for:
- Valid YAML syntax
- Required fields (`name`, `version`, `tasks`)
- No circular dependencies

### Task Fails

**Error:** `Task 'task_name' failed with exit code 1`

**Solutions:**
1. Check the command works standalone:
   ```bash
   # Test the command directly
   echo 'Hello'  # or whatever command is failing
   ```

2. Enable debug logging:
   ```bash
   python -m pipeline_forge.cli.main run pipeline.yaml --log-level DEBUG
   ```

3. Increase timeout if task is slow:
   ```yaml
   tasks:
     - name: slow_task
       command: "..."
       timeout: 600  # Increase from default
   ```

### Dashboard Not Showing

**Cause:** Terminal may not support Rich library features.

**Solution:** Run without dashboard and check logs:
```bash
python -m pipeline_forge.cli.main run pipeline.yaml --log-level INFO
```

---

## Next Steps

- [Architecture Overview](architecture.md) — Understand system design
- [API Reference](api_reference.md) — Python API documentation
- [Examples](examples/) — More pipeline patterns
- [Performance Tuning](performance_tuning.md) — Optimization guide
- [Troubleshooting](troubleshooting.md) — Common issues

---

## Getting Help

- Check [Troubleshooting Guide](troubleshooting.md)
- Open an issue on [GitHub](https://github.com/your-org/pipeline-forge/issues)
