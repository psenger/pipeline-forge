# Getting Started with Pipeline Forge

Pipeline Forge is an intelligent CLI framework for building, orchestrating, and monitoring complex data processing pipelines. This guide will help you get up and running quickly.

## Installation

### Prerequisites

- Python 3.8 or higher
- pip package manager

### Install from PyPI

```bash
pip install pipeline-forge
```

### Install from Source

```bash
git clone https://github.com/your-org/pipeline-forge.git
cd pipeline-forge
pip install -e .
```

### Verify Installation

```bash
pipeline-forge --version
pipeline-forge --help
```

## Quick Start

### 1. Create Your First Pipeline

Create a file called `my_pipeline.yaml`:

```yaml
name: hello_world_pipeline
version: "1.0"

tasks:
  - name: say_hello
    command: "echo 'Hello, World!'"
    timeout: 30
    
  - name: say_goodbye
    command: "echo 'Goodbye, World!'"
    dependencies: ["say_hello"]
    timeout: 30

settings:
  log_level: INFO
  dashboard_enabled: true
```

### 2. Run Your Pipeline

```bash
pipeline-forge run my_pipeline.yaml
```

You should see output similar to:

```
┌─ Pipeline: hello_world_pipeline ────────────────────────┐
│ Status: Running                                         │
│ Progress: 1/2 tasks completed                           │
├─────────────────────────────────────────────────────────┤
│ ✓ say_hello           [████████████] 100% (0:00:01)    │
│ → say_goodbye         [████████    ] 80%  (0:00:01)    │
└─────────────────────────────────────────────────────────┘

Hello, World!
Goodbye, World!

Pipeline completed successfully in 2.3 seconds
```

## Core Concepts

### Tasks

Tasks are the building blocks of your pipeline. Each task represents a single unit of work:

```yaml
tasks:
  - name: unique_task_name
    command: "shell command to execute"
    timeout: 300  # seconds
    dependencies: ["other_task_name"]
    retry:
      max_attempts: 3
      backoff_factor: 1.5
    environment:
      MY_VAR: "value"
```

### Dependencies

Tasks can depend on other tasks. Pipeline Forge automatically resolves the execution order:

```yaml
tasks:
  - name: task_a
    command: "echo 'Task A'"
    
  - name: task_b
    command: "echo 'Task B'"
    dependencies: ["task_a"]
    
  - name: task_c
    command: "echo 'Task C'"
    dependencies: ["task_a", "task_b"]
```

### Settings

Global pipeline settings control execution behavior:

```yaml
settings:
  parallel_tasks: 4        # Max concurrent tasks
  log_level: INFO          # DEBUG, INFO, WARNING, ERROR
  dashboard_enabled: true  # Show real-time dashboard
  output_dir: "./outputs" # Directory for outputs
  timeout: 3600           # Global timeout in seconds
```

## Common Patterns

### Data Processing Pipeline

```yaml
name: data_processing
version: "1.0"

tasks:
  - name: extract
    command: "python scripts/extract.py"
    timeout: 600
    
  - name: transform
    command: "python scripts/transform.py"
    dependencies: ["extract"]
    timeout: 1200
    retry:
      max_attempts: 3
      backoff_factor: 2.0
    
  - name: load
    command: "python scripts/load.py"
    dependencies: ["transform"]
    timeout: 300

settings:
  parallel_tasks: 2
  log_level: INFO
```

### Machine Learning Pipeline

```yaml
name: ml_training
version: "1.0"

tasks:
  - name: prepare_data
    command: "python prepare_data.py"
    timeout: 900
    
  - name: train_model
    command: "python train.py --epochs 100"
    dependencies: ["prepare_data"]
    timeout: 3600
    environment:
      CUDA_VISIBLE_DEVICES: "0"
    
  - name: evaluate_model
    command: "python evaluate.py"
    dependencies: ["train_model"]
    timeout: 300
    
  - name: deploy_model
    command: "python deploy.py"
    dependencies: ["evaluate_model"]
    timeout: 600

settings:
  parallel_tasks: 1  # Sequential execution for ML
  log_level: DEBUG
```

## CLI Commands

### Run Pipeline

```bash
# Basic execution
pipeline-forge run pipeline.yaml

# With specific tasks
pipeline-forge run pipeline.yaml --tasks task1,task2

# Dry run (validate only)
pipeline-forge run pipeline.yaml --dry-run

# With custom log level
pipeline-forge run pipeline.yaml --log-level DEBUG
```

### Validate Configuration

```bash
# Validate YAML syntax and dependencies
pipeline-forge validate pipeline.yaml

# Detailed validation report
pipeline-forge validate pipeline.yaml --detailed
```

### List Available Plugins

```bash
pipeline-forge plugins list
```

### Show Pipeline Status

```bash
pipeline-forge status pipeline_name
```

## Error Handling

Pipeline Forge provides robust error handling:

### Retry Mechanisms

```yaml
tasks:
  - name: flaky_task
    command: "python flaky_script.py"
    retry:
      max_attempts: 5
      backoff_factor: 1.5
      max_delay: 300
      retry_exceptions: ["ConnectionError", "TimeoutError"]
```

### Circuit Breakers

Automatically prevent cascading failures:

```yaml
settings:
  circuit_breaker:
    failure_threshold: 3
    recovery_timeout: 60
```

## Performance Tips

1. **Optimize Task Parallelism**: Set `parallel_tasks` based on your system resources
2. **Use Appropriate Timeouts**: Prevent hanging tasks with reasonable timeouts
3. **Monitor Resource Usage**: Use the dashboard to identify bottlenecks
4. **Implement Proper Retry Logic**: Use exponential backoff for transient failures
5. **Consider Task Granularity**: Break large tasks into smaller, manageable pieces

## Next Steps

Now that you have the basics, explore these advanced features:

- [Plugin Development](plugins.md) - Create custom data transformations
- [Distributed Execution](distributed.md) - Scale across multiple nodes
- [Performance Monitoring](monitoring.md) - Profile and optimize pipelines
- [API Reference](api_reference.md) - Detailed documentation

## Getting Help

- Check the [documentation](https://pipeline-forge.readthedocs.io)
- Report issues on [GitHub](https://github.com/your-org/pipeline-forge/issues)
- Join our [community forum](https://forum.pipeline-forge.org)

## Example Projects

Explore complete example projects in the `examples/` directory:

- `examples/basic/` - Simple ETL pipeline
- `examples/ml/` - Machine learning workflow
- `examples/web_scraping/` - Data collection pipeline
- `examples/distributed/` - Multi-node processing
