# Pipeline Forge

An intelligent CLI framework for building, orchestrating, and monitoring complex data processing pipelines with real-time visualization.

## Features

- 📝 YAML-based pipeline definitions with dependency resolution
- 📊 Real-time terminal dashboard showing pipeline execution status
- 🔄 Automatic retry mechanisms with exponential backoff and circuit breakers
- 🔌 Plugin architecture for custom data transformations and connectors
- ⚡ Distributed execution across multiple nodes with work stealing
- 📈 Built-in profiling and performance analytics with bottleneck detection

## Installation

```bash
# Clone the repository
git clone https://github.com/yourusername/pipeline-forge.git
cd pipeline-forge

# Install dependencies
pip install -r requirements.txt

# Install in development mode
pip install -e .
```

## Quick Start

1. Create a pipeline definition:

```yaml
# example-pipeline.yaml
name: data-processing
steps:
  - name: extract
    type: file_reader
    config:
      path: "data/input.csv"
  - name: transform
    type: python_script
    depends_on: [extract]
    config:
      script: "transform.py"
  - name: load
    type: database_writer
    depends_on: [transform]
    config:
      connection: "postgresql://localhost/mydb"
```

2. Run the pipeline:

```bash
# Execute pipeline with monitoring dashboard
pipeline-forge run example-pipeline.yaml --dashboard

# Run in distributed mode
pipeline-forge run example-pipeline.yaml --nodes 4

# Validate pipeline definition
pipeline-forge validate example-pipeline.yaml
```

## Development

```bash
# Run tests
pytest tests/

# Install development dependencies
pip install -r requirements-dev.txt
```

## License

MIT License - see LICENSE file for details.