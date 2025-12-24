# Troubleshooting Guide

This guide helps diagnose and resolve common issues when using Pipeline Forge.

> **Note:** Some commands shown below are planned for future releases. Commands marked with `[PLANNED]` are not yet available. See [ROADMAP.md](ROADMAP.md) for release timeline.

## Common Issues

### Pipeline Execution Issues

#### Pipeline Fails to Start

**Error:** `Pipeline configuration invalid`

**Causes:**
- Invalid YAML syntax
- Missing required fields
- Circular dependencies

**Solutions:**
```bash
# Validate pipeline configuration
python -m pipeline_forge.cli.main validate pipeline.yaml

# [PLANNED] Check dependency graph
# pipeline-forge analyze dependencies pipeline.yaml

# [PLANNED] Lint YAML syntax
# pipeline-forge lint pipeline.yaml
```

#### Task Execution Failures

**Error:** `Task 'task_name' failed with exit code 1`

**Debugging steps:**
```bash
# Enable verbose logging
python -m pipeline_forge.cli.main run pipeline.yaml --log-level DEBUG

# [PLANNED] Run single task in isolation
# pipeline-forge run --task task_name --isolate pipeline.yaml

# [PLANNED] Check task logs
# pipeline-forge logs --task task_name --last-run
```

#### Memory Issues

**Error:** `OutOfMemoryError` or `MemoryError`

**Symptoms:**
- Pipeline crashes unexpectedly
- Tasks take unusually long to complete
- System becomes unresponsive

**Solutions:**
```yaml
# Reduce batch sizes
tasks:
  - name: memory_intensive_task
    config:
      batch_size: 100  # Reduce from default 1000
      memory_limit: "1GB"

# Enable memory monitoring
global_config:
  monitoring:
    memory_threshold: 0.8  # Alert at 80% usage
    gc_frequency: "aggressive"
```

### Distributed Execution Issues

#### Node Connection Failures

**Error:** `Failed to connect to node 'node_ip:port'`

**Debugging:**
```bash
# [PLANNED] Test node connectivity
# pipeline-forge node test-connection --host node_ip --port port

# [PLANNED] Check node status
# pipeline-forge cluster status

# [PLANNED] View node logs
# pipeline-forge node logs --node node_id
```

> **Note:** Distributed execution is in Alpha. These CLI commands are planned for a future release.

**Common fixes:**
- Verify network connectivity
- Check firewall settings
- Ensure nodes are running compatible versions
- Validate authentication credentials

#### Work Stealing Issues

**Error:** `Work queue imbalance detected`

**Symptoms:**
- Some nodes idle while others overloaded
- Poor overall performance
- Tasks timing out

**Solutions:**
```yaml
distributed:
  work_stealing:
    threshold: 0.7  # Steal when queue is 70% full
    batch_size: 10  # Steal in batches of 10
    retry_interval: 5000  # ms
```

### Plugin Issues

#### Plugin Not Found

**Error:** `Plugin 'plugin_name' not found`

**Solutions:**
```bash
# [PLANNED] List available plugins
# pipeline-forge plugins list

# [PLANNED] Install missing plugin
# pipeline-forge plugins install plugin_name

# [PLANNED] Verify plugin installation
# pipeline-forge plugins verify plugin_name
```

> **Note:** Plugin CLI commands are planned. Currently, plugins are registered programmatically via Python API.

#### Plugin Compatibility

**Error:** `Plugin version mismatch`

**Solutions:**
```bash
# [PLANNED] Check plugin versions
# pipeline-forge plugins versions

# [PLANNED] Update plugin
# pipeline-forge plugins update plugin_name

# [PLANNED] Downgrade if necessary
# pipeline-forge plugins install plugin_name==1.2.3
```

### Dashboard and Monitoring Issues

#### Dashboard Not Loading

**Error:** `Dashboard failed to initialize`

**Common causes:**
- Terminal doesn't support required features
- Insufficient permissions
- Port conflicts

**Solutions:**
```bash
# Run with dashboard enabled
python -m pipeline_forge.cli.main run pipeline.yaml --dashboard

# Start standalone dashboard on different port
python -m pipeline_forge.cli.main dashboard --port 8081

# [PLANNED] Check terminal capabilities
# pipeline-forge dashboard test-terminal
```

#### Metrics Collection Issues

**Error:** `Failed to collect metrics`

**Debugging:**
```bash
# [PLANNED] Test metrics collection
# pipeline-forge metrics test

# [PLANNED] Enable metrics debugging
# pipeline-forge run --metrics-debug pipeline.yaml

# [PLANNED] Check metrics storage
# pipeline-forge metrics storage-info
```

> **Note:** Advanced metrics CLI is planned. Currently, metrics are collected internally and displayed on the dashboard.

## Diagnostic Tools

> **Note:** Most diagnostic CLI commands are planned for future releases. See [ROADMAP.md](ROADMAP.md).

### Health Check [PLANNED]

```bash
# [PLANNED] Comprehensive system health check
# pipeline-forge health-check

# [PLANNED] Check specific components
# pipeline-forge health-check --component dashboard
# pipeline-forge health-check --component distributed
# pipeline-forge health-check --component plugins
```

### Log Analysis [PLANNED]

```bash
# [PLANNED] View recent logs
# pipeline-forge logs --recent 1h

# [PLANNED] Filter by severity
# pipeline-forge logs --level error --recent 24h

# [PLANNED] Export logs for analysis
# pipeline-forge logs export --format json --output debug.log
```

**Current workaround:** Use Python logging with `--log-level DEBUG`:
```bash
python -m pipeline_forge.cli.main run pipeline.yaml --log-level DEBUG 2>&1 | tee debug.log
```

### Performance Analysis [PLANNED]

```bash
# [PLANNED] Generate performance report
# pipeline-forge analyze performance --pipeline pipeline.yaml

# [PLANNED] Identify bottlenecks
# pipeline-forge analyze bottlenecks --last-run

# [PLANNED] Resource utilization report
# pipeline-forge analyze resources --duration 1h
```

## Configuration Debugging

### Validation

```bash
# Validate complete configuration
python -m pipeline_forge.cli.main validate pipeline.yaml

# [PLANNED] Check for common issues
# pipeline-forge lint --check-all pipeline.yaml

# [PLANNED] Dry run to test configuration
# pipeline-forge run --dry-run pipeline.yaml
```

### Environment Issues

#### Python Environment

```bash
# Check Python version compatibility
python --version

# Check installed dependencies
pip list | grep -E "(click|pyyaml|rich|psutil|jsonschema)"

# Reinstall dependencies if necessary
pip install -r requirements.txt
```

#### System Resources

```bash
# [PLANNED] Check available resources
# pipeline-forge system info

# [PLANNED] Monitor resource usage
# pipeline-forge monitor resources --duration 5m
```

## Getting Help

### Verbose Output

Always run with verbose output when troubleshooting:

```bash
python -m pipeline_forge.cli.main run pipeline.yaml --log-level DEBUG
```

### Debug Mode

```bash
# Enable debug logging
python -m pipeline_forge.cli.main run pipeline.yaml --log-level DEBUG 2>&1 | tee debug.log
```

### Collecting Debug Information [PLANNED]

```bash
# [PLANNED] Generate debug bundle
# pipeline-forge debug bundle --output debug-info.tar.gz

# [PLANNED] Include system information
# pipeline-forge debug bundle --include-system --output debug-info.tar.gz
```

**Current workaround:** Collect logs manually and include Python/system version:
```bash
python --version > debug-info.txt
pip freeze >> debug-info.txt
python -m pipeline_forge.cli.main run pipeline.yaml --log-level DEBUG 2>&1 >> debug-info.txt
```

## Error Codes

| Exit Code | Description               |
|-----------|---------------------------|
| 0         | Success                   |
| 1         | General error             |
| 2         | Configuration error       |
| 3         | Task execution error      |
| 4         | Network/distributed error |
| 5         | Plugin error              |
| 6         | Resource exhaustion       |
| 7         | Permission error          |
| 8         | Timeout error             |

## FAQ

### Q: Pipeline runs slowly on multiple nodes
**A:** Check network latency between nodes, ensure proper work distribution, and verify data locality settings.

### Q: Tasks randomly fail with timeout errors
**A:** Increase task timeout values, check system resources, and verify network stability.

### Q: Memory usage keeps growing during execution
**A:** Check for memory leaks in custom plugins, reduce batch sizes, and enable aggressive garbage collection.

### Q: Dashboard shows incorrect metrics
**A:** Restart the metrics collector, check system clock synchronization, and verify dashboard configuration.

### Q: Plugin installation fails
**A:** Check network connectivity, verify plugin repository access, and ensure sufficient disk space.

For additional support, check the [GitHub Issues](https://github.com/pipeline-forge/pipeline-forge/issues) or contact the community.