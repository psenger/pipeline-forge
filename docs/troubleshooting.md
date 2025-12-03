# Troubleshooting Guide

This guide helps diagnose and resolve common issues when using Pipeline Forge.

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
pipeline-forge validate pipeline.yaml

# Check dependency graph
pipeline-forge analyze dependencies pipeline.yaml

# Lint YAML syntax
pipeline-forge lint pipeline.yaml
```

#### Task Execution Failures

**Error:** `Task 'task_name' failed with exit code 1`

**Debugging steps:**
```bash
# Enable verbose logging
pipeline-forge run --log-level debug pipeline.yaml

# Run single task in isolation
pipeline-forge run --task task_name --isolate pipeline.yaml

# Check task logs
pipeline-forge logs --task task_name --last-run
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
# Test node connectivity
pipeline-forge node test-connection --host node_ip --port port

# Check node status
pipeline-forge cluster status

# View node logs
pipeline-forge node logs --node node_id
```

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
# List available plugins
pipeline-forge plugins list

# Install missing plugin
pipeline-forge plugins install plugin_name

# Verify plugin installation
pipeline-forge plugins verify plugin_name
```

#### Plugin Compatibility

**Error:** `Plugin version mismatch`

**Solutions:**
```bash
# Check plugin versions
pipeline-forge plugins versions

# Update plugin
pipeline-forge plugins update plugin_name

# Downgrade if necessary
pipeline-forge plugins install plugin_name==1.2.3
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
# Use simplified dashboard
pipeline-forge run --dashboard-mode simple pipeline.yaml

# Check terminal capabilities
pipeline-forge dashboard test-terminal

# Run with alternative port
pipeline-forge run --dashboard-port 8081 pipeline.yaml
```

#### Metrics Collection Issues

**Error:** `Failed to collect metrics`

**Debugging:**
```bash
# Test metrics collection
pipeline-forge metrics test

# Enable metrics debugging
pipeline-forge run --metrics-debug pipeline.yaml

# Check metrics storage
pipeline-forge metrics storage-info
```

## Diagnostic Tools

### Health Check

```bash
# Comprehensive system health check
pipeline-forge health-check

# Check specific components
pipeline-forge health-check --component dashboard
pipeline-forge health-check --component distributed
pipeline-forge health-check --component plugins
```

### Log Analysis

```bash
# View recent logs
pipeline-forge logs --recent 1h

# Filter by severity
pipeline-forge logs --level error --recent 24h

# Export logs for analysis
pipeline-forge logs export --format json --output debug.log
```

### Performance Analysis

```bash
# Generate performance report
pipeline-forge analyze performance --pipeline pipeline.yaml

# Identify bottlenecks
pipeline-forge analyze bottlenecks --last-run

# Resource utilization report
pipeline-forge analyze resources --duration 1h
```

## Configuration Debugging

### Validation

```bash
# Validate complete configuration
pipeline-forge validate --strict pipeline.yaml

# Check for common issues
pipeline-forge lint --check-all pipeline.yaml

# Dry run to test configuration
pipeline-forge run --dry-run pipeline.yaml
```

### Environment Issues

#### Python Environment

```bash
# Check Python version compatibility
python --version
pip list | grep pipeline-forge

# Verify dependencies
pipeline-forge deps check

# Reinstall if necessary
pip uninstall pipeline-forge
pip install pipeline-forge
```

#### System Resources

```bash
# Check available resources
pipeline-forge system info

# Monitor resource usage
pipeline-forge monitor resources --duration 5m
```

## Getting Help

### Verbose Output

Always run with verbose output when troubleshooting:

```bash
pipeline-forge run --verbose --log-level debug pipeline.yaml
```

### Debug Mode

```bash
# Enable debug mode
export PIPELINE_FORGE_DEBUG=1
pipeline-forge run pipeline.yaml

# Enable specific debug categories
export PIPELINE_FORGE_DEBUG_CATEGORIES="scheduler,executor,metrics"
```

### Collecting Debug Information

```bash
# Generate debug bundle
pipeline-forge debug bundle --output debug-info.tar.gz

# Include system information
pipeline-forge debug bundle --include-system --output debug-info.tar.gz
```

## Error Codes

| Exit Code | Description |
|-----------|-------------|
| 0 | Success |
| 1 | General error |
| 2 | Configuration error |
| 3 | Task execution error |
| 4 | Network/distributed error |
| 5 | Plugin error |
| 6 | Resource exhaustion |
| 7 | Permission error |
| 8 | Timeout error |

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