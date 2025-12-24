"""Shared pytest fixtures for Pipeline Forge tests."""

import asyncio
import tempfile
from pathlib import Path
from typing import Any, Dict

import pytest
import yaml


@pytest.fixture
def event_loop():
    """Create event loop for async tests."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture
def temp_dir():
    """Create a temporary directory for test files."""
    with tempfile.TemporaryDirectory() as tmpdir:
        yield Path(tmpdir)


@pytest.fixture
def sample_pipeline_config() -> Dict[str, Any]:
    """Return a sample pipeline configuration."""
    return {
        "name": "test_pipeline",
        "version": "1.0",
        "tasks": [
            {
                "name": "task_a",
                "command": "echo 'Task A'",
                "timeout": 30,
            },
            {
                "name": "task_b",
                "command": "echo 'Task B'",
                "dependencies": ["task_a"],
                "timeout": 30,
            },
            {
                "name": "task_c",
                "command": "echo 'Task C'",
                "dependencies": ["task_a", "task_b"],
                "timeout": 30,
            },
        ],
        "settings": {
            "parallel_tasks": 2,
            "log_level": "INFO",
        },
    }


@pytest.fixture
def sample_pipeline_yaml(temp_dir, sample_pipeline_config) -> Path:
    """Create a sample pipeline YAML file."""
    pipeline_file = temp_dir / "pipeline.yaml"
    with pipeline_file.open("w") as f:
        yaml.dump(sample_pipeline_config, f)
    return pipeline_file


@pytest.fixture
def sample_config_yaml(temp_dir) -> Path:
    """Create a sample config YAML file."""
    config = {
        "max_workers": 4,
        "retry_attempts": 3,
        "log_level": "DEBUG",
    }
    config_file = temp_dir / "config.yaml"
    with config_file.open("w") as f:
        yaml.dump(config, f)
    return config_file


@pytest.fixture
def circular_dependency_config() -> Dict[str, Any]:
    """Return a pipeline config with circular dependencies."""
    return {
        "name": "circular_pipeline",
        "version": "1.0",
        "tasks": [
            {
                "name": "task_a",
                "command": "echo 'A'",
                "dependencies": ["task_c"],
            },
            {
                "name": "task_b",
                "command": "echo 'B'",
                "dependencies": ["task_a"],
            },
            {
                "name": "task_c",
                "command": "echo 'C'",
                "dependencies": ["task_b"],
            },
        ],
    }


@pytest.fixture
def simple_task_config() -> Dict[str, Any]:
    """Return a simple task configuration."""
    return {
        "name": "simple_task",
        "command": "echo 'Hello'",
        "timeout": 60,
        "dependencies": [],
        "retry": {
            "max_attempts": 3,
            "backoff_factor": 1.5,
        },
        "environment": {
            "TEST_VAR": "test_value",
        },
    }


@pytest.fixture
def failing_task_config() -> Dict[str, Any]:
    """Return a task configuration that will fail."""
    return {
        "name": "failing_task",
        "command": "exit 1",
        "timeout": 10,
        "dependencies": [],
    }


@pytest.fixture
def slow_task_config() -> Dict[str, Any]:
    """Return a task configuration that takes time."""
    return {
        "name": "slow_task",
        "command": "sleep 2",
        "timeout": 5,
        "dependencies": [],
    }


@pytest.fixture
def timeout_task_config() -> Dict[str, Any]:
    """Return a task that will timeout."""
    return {
        "name": "timeout_task",
        "command": "sleep 10",
        "timeout": 1,
        "dependencies": [],
    }


def async_test(coro):
    """Decorator for running async tests."""
    def wrapper(*args, **kwargs):
        loop = asyncio.new_event_loop()
        try:
            return loop.run_until_complete(coro(*args, **kwargs))
        finally:
            loop.close()
    return wrapper
