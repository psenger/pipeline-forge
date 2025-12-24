"""Tests for pipeline_forge.core.executor module."""

import asyncio
import pytest
from unittest.mock import MagicMock, AsyncMock, patch

from pipeline_forge.core.executor import (
    Executor,
    ExecutionContext,
    ExecutionError,
)
from pipeline_forge.core.task import Task, TaskState


class TestExecutionContext:
    """Tests for ExecutionContext dataclass."""

    def test_context_creation(self):
        """ExecutionContext should store all fields."""
        context = ExecutionContext(
            task_id="task_123",
            attempt=1,
            start_time=1000.0,
            environment={"KEY": "value"},
            working_directory="/tmp",
            timeout=300
        )

        assert context.task_id == "task_123"
        assert context.attempt == 1
        assert context.start_time == 1000.0
        assert context.environment == {"KEY": "value"}
        assert context.working_directory == "/tmp"
        assert context.timeout == 300

    def test_context_defaults(self):
        """ExecutionContext should have sensible defaults."""
        context = ExecutionContext(
            task_id="task_123",
            attempt=1,
            start_time=1000.0,
            environment={}
        )

        assert context.working_directory is None
        assert context.timeout is None


class TestExecutionError:
    """Tests for ExecutionError exception."""

    def test_execution_error_creation(self):
        """ExecutionError should store task name and exit code."""
        error = ExecutionError("Task failed", "my_task", exit_code=1)

        assert str(error) == "Task failed"
        assert error.task_name == "my_task"
        assert error.exit_code == 1

    def test_execution_error_without_exit_code(self):
        """ExecutionError should work without exit code."""
        error = ExecutionError("Task failed", "my_task")

        assert error.exit_code is None


class TestExecutor:
    """Tests for Executor class."""

    def test_executor_creation(self):
        """Executor should be created with default settings."""
        executor = Executor()

        assert executor.max_concurrent_tasks == 4

    def test_executor_custom_concurrency(self):
        """Executor should accept custom concurrency limit."""
        executor = Executor(max_concurrent_tasks=8)

        assert executor.max_concurrent_tasks == 8

    def test_executor_has_circuit_breaker(self):
        """Executor should have circuit breaker."""
        executor = Executor()

        assert executor.circuit_breaker is not None

    def test_executor_has_retry_handler(self):
        """Executor should have retry handler."""
        executor = Executor()

        assert executor.retry_handler is not None

    @pytest.mark.asyncio
    async def test_validate_task_state_valid(self):
        """_validate_task_state should return True for valid task."""
        executor = Executor()
        task = MagicMock()
        task.name = "valid_task"
        task.command = "echo hello"
        task.config = {"plugin": None}

        result = await executor._validate_task_state(task)

        assert result is True

    @pytest.mark.asyncio
    async def test_validate_task_state_no_command(self):
        """_validate_task_state should return False for task without command."""
        executor = Executor()
        task = MagicMock()
        task.name = "invalid_task"
        task.command = ""
        task.config = {"plugin": None}

        result = await executor._validate_task_state(task)

        assert result is False

    @pytest.mark.asyncio
    async def test_validate_task_state_already_running(self):
        """_validate_task_state should return False for already running task."""
        executor = Executor()
        task = MagicMock()
        task.name = "running_task"
        task.command = "echo hello"
        task.config = {}

        # Simulate task already running
        executor.active_executions["running_task"] = MagicMock()

        result = await executor._validate_task_state(task)

        assert result is False

    def test_create_execution_context(self):
        """_create_execution_context should create context with tracking."""
        executor = Executor()
        task = MagicMock()
        task.name = "test_task"
        task.config = {
            "environment": {"MY_VAR": "value"},
            "working_directory": "/tmp",
            "timeout": 60
        }

        context = executor._create_execution_context(task, attempt=2)

        assert context.attempt == 2
        assert context.environment == {"MY_VAR": "value"}
        assert context.working_directory == "/tmp"
        assert context.timeout == 60

    def test_create_execution_context_tracks_history(self):
        """_create_execution_context should track execution history."""
        executor = Executor()
        task = MagicMock()
        task.name = "history_task"
        task.config = {}

        executor._create_execution_context(task)
        executor._create_execution_context(task)

        assert len(executor.execution_history["history_task"]) == 2

    def test_create_execution_context_limits_history(self):
        """_create_execution_context should limit history size."""
        executor = Executor()
        executor.max_history_per_task = 3
        task = MagicMock()
        task.name = "limited_task"
        task.config = {}

        for _ in range(10):
            executor._create_execution_context(task)

        assert len(executor.execution_history["limited_task"]) == 3

    @pytest.mark.asyncio
    async def test_execute_task_success(self):
        """execute_task should return True for successful task."""
        executor = Executor()

        task = MagicMock()
        task.name = "success_task"
        task.command = "echo success"
        task.config = {"timeout": 5}
        task.state = None

        # Mock the retry handler to succeed
        executor.retry_handler.execute_with_retry = AsyncMock(return_value=True)

        result = await executor.execute_task(task)

        assert result is True
        assert task.state == TaskState.COMPLETED

    @pytest.mark.asyncio
    async def test_execute_task_failure(self):
        """execute_task should return False for failed task."""
        executor = Executor()

        task = MagicMock()
        task.name = "fail_task"
        task.command = "exit 1"
        task.config = {}
        task.state = None

        # Mock retry handler to fail
        executor.retry_handler.execute_with_retry = AsyncMock(return_value=False)

        result = await executor.execute_task(task)

        assert result is False
        assert task.state == TaskState.FAILED

    @pytest.mark.asyncio
    async def test_execute_task_circuit_breaker_open(self):
        """execute_task should fail when circuit breaker is open."""
        executor = Executor()

        task = MagicMock()
        task.name = "blocked_task"
        task.command = "echo hello"
        task.config = {}

        # Open the circuit breaker
        executor.circuit_breaker.state = MagicMock()
        executor.circuit_breaker.can_execute = MagicMock(return_value=False)

        result = await executor.execute_task(task)

        assert result is False

    @pytest.mark.asyncio
    async def test_cleanup_execution(self):
        """_cleanup_execution should remove from active executions."""
        executor = Executor()

        task = MagicMock()
        task.name = "cleanup_task"

        context = ExecutionContext(
            task_id="cleanup_task_123",
            attempt=1,
            start_time=1000.0,
            environment={}
        )

        executor.active_executions["cleanup_task"] = context
        executor.execution_history["cleanup_task"] = [{"context_id": "cleanup_task_123"}]

        await executor._cleanup_execution(task, context, success=True)

        assert "cleanup_task" not in executor.active_executions

    def test_get_execution_stats(self):
        """get_execution_stats should return statistics."""
        executor = Executor()

        # Add some history
        executor.execution_history["task1"] = [
            {"success": True},
            {"success": True},
            {"success": False}
        ]
        executor.execution_history["task2"] = [
            {"success": True}
        ]

        stats = executor.get_execution_stats()

        assert stats["total_executions"] == 4
        assert stats["successful_executions"] == 3
        assert stats["max_concurrent_tasks"] == 4

    def test_get_execution_stats_empty(self):
        """get_execution_stats should handle empty history."""
        executor = Executor()

        stats = executor.get_execution_stats()

        assert stats["total_executions"] == 0
        assert stats["failure_rate"] == 0

    @pytest.mark.asyncio
    async def test_semaphore_limits_concurrency(self):
        """Semaphore should limit concurrent executions."""
        executor = Executor(max_concurrent_tasks=2)

        active_count = 0
        max_active = 0

        async def track_concurrency(task):
            nonlocal active_count, max_active
            async with executor.semaphore:
                active_count += 1
                max_active = max(max_active, active_count)
                await asyncio.sleep(0.1)
                active_count -= 1

        tasks = [asyncio.create_task(track_concurrency(None)) for _ in range(5)]
        await asyncio.gather(*tasks)

        assert max_active <= 2
