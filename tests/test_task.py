"""Tests for pipeline_forge.core.task module."""

import asyncio
import pytest

from pipeline_forge.core.task import Task, TaskStatus, TaskMetrics, TaskResult


class TestTaskStatus:
    """Tests for TaskStatus enum."""

    def test_all_statuses_exist(self):
        """TaskStatus should have all expected states."""
        assert TaskStatus.PENDING.value == "pending"
        assert TaskStatus.RUNNING.value == "running"
        assert TaskStatus.COMPLETED.value == "completed"
        assert TaskStatus.FAILED.value == "failed"
        assert TaskStatus.RETRYING.value == "retrying"
        assert TaskStatus.CANCELLED.value == "cancelled"
        assert TaskStatus.SKIPPED.value == "skipped"


class TestTaskMetrics:
    """Tests for TaskMetrics dataclass."""

    def test_default_values(self):
        """TaskMetrics should have None defaults."""
        metrics = TaskMetrics()

        assert metrics.start_time is None
        assert metrics.end_time is None
        assert metrics.duration is None
        assert metrics.retry_count == 0

    def test_execution_time_property(self):
        """execution_time should calculate duration."""
        metrics = TaskMetrics(start_time=100.0, end_time=105.5)

        assert metrics.execution_time == 5.5

    def test_execution_time_none_when_incomplete(self):
        """execution_time should be None when not complete."""
        metrics = TaskMetrics(start_time=100.0)

        assert metrics.execution_time is None


class TestTaskResult:
    """Tests for TaskResult dataclass."""

    def test_success_result(self):
        """TaskResult for success should have data."""
        result = TaskResult(success=True, data={"key": "value"})

        assert result.success is True
        assert result.data == {"key": "value"}
        assert result.error is None

    def test_failure_result(self):
        """TaskResult for failure should have error."""
        error = ValueError("something went wrong")
        result = TaskResult(success=False, error=error)

        assert result.success is False
        assert result.error is error


class TestTask:
    """Tests for Task class."""

    def test_task_creation(self):
        """Task should be created with correct initial state."""
        def my_func():
            return "result"

        task = Task(name="test_task", func=my_func)

        assert task.name == "test_task"
        assert task.func == my_func
        assert task.status == TaskStatus.PENDING
        assert task.dependencies == []

    def test_task_with_dependencies(self):
        """Task should store dependencies."""
        task = Task(
            name="dependent_task",
            func=lambda: None,
            dependencies=["task_a", "task_b"]
        )

        assert task.dependencies == ["task_a", "task_b"]

    def test_task_with_config(self):
        """Task should store config."""
        config = {"timeout": 300, "retries": 3}
        task = Task(name="configured_task", func=lambda: None, config=config)

        assert task.config == config

    def test_task_with_priority(self):
        """Task should store priority."""
        task = Task(name="priority_task", func=lambda: None, priority=10)

        assert task.priority == 10

    def test_is_ready_when_pending(self):
        """Task should be ready when PENDING."""
        task = Task(name="test", func=lambda: None)

        assert task.is_ready is True

    def test_is_finished_when_completed(self):
        """is_finished should be True when COMPLETED."""
        task = Task(name="test", func=lambda: None)
        task._status = TaskStatus.COMPLETED

        assert task.is_finished is True

    def test_is_finished_when_failed(self):
        """is_finished should be True when FAILED."""
        task = Task(name="test", func=lambda: None)
        task._status = TaskStatus.FAILED

        assert task.is_finished is True

    def test_is_finished_when_cancelled(self):
        """is_finished should be True when CANCELLED."""
        task = Task(name="test", func=lambda: None)
        task._status = TaskStatus.CANCELLED

        assert task.is_finished is True

    def test_is_finished_when_running(self):
        """is_finished should be False when RUNNING."""
        task = Task(name="test", func=lambda: None)
        task._status = TaskStatus.RUNNING

        assert task.is_finished is False

    @pytest.mark.asyncio
    async def test_execute_sync_function(self):
        """Task should execute sync functions."""
        def sync_func():
            return "sync result"

        task = Task(name="sync_task", func=sync_func)
        result = await task.execute()

        assert result.success is True
        assert result.data == "sync result"
        assert task.status == TaskStatus.COMPLETED

    @pytest.mark.asyncio
    async def test_execute_async_function(self):
        """Task should execute async functions."""
        async def async_func():
            return "async result"

        task = Task(name="async_task", func=async_func)
        result = await task.execute()

        assert result.success is True
        assert result.data == "async result"
        assert task.status == TaskStatus.COMPLETED

    @pytest.mark.asyncio
    async def test_execute_with_config_kwargs(self):
        """Task should pass config as kwargs to function."""
        def func_with_args(value, multiplier=1):
            return value * multiplier

        task = Task(
            name="args_task",
            func=func_with_args,
            config={"value": 5, "multiplier": 3}
        )
        result = await task.execute()

        assert result.success is True
        assert result.data == 15

    @pytest.mark.asyncio
    async def test_execute_failure(self):
        """Task should handle function failures."""
        def failing_func():
            raise ValueError("intentional error")

        task = Task(name="failing_task", func=failing_func)
        result = await task.execute()

        assert result.success is False
        assert isinstance(result.error, ValueError)
        assert task.status == TaskStatus.FAILED

    @pytest.mark.asyncio
    async def test_execute_with_timeout(self):
        """Task should timeout slow functions."""
        async def slow_func():
            await asyncio.sleep(10)
            return "too slow"

        task = Task(name="slow_task", func=slow_func, timeout=0.1)
        result = await task.execute()

        assert result.success is False
        assert isinstance(result.error, TimeoutError)
        assert task.status == TaskStatus.FAILED

    @pytest.mark.asyncio
    async def test_execute_records_metrics(self):
        """Task execution should record metrics."""
        async def quick_func():
            await asyncio.sleep(0.1)
            return "done"

        task = Task(name="metrics_task", func=quick_func)
        result = await task.execute()

        assert task.metrics.start_time is not None
        assert task.metrics.end_time is not None
        assert task.metrics.duration is not None
        assert task.metrics.duration >= 0.1

    @pytest.mark.asyncio
    async def test_cannot_execute_twice(self):
        """Task should not execute if already started."""
        call_count = 0

        def counting_func():
            nonlocal call_count
            call_count += 1
            return call_count

        task = Task(name="once_task", func=counting_func)

        # First execution
        await task.execute()
        assert call_count == 1

        # Second execution should return cached result
        result = await task.execute()
        assert call_count == 1
        assert result.success is True

    @pytest.mark.asyncio
    async def test_retry(self):
        """Task should support retry after failure."""
        call_count = 0

        def eventual_success():
            nonlocal call_count
            call_count += 1
            if call_count < 2:
                raise ValueError("not yet")
            return "success"

        task = Task(
            name="retry_task",
            func=eventual_success,
            retry_config={"max_retries": 3}
        )

        # First execution fails
        result1 = await task.execute()
        assert result1.success is False
        assert task.status == TaskStatus.FAILED

        # Retry
        can_retry = await task.retry()
        assert can_retry is True
        assert task.status == TaskStatus.PENDING

        # Second execution succeeds
        result2 = await task.execute()
        assert result2.success is True
        assert task.metrics.retry_count == 1

    @pytest.mark.asyncio
    async def test_retry_limit(self):
        """Task should not retry beyond max_retries."""
        task = Task(
            name="limited_retry",
            func=lambda: None,
            retry_config={"max_retries": 2}
        )

        # Simulate failed state with max retries
        task._status = TaskStatus.FAILED
        task._metrics.retry_count = 2

        can_retry = await task.retry()

        assert can_retry is False

    @pytest.mark.asyncio
    async def test_cancel(self):
        """Task should support cancellation."""
        task = Task(name="cancel_task", func=lambda: None)
        task._status = TaskStatus.RUNNING

        await task.cancel()

        assert task._cancelled is True

    @pytest.mark.asyncio
    async def test_wait_for_completion(self):
        """Task should support waiting for completion."""
        async def slow_func():
            await asyncio.sleep(0.1)
            return "done"

        task = Task(name="wait_task", func=slow_func)

        # Start execution in background
        asyncio.create_task(task.execute())

        # Wait for completion
        completed = await task.wait_for_completion(timeout=1.0)

        assert completed is True
        assert task.is_finished is True

    @pytest.mark.asyncio
    async def test_wait_for_completion_timeout(self):
        """wait_for_completion should timeout if task takes too long."""
        async def very_slow_func():
            await asyncio.sleep(10)
            return "too slow"

        task = Task(name="timeout_wait", func=very_slow_func)

        # Start execution in background
        exec_task = asyncio.create_task(task.execute())

        # Wait should timeout
        completed = await task.wait_for_completion(timeout=0.1)

        assert completed is False

        # Clean up
        exec_task.cancel()
        try:
            await exec_task
        except asyncio.CancelledError:
            pass

    def test_str_representation(self):
        """Task should have readable string representation."""
        task = Task(
            name="str_task",
            func=lambda: None,
            dependencies=["dep1", "dep2"]
        )

        str_repr = str(task)

        assert "str_task" in str_repr
        assert "pending" in str_repr
        assert "dep1" in str_repr

    def test_repr(self):
        """Task repr should match str."""
        task = Task(name="repr_task", func=lambda: None)

        assert repr(task) == str(task)
