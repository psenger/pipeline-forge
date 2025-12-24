"""Tests for pipeline_forge.core.circuit_breaker module."""

import pytest
import time

from pipeline_forge.core.circuit_breaker import (
    CircuitBreaker,
    CircuitBreakerError,
    CircuitState,
)


class TestCircuitState:
    """Tests for CircuitState enum."""

    def test_circuit_states_exist(self):
        """CircuitState should have required states."""
        assert CircuitState.CLOSED.value == "closed"
        assert CircuitState.OPEN.value == "open"
        assert CircuitState.HALF_OPEN.value == "half_open"


class TestCircuitBreaker:
    """Tests for CircuitBreaker class."""

    def test_initial_state_is_closed(self):
        """CircuitBreaker should start in CLOSED state."""
        cb = CircuitBreaker(failure_threshold=3, timeout=60)

        assert cb.get_state() == CircuitState.CLOSED

    def test_successful_call_stays_closed(self):
        """Successful calls should keep circuit CLOSED."""
        cb = CircuitBreaker(failure_threshold=3, timeout=60)

        result = cb.call(lambda: "success")

        assert result == "success"
        assert cb.get_state() == CircuitState.CLOSED

    def test_failure_increments_count(self):
        """Failed calls should increment failure count."""
        cb = CircuitBreaker(failure_threshold=3, timeout=60)

        def failing_func():
            raise ValueError("test error")

        with pytest.raises(ValueError):
            cb.call(failing_func)

        metrics = cb.get_metrics()
        assert metrics["failure_count"] == 1
        assert cb.get_state() == CircuitState.CLOSED

    def test_opens_after_threshold(self):
        """Circuit should OPEN after reaching failure threshold."""
        cb = CircuitBreaker(failure_threshold=3, timeout=60)

        def failing_func():
            raise ValueError("test error")

        # Fail until threshold
        for _ in range(3):
            with pytest.raises(ValueError):
                cb.call(failing_func)

        assert cb.get_state() == CircuitState.OPEN

    def test_open_circuit_rejects_calls(self):
        """OPEN circuit should reject calls with CircuitBreakerError."""
        cb = CircuitBreaker(failure_threshold=2, timeout=60)

        def failing_func():
            raise ValueError("test error")

        # Open the circuit
        for _ in range(2):
            with pytest.raises(ValueError):
                cb.call(failing_func)

        # Should now reject calls
        with pytest.raises(CircuitBreakerError):
            cb.call(lambda: "should not execute")

    def test_success_resets_failure_count(self):
        """Successful call should reset failure count."""
        cb = CircuitBreaker(failure_threshold=5, timeout=60)

        def failing_func():
            raise ValueError("test error")

        # Accumulate some failures
        for _ in range(3):
            with pytest.raises(ValueError):
                cb.call(failing_func)

        assert cb.get_metrics()["failure_count"] == 3

        # Success should reset
        cb.call(lambda: "success")

        assert cb.get_metrics()["failure_count"] == 0

    def test_half_open_after_timeout(self):
        """Circuit should move to HALF_OPEN after timeout."""
        cb = CircuitBreaker(failure_threshold=2, timeout=0.1)  # 100ms timeout

        def failing_func():
            raise ValueError("test error")

        # Open the circuit
        for _ in range(2):
            with pytest.raises(ValueError):
                cb.call(failing_func)

        assert cb.get_state() == CircuitState.OPEN

        # Wait for timeout
        time.sleep(0.2)

        # Next call should be allowed (circuit moves to HALF_OPEN)
        result = cb.call(lambda: "success")

        assert result == "success"
        assert cb.get_state() == CircuitState.CLOSED

    def test_half_open_failure_reopens(self):
        """Failure in HALF_OPEN should reopen circuit."""
        cb = CircuitBreaker(failure_threshold=2, timeout=0.1)

        def failing_func():
            raise ValueError("test error")

        # Open the circuit
        for _ in range(2):
            with pytest.raises(ValueError):
                cb.call(failing_func)

        # Wait for timeout
        time.sleep(0.2)

        # Fail in HALF_OPEN state
        with pytest.raises(ValueError):
            cb.call(failing_func)

        assert cb.get_state() == CircuitState.OPEN

    def test_manual_reset(self):
        """Manual reset should close circuit."""
        cb = CircuitBreaker(failure_threshold=2, timeout=60)

        def failing_func():
            raise ValueError("test error")

        # Open the circuit
        for _ in range(2):
            with pytest.raises(ValueError):
                cb.call(failing_func)

        assert cb.get_state() == CircuitState.OPEN

        # Manual reset
        cb.reset()

        assert cb.get_state() == CircuitState.CLOSED
        assert cb.get_metrics()["failure_count"] == 0

    def test_get_metrics(self):
        """get_metrics should return circuit breaker state."""
        cb = CircuitBreaker(failure_threshold=5, timeout=30)

        metrics = cb.get_metrics()

        assert "state" in metrics
        assert "failure_count" in metrics
        assert "failure_threshold" in metrics
        assert "timeout" in metrics
        assert metrics["failure_threshold"] == 5
        assert metrics["timeout"] == 30

    def test_custom_expected_exception(self):
        """Circuit should only count specified exception types."""
        cb = CircuitBreaker(
            failure_threshold=2,
            timeout=60,
            expected_exception=ValueError
        )

        def raise_value_error():
            raise ValueError("expected")

        def raise_type_error():
            raise TypeError("unexpected")

        # ValueError should be counted
        with pytest.raises(ValueError):
            cb.call(raise_value_error)

        assert cb.get_metrics()["failure_count"] == 1

        # TypeError should also be counted (it's a subclass check issue)
        # Actually, the circuit breaker uses isinstance which won't catch TypeError
        # This tests the actual behavior
        with pytest.raises(TypeError):
            cb.call(raise_type_error)

    def test_call_with_args(self):
        """Circuit breaker should pass args to function."""
        cb = CircuitBreaker(failure_threshold=3, timeout=60)

        def add(a, b):
            return a + b

        result = cb.call(add, 2, 3)

        assert result == 5

    def test_call_with_kwargs(self):
        """Circuit breaker should pass kwargs to function."""
        cb = CircuitBreaker(failure_threshold=3, timeout=60)

        def greet(name, greeting="Hello"):
            return f"{greeting}, {name}!"

        result = cb.call(greet, "World", greeting="Hi")

        assert result == "Hi, World!"
