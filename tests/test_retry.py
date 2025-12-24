"""Tests for pipeline_forge.core.retry module."""

import asyncio
import pytest
import time

from pipeline_forge.core.retry import (
    RetryConfig,
    RetryManager,
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitState,
)


class TestRetryConfig:
    """Tests for RetryConfig dataclass."""

    def test_default_values(self):
        """RetryConfig should have sensible defaults."""
        config = RetryConfig()

        assert config.max_attempts == 3
        assert config.base_delay == 1.0
        assert config.max_delay == 60.0
        assert config.exponential_base == 2.0
        assert config.jitter is True
        assert config.backoff_multiplier == 1.0

    def test_custom_values(self):
        """RetryConfig should accept custom values."""
        config = RetryConfig(
            max_attempts=5,
            base_delay=0.5,
            max_delay=30.0,
            exponential_base=3.0,
            jitter=False,
            backoff_multiplier=2.0,
        )

        assert config.max_attempts == 5
        assert config.base_delay == 0.5
        assert config.max_delay == 30.0
        assert config.exponential_base == 3.0
        assert config.jitter is False
        assert config.backoff_multiplier == 2.0


class TestCircuitBreakerConfig:
    """Tests for CircuitBreakerConfig dataclass."""

    def test_default_values(self):
        """CircuitBreakerConfig should have sensible defaults."""
        config = CircuitBreakerConfig()

        assert config.failure_threshold == 5
        assert config.recovery_timeout == 60.0
        assert config.success_threshold == 3


class TestCircuitBreakerFromRetry:
    """Tests for CircuitBreaker class from retry module."""

    def test_initial_state_closed(self):
        """CircuitBreaker should start CLOSED."""
        config = CircuitBreakerConfig()
        cb = CircuitBreaker(config)

        assert cb.state == CircuitState.CLOSED

    def test_can_execute_when_closed(self):
        """Can execute when circuit is CLOSED."""
        config = CircuitBreakerConfig()
        cb = CircuitBreaker(config)

        assert cb.can_execute() is True

    def test_record_success_resets_failures(self):
        """Recording success should reset failure count."""
        config = CircuitBreakerConfig(failure_threshold=5)
        cb = CircuitBreaker(config)

        # Accumulate failures
        for _ in range(3):
            cb.record_failure()

        assert cb.failure_count == 3

        cb.record_success()

        assert cb.failure_count == 0

    def test_opens_after_threshold(self):
        """Circuit should OPEN after failure threshold."""
        config = CircuitBreakerConfig(failure_threshold=3)
        cb = CircuitBreaker(config)

        for _ in range(3):
            cb.record_failure()

        assert cb.state == CircuitState.OPEN

    def test_cannot_execute_when_open(self):
        """Cannot execute when circuit is OPEN (until timeout)."""
        config = CircuitBreakerConfig(failure_threshold=2, recovery_timeout=60)
        cb = CircuitBreaker(config)

        for _ in range(2):
            cb.record_failure()

        assert cb.state == CircuitState.OPEN
        assert cb.can_execute() is False

    def test_transitions_to_half_open_after_timeout(self):
        """Circuit should transition to HALF_OPEN after recovery timeout."""
        config = CircuitBreakerConfig(failure_threshold=2, recovery_timeout=0.1)
        cb = CircuitBreaker(config)

        for _ in range(2):
            cb.record_failure()

        assert cb.state == CircuitState.OPEN

        # Wait for recovery timeout
        time.sleep(0.2)

        assert cb.can_execute() is True
        assert cb.state == CircuitState.HALF_OPEN

    def test_half_open_closes_after_success_threshold(self):
        """HALF_OPEN should close after success threshold."""
        config = CircuitBreakerConfig(
            failure_threshold=2,
            recovery_timeout=0.1,
            success_threshold=2
        )
        cb = CircuitBreaker(config)

        # Open the circuit
        for _ in range(2):
            cb.record_failure()

        # Wait for recovery
        time.sleep(0.2)
        cb.can_execute()  # Transition to HALF_OPEN

        # Record successes
        cb.record_success()
        assert cb.state == CircuitState.HALF_OPEN

        cb.record_success()
        assert cb.state == CircuitState.CLOSED

    def test_half_open_reopens_on_failure(self):
        """HALF_OPEN should reopen on failure."""
        config = CircuitBreakerConfig(failure_threshold=2, recovery_timeout=0.1)
        cb = CircuitBreaker(config)

        # Open the circuit
        for _ in range(2):
            cb.record_failure()

        # Wait for recovery
        time.sleep(0.2)
        cb.can_execute()  # Transition to HALF_OPEN

        # Fail in HALF_OPEN
        cb.record_failure()

        assert cb.state == CircuitState.OPEN


class TestRetryManager:
    """Tests for RetryManager class."""

    def test_default_configuration(self):
        """RetryManager should use defaults if not provided."""
        rm = RetryManager()

        status = rm.get_status()
        assert status["retry_config"]["max_attempts"] == 3

    def test_custom_configuration(self):
        """RetryManager should accept custom configuration."""
        retry_config = RetryConfig(max_attempts=5)
        circuit_config = CircuitBreakerConfig(failure_threshold=10)
        rm = RetryManager(retry_config, circuit_config)

        status = rm.get_status()
        assert status["retry_config"]["max_attempts"] == 5

    def test_calculate_delay_first_attempt(self):
        """First attempt should have no delay."""
        rm = RetryManager(RetryConfig(jitter=False))

        delay = rm.calculate_delay(0)

        assert delay == 0

    def test_calculate_delay_exponential(self):
        """Delay should grow exponentially."""
        config = RetryConfig(
            base_delay=1.0,
            exponential_base=2.0,
            jitter=False,
            backoff_multiplier=1.0
        )
        rm = RetryManager(config)

        delay1 = rm.calculate_delay(1)
        delay2 = rm.calculate_delay(2)
        delay3 = rm.calculate_delay(3)

        assert delay1 == 1.0  # 1 * 2^0 = 1
        assert delay2 == 2.0  # 1 * 2^1 = 2
        assert delay3 == 4.0  # 1 * 2^2 = 4

    def test_calculate_delay_respects_max(self):
        """Delay should not exceed max_delay."""
        config = RetryConfig(
            base_delay=1.0,
            exponential_base=2.0,
            max_delay=5.0,
            jitter=False,
        )
        rm = RetryManager(config)

        delay = rm.calculate_delay(10)  # Would be 512 without cap

        assert delay == 5.0

    def test_calculate_delay_with_jitter(self):
        """Delay with jitter should be randomized."""
        config = RetryConfig(
            base_delay=1.0,
            exponential_base=2.0,
            jitter=True,
        )
        rm = RetryManager(config)

        delays = [rm.calculate_delay(1) for _ in range(10)]

        # With jitter, delays should vary (not all identical)
        assert len(set(delays)) > 1

        # All delays should be between 0.5 and 1.0 of the base delay
        for delay in delays:
            assert 0.5 <= delay <= 1.0

    @pytest.mark.asyncio
    async def test_execute_with_retry_success(self):
        """Successful function should return immediately."""
        rm = RetryManager()

        async def success_func():
            return "success"

        result = await rm.execute_with_retry(success_func)

        assert result == "success"

    @pytest.mark.asyncio
    async def test_execute_with_retry_eventual_success(self):
        """Function that eventually succeeds should return result."""
        rm = RetryManager(RetryConfig(base_delay=0.01, max_attempts=5))

        call_count = 0

        async def eventual_success():
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise ValueError("not yet")
            return "success"

        result = await rm.execute_with_retry(eventual_success)

        assert result == "success"
        assert call_count == 3

    @pytest.mark.asyncio
    async def test_execute_with_retry_all_failures(self):
        """Function that always fails should raise after max attempts."""
        rm = RetryManager(RetryConfig(max_attempts=3, base_delay=0.01))

        call_count = 0

        async def always_fail():
            nonlocal call_count
            call_count += 1
            raise ValueError("always fails")

        with pytest.raises(ValueError):
            await rm.execute_with_retry(always_fail)

        assert call_count == 3

    @pytest.mark.asyncio
    async def test_execute_with_retry_sync_function(self):
        """Sync functions should also work."""
        rm = RetryManager()

        def sync_func():
            return "sync result"

        result = await rm.execute_with_retry(sync_func)

        assert result == "sync result"

    @pytest.mark.asyncio
    async def test_execute_respects_circuit_breaker(self):
        """Execution should respect circuit breaker state."""
        circuit_config = CircuitBreakerConfig(failure_threshold=2)
        rm = RetryManager(
            RetryConfig(max_attempts=1, base_delay=0.01),
            circuit_config
        )

        async def always_fail():
            raise ValueError("fail")

        # Fail enough to open circuit
        for _ in range(2):
            with pytest.raises(ValueError):
                await rm.execute_with_retry(always_fail)

        # Circuit should now be open
        with pytest.raises(Exception) as exc_info:
            await rm.execute_with_retry(always_fail)

        assert "Circuit breaker is OPEN" in str(exc_info.value)

    def test_get_status(self):
        """get_status should return complete status."""
        rm = RetryManager()

        status = rm.get_status()

        assert "circuit_state" in status
        assert "failure_count" in status
        assert "retry_config" in status
        assert status["circuit_state"] == "closed"
