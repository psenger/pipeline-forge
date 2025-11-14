"""Circuit breaker implementation for task execution reliability."""

import time
import threading
from enum import Enum
from typing import Callable, Any, Optional
from dataclasses import dataclass
from collections import deque


class CircuitState(Enum):
    """Circuit breaker states."""
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class CircuitBreakerConfig:
    """Configuration for circuit breaker behavior."""
    failure_threshold: int = 5
    recovery_timeout: float = 60.0
    success_threshold: int = 3
    timeout: float = 30.0
    sliding_window_size: int = 10


class CircuitBreaker:
    """Circuit breaker for protecting against cascading failures."""

    def __init__(self, config: CircuitBreakerConfig):
        self.config = config
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.success_count = 0
        self.last_failure_time = 0
        self.call_history = deque(maxlen=config.sliding_window_size)
        self._lock = threading.RLock()

    def call(self, func: Callable, *args, **kwargs) -> Any:
        """Execute function with circuit breaker protection."""
        with self._lock:
            if self._should_attempt_call():
                try:
                    start_time = time.time()
                    result = self._execute_with_timeout(func, *args, **kwargs)
                    execution_time = time.time() - start_time
                    self._on_success(execution_time)
                    return result
                except Exception as e:
                    self._on_failure(e)
                    raise
            else:
                raise CircuitBreakerOpenException(
                    f"Circuit breaker is {self.state.value}"
                )

    def _should_attempt_call(self) -> bool:
        """Determine if call should be attempted based on current state."""
        if self.state == CircuitState.CLOSED:
            return True
        elif self.state == CircuitState.OPEN:
            if time.time() - self.last_failure_time >= self.config.recovery_timeout:
                self.state = CircuitState.HALF_OPEN
                self.success_count = 0
                return True
            return False
        else:  # HALF_OPEN
            return True

    def _execute_with_timeout(self, func: Callable, *args, **kwargs) -> Any:
        """Execute function with timeout protection."""
        # Simple timeout implementation - in production, consider using concurrent.futures
        start_time = time.time()
        result = func(*args, **kwargs)
        execution_time = time.time() - start_time
        
        if execution_time > self.config.timeout:
            raise TimeoutError(f"Function execution exceeded {self.config.timeout}s")
        
        return result

    def _on_success(self, execution_time: float):
        """Handle successful function execution."""
        self.call_history.append({
            'success': True,
            'timestamp': time.time(),
            'execution_time': execution_time
        })

        if self.state == CircuitState.HALF_OPEN:
            self.success_count += 1
            if self.success_count >= self.config.success_threshold:
                self.state = CircuitState.CLOSED
                self.failure_count = 0
        else:
            self.failure_count = 0

    def _on_failure(self, exception: Exception):
        """Handle failed function execution."""
        self.call_history.append({
            'success': False,
            'timestamp': time.time(),
            'exception': str(exception)
        })

        self.failure_count += 1
        self.last_failure_time = time.time()

        if self.state == CircuitState.CLOSED:
            if self.failure_count >= self.config.failure_threshold:
                self.state = CircuitState.OPEN
        elif self.state == CircuitState.HALF_OPEN:
            self.state = CircuitState.OPEN
            self.success_count = 0

    def get_stats(self) -> dict:
        """Get current circuit breaker statistics."""
        with self._lock:
            recent_calls = list(self.call_history)
            success_rate = 0.0
            if recent_calls:
                successes = sum(1 for call in recent_calls if call['success'])
                success_rate = successes / len(recent_calls)

            return {
                'state': self.state.value,
                'failure_count': self.failure_count,
                'success_count': self.success_count,
                'success_rate': success_rate,
                'total_calls': len(recent_calls),
                'last_failure_time': self.last_failure_time
            }

    def reset(self):
        """Reset circuit breaker to closed state."""
        with self._lock:
            self.state = CircuitState.CLOSED
            self.failure_count = 0
            self.success_count = 0
            self.last_failure_time = 0
            self.call_history.clear()


class CircuitBreakerOpenException(Exception):
    """Exception raised when circuit breaker is open."""
    pass
