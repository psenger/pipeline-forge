import asyncio
import time
import random
from enum import Enum
from typing import Callable, Any, Optional
from dataclasses import dataclass
from pipeline_forge.core.config import Config


class CircuitState(Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class RetryConfig:
    max_attempts: int = 3
    base_delay: float = 1.0
    max_delay: float = 60.0
    exponential_base: float = 2.0
    jitter: bool = True
    backoff_multiplier: float = 1.0


@dataclass
class CircuitBreakerConfig:
    failure_threshold: int = 5
    recovery_timeout: float = 60.0
    success_threshold: int = 3


class CircuitBreaker:
    def __init__(self, config: CircuitBreakerConfig):
        self.config = config
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.success_count = 0
        self.last_failure_time = None
        self.next_attempt = 0
    
    def can_execute(self) -> bool:
        if self.state == CircuitState.CLOSED:
            return True
        elif self.state == CircuitState.OPEN:
            if time.time() >= self.next_attempt:
                self.state = CircuitState.HALF_OPEN
                self.success_count = 0
                return True
            return False
        else:  # HALF_OPEN
            return True
    
    def record_success(self):
        self.failure_count = 0
        if self.state == CircuitState.HALF_OPEN:
            self.success_count += 1
            if self.success_count >= self.config.success_threshold:
                self.state = CircuitState.CLOSED
        elif self.state == CircuitState.CLOSED:
            pass  # Already closed
    
    def record_failure(self):
        self.failure_count += 1
        self.last_failure_time = time.time()
        
        if self.state == CircuitState.HALF_OPEN:
            self.state = CircuitState.OPEN
            self.next_attempt = time.time() + self.config.recovery_timeout
        elif self.failure_count >= self.config.failure_threshold:
            self.state = CircuitState.OPEN
            self.next_attempt = time.time() + self.config.recovery_timeout


class RetryManager:
    def __init__(self, retry_config: Optional[RetryConfig] = None, 
                 circuit_config: Optional[CircuitBreakerConfig] = None):
        self.retry_config = retry_config or RetryConfig()
        self.circuit_breaker = CircuitBreaker(circuit_config or CircuitBreakerConfig())
    
    def calculate_delay(self, attempt: int) -> float:
        """Calculate delay for given attempt using exponential backoff with jitter"""
        if attempt <= 0:
            return 0
        
        delay = (self.retry_config.base_delay * 
                (self.retry_config.exponential_base ** (attempt - 1)) *
                self.retry_config.backoff_multiplier)
        
        # Apply maximum delay cap
        delay = min(delay, self.retry_config.max_delay)
        
        # Add jitter to prevent thundering herd
        if self.retry_config.jitter:
            delay *= (0.5 + random.random() * 0.5)
        
        return delay
    
    async def execute_with_retry(self, func: Callable, *args, **kwargs) -> Any:
        """Execute function with retry logic and circuit breaker"""
        last_exception = None
        
        for attempt in range(self.retry_config.max_attempts):
            # Check circuit breaker
            if not self.circuit_breaker.can_execute():
                raise Exception(f"Circuit breaker is OPEN. Last failure: {last_exception}")
            
            try:
                if asyncio.iscoroutinefunction(func):
                    result = await func(*args, **kwargs)
                else:
                    result = func(*args, **kwargs)
                
                self.circuit_breaker.record_success()
                return result
                
            except Exception as e:
                last_exception = e
                self.circuit_breaker.record_failure()
                
                # If this was the last attempt, re-raise
                if attempt == self.retry_config.max_attempts - 1:
                    raise e
                
                # Calculate and wait for retry delay
                delay = self.calculate_delay(attempt + 1)
                if delay > 0:
                    await asyncio.sleep(delay)
        
        # This should never be reached, but just in case
        raise last_exception or Exception("Unknown retry failure")
    
    def get_status(self) -> dict:
        """Get current retry manager and circuit breaker status"""
        return {
            "circuit_state": self.circuit_breaker.state.value,
            "failure_count": self.circuit_breaker.failure_count,
            "success_count": self.circuit_breaker.success_count,
            "last_failure_time": self.circuit_breaker.last_failure_time,
            "next_attempt": self.circuit_breaker.next_attempt,
            "retry_config": {
                "max_attempts": self.retry_config.max_attempts,
                "base_delay": self.retry_config.base_delay,
                "max_delay": self.retry_config.max_delay
            }
        }


# Alias for backwards compatibility
RetryHandler = RetryManager
