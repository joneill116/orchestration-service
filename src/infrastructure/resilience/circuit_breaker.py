"""
Circuit Breaker Implementation
Advanced resilience pattern following Martin Fowler's Circuit Breaker pattern.
Provides automatic fault detection and recovery with exponential backoff.
"""

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from enum import Enum
from functools import wraps
from typing import Any, Awaitable, Callable, Dict, Optional, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")


class CircuitState(Enum):
    CLOSED = "CLOSED"  # Normal operation
    OPEN = "OPEN"  # Failing fast
    HALF_OPEN = "HALF_OPEN"  # Testing if service recovered


@dataclass
class CircuitBreakerConfig:
    """Circuit breaker configuration"""

    failure_threshold: int = 5
    recovery_timeout: float = 30.0
    success_threshold: int = 3  # Required successes in HALF_OPEN to close
    timeout: float = 10.0
    expected_exception: type = Exception


@dataclass
class CircuitBreakerStats:
    """Circuit breaker statistics"""

    failure_count: int = 0
    success_count: int = 0
    last_failure_time: float = 0
    total_requests: int = 0
    state_changes: Dict[str, int] = field(
        default_factory=lambda: {"CLOSED": 0, "OPEN": 0, "HALF_OPEN": 0}
    )


class CircuitBreakerOpenException(Exception):
    """Raised when circuit breaker is open"""

    pass


class CircuitBreaker:
    """
    Circuit Breaker implementation with comprehensive monitoring.

    Usage:
        breaker = CircuitBreaker(CircuitBreakerConfig(failure_threshold=3))
        result = await breaker.call(some_async_function, arg1, arg2)
    """

    def __init__(self, config: CircuitBreakerConfig, name: str = "default"):
        self.config = config
        self.name = name
        self.state = CircuitState.CLOSED
        self.stats = CircuitBreakerStats()
        self._lock = asyncio.Lock()

    async def call(self, func: Callable[..., Awaitable[T]], *args, **kwargs) -> T:
        """Execute function with circuit breaker protection"""

        async with self._lock:
            current_time = time.time()

            # Check if we should attempt the call
            if not await self._should_attempt_call(current_time):
                raise CircuitBreakerOpenException(
                    f"Circuit breaker '{self.name}' is OPEN. "
                    f"Failure count: {self.stats.failure_count}"
                )

            self.stats.total_requests += 1

        # Attempt the call with timeout
        try:
            result = await asyncio.wait_for(
                func(*args, **kwargs), timeout=self.config.timeout
            )
            await self._on_success()
            return result

        except asyncio.TimeoutError as e:
            logger.warning(
                f"Circuit breaker '{self.name}': Timeout after {self.config.timeout}s"
            )
            await self._on_failure()
            raise

        except self.config.expected_exception as e:
            logger.warning(f"Circuit breaker '{self.name}': Expected exception: {e}")
            await self._on_failure()
            raise

        except Exception as e:
            logger.error(f"Circuit breaker '{self.name}': Unexpected exception: {e}")
            await self._on_failure()
            raise

    async def _should_attempt_call(self, current_time: float) -> bool:
        """Determine if call should be attempted based on current state"""

        if self.state == CircuitState.CLOSED:
            return True

        if self.state == CircuitState.OPEN:
            # Check if recovery timeout has passed
            if (
                current_time - self.stats.last_failure_time
                >= self.config.recovery_timeout
            ):
                await self._transition_to(CircuitState.HALF_OPEN)
                return True
            return False

        if self.state == CircuitState.HALF_OPEN:
            return True

        return False

    async def _on_success(self) -> None:
        """Handle successful call"""
        async with self._lock:
            if self.state == CircuitState.HALF_OPEN:
                self.stats.success_count += 1
                if self.stats.success_count >= self.config.success_threshold:
                    await self._transition_to(CircuitState.CLOSED)
            elif self.state == CircuitState.CLOSED:
                self.stats.failure_count = max(0, self.stats.failure_count - 1)

    async def _on_failure(self) -> None:
        """Handle failed call"""
        async with self._lock:
            self.stats.failure_count += 1
            self.stats.last_failure_time = time.time()

            if self.state == CircuitState.HALF_OPEN:
                await self._transition_to(CircuitState.OPEN)
            elif (
                self.state == CircuitState.CLOSED
                and self.stats.failure_count >= self.config.failure_threshold
            ):
                await self._transition_to(CircuitState.OPEN)

    async def _transition_to(self, new_state: CircuitState) -> None:
        """Transition to new state with logging and metrics"""
        old_state = self.state
        self.state = new_state
        self.stats.state_changes[new_state.value] += 1

        if new_state == CircuitState.CLOSED:
            self.stats.failure_count = 0
            self.stats.success_count = 0
        elif new_state == CircuitState.HALF_OPEN:
            self.stats.success_count = 0

        logger.info(
            f"Circuit breaker '{self.name}': {old_state.value} -> {new_state.value}"
        )

    def get_stats(self) -> Dict[str, Any]:
        """Get current circuit breaker statistics"""
        return {
            "name": self.name,
            "state": self.state.value,
            "failure_count": self.stats.failure_count,
            "success_count": self.stats.success_count,
            "total_requests": self.stats.total_requests,
            "failure_rate": (
                self.stats.failure_count / max(1, self.stats.total_requests)
            ),
            "state_changes": self.stats.state_changes.copy(),
            "last_failure_time": self.stats.last_failure_time,
            "config": {
                "failure_threshold": self.config.failure_threshold,
                "recovery_timeout": self.config.recovery_timeout,
                "success_threshold": self.config.success_threshold,
                "timeout": self.config.timeout,
            },
        }

    async def force_open(self) -> None:
        """Manually open the circuit breaker"""
        async with self._lock:
            await self._transition_to(CircuitState.OPEN)

    async def force_close(self) -> None:
        """Manually close the circuit breaker"""
        async with self._lock:
            await self._transition_to(CircuitState.CLOSED)


class RetryConfig:
    """Retry configuration with exponential backoff"""

    def __init__(
        self,
        max_attempts: int = 3,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        exponential_base: float = 2.0,
        jitter: bool = True,
    ):
        self.max_attempts = max_attempts
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.exponential_base = exponential_base
        self.jitter = jitter


class RetryableCircuitBreaker(CircuitBreaker):
    """Circuit breaker with built-in retry logic"""

    def __init__(
        self,
        circuit_config: CircuitBreakerConfig,
        retry_config: RetryConfig,
        name: str = "retryable",
    ):
        super().__init__(circuit_config, name)
        self.retry_config = retry_config

    async def call(self, func: Callable[..., Awaitable[T]], *args, **kwargs) -> T:
        """Execute function with circuit breaker and retry logic"""

        last_exception = None

        for attempt in range(self.retry_config.max_attempts):
            try:
                return await super().call(func, *args, **kwargs)

            except CircuitBreakerOpenException:
                # Don't retry if circuit is open
                raise

            except Exception as e:
                last_exception = e

                if attempt < self.retry_config.max_attempts - 1:
                    delay = self._calculate_delay(attempt)
                    logger.info(
                        f"Retry {attempt + 1}/{self.retry_config.max_attempts} "
                        f"for '{self.name}' after {delay:.2f}s delay"
                    )
                    await asyncio.sleep(delay)
                else:
                    logger.error(f"All retry attempts failed for '{self.name}'")

        raise last_exception

    def _calculate_delay(self, attempt: int) -> float:
        """Calculate delay with exponential backoff and jitter"""
        delay = self.retry_config.base_delay * (
            self.retry_config.exponential_base**attempt
        )
        delay = min(delay, self.retry_config.max_delay)

        if self.retry_config.jitter:
            # Add jitter to prevent thundering herd
            import random

            delay *= 0.5 + random.random() * 0.5

        return delay


# Decorator for easy circuit breaker integration
def circuit_breaker(config: CircuitBreakerConfig, name: str = None):
    """Decorator to add circuit breaker to async functions"""

    def decorator(func):
        breaker_name = name or f"{func.__module__}.{func.__name__}"
        breaker = CircuitBreaker(config, breaker_name)

        @wraps(func)
        async def wrapper(*args, **kwargs):
            return await breaker.call(func, *args, **kwargs)

        # Attach breaker to function for monitoring
        wrapper.circuit_breaker = breaker
        return wrapper

    return decorator


def retryable_circuit_breaker(
    circuit_config: CircuitBreakerConfig, retry_config: RetryConfig, name: str = None
):
    """Decorator for circuit breaker with retry"""

    def decorator(func):
        breaker_name = name or f"{func.__module__}.{func.__name__}"
        breaker = RetryableCircuitBreaker(circuit_config, retry_config, breaker_name)

        @wraps(func)
        async def wrapper(*args, **kwargs):
            return await breaker.call(func, *args, **kwargs)

        wrapper.circuit_breaker = breaker
        return wrapper

    return decorator
