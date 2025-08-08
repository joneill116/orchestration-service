"""
Domain Value Objects - Immutable value types following DDD principles
"""

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import NewType, Optional
from uuid import UUID, uuid4

# Type aliases for better domain modeling
WorkflowId = NewType("WorkflowId", str)
ExecutionId = NewType("ExecutionId", str)
ComponentId = NewType("ComponentId", str)
UserId = NewType("UserId", str)


class WorkflowStatus(Enum):
    """Workflow lifecycle states"""

    DRAFT = "DRAFT"
    ACTIVE = "ACTIVE"
    TESTING = "TESTING"
    PRODUCTION = "PRODUCTION"
    MAINTENANCE = "MAINTENANCE"
    DEPRECATED = "DEPRECATED"
    ARCHIVED = "ARCHIVED"


class Severity(Enum):
    """Operational severity levels"""

    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


@dataclass(frozen=True)
class ExecutionMetrics:
    """Immutable execution performance metrics"""

    duration_ms: float
    memory_usage_mb: float
    cpu_usage_percent: float
    success_rate: float
    error_count: int

    def __post_init__(self):
        if self.duration_ms < 0:
            raise ValueError("Duration cannot be negative")
        if not 0 <= self.success_rate <= 1:
            raise ValueError("Success rate must be between 0 and 1")


@dataclass(frozen=True)
class WorkflowLimits:
    """Configuration limits for workflow validation"""

    MAX_COMPONENTS: int = 100
    MAX_CONNECTIONS: int = 500
    MAX_NAME_LENGTH: int = 255
    MAX_DESCRIPTION_LENGTH: int = 2000
    MIN_COMPONENTS: int = 1

    def validate_component_count(self, count: int) -> bool:
        return self.MIN_COMPONENTS <= count <= self.MAX_COMPONENTS

    def validate_connection_count(self, count: int) -> bool:
        return count <= self.MAX_CONNECTIONS


@dataclass(frozen=True)
class ServiceLevelObjective:
    """SLO definition for service monitoring"""

    availability: float = 0.999  # 99.9% uptime
    latency_p95: float = 500.0  # 95th percentile < 500ms
    latency_p99: float = 1000.0  # 99th percentile < 1000ms
    error_rate: float = 0.001  # < 0.1% error rate

    def is_breached(
        self, availability: float, latency_p95: float, error_rate: float
    ) -> bool:
        """Check if SLO is breached"""
        return (
            availability < self.availability
            or latency_p95 > self.latency_p95
            or error_rate > self.error_rate
        )


@dataclass(frozen=True)
class ErrorBudget:
    """Error budget tracking for reliability engineering"""

    total_requests: int
    failed_requests: int
    budget_threshold: float = 0.001  # 0.1%

    @property
    def error_rate(self) -> float:
        if self.total_requests == 0:
            return 0.0
        return self.failed_requests / self.total_requests

    @property
    def budget_remaining(self) -> float:
        return max(0, self.budget_threshold - self.error_rate)

    @property
    def is_exhausted(self) -> bool:
        return self.error_rate >= self.budget_threshold


def create_workflow_id() -> WorkflowId:
    """Factory for creating new workflow IDs"""
    return WorkflowId(str(uuid4()))


def create_execution_id() -> ExecutionId:
    """Factory for creating new execution IDs"""
    return ExecutionId(str(uuid4()))
