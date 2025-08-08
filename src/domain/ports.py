"""
Domain Ports - Hexagonal Architecture Implementation
Following Martin Fowler's Ports and Adapters pattern for true technology independence.
"""

from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, Dict, List, Optional
from uuid import UUID

from domain.entities import Workflow, WorkflowExecution
from domain.value_objects import ExecutionId, WorkflowId, WorkflowStatus


class WorkflowPort(ABC):
    """
    Primary port for workflow persistence operations.
    Defines the contract without any infrastructure concerns.
    """

    @abstractmethod
    async def save(self, workflow: Workflow) -> WorkflowId:
        """Persist a workflow and return its identifier"""
        pass

    @abstractmethod
    async def find_by_id(self, workflow_id: WorkflowId) -> Optional[Workflow]:
        """Retrieve workflow by identifier"""
        pass

    @abstractmethod
    async def find_all(
        self, status: Optional[WorkflowStatus] = None, limit: int = 100, offset: int = 0
    ) -> List[Workflow]:
        """Query workflows with filtering"""
        pass

    @abstractmethod
    async def update(self, workflow: Workflow) -> None:
        """Update existing workflow"""
        pass

    @abstractmethod
    async def remove(self, workflow_id: WorkflowId) -> bool:
        """Remove workflow by identifier"""
        pass


class EventPort(ABC):
    """Port for event sourcing operations"""

    @abstractmethod
    async def append_event(
        self,
        aggregate_id: str,
        event_type: str,
        event_data: Dict[str, Any],
        metadata: Dict[str, Any] = None,
    ) -> None:
        """Append event to the event stream"""
        pass

    @abstractmethod
    async def get_events(
        self, aggregate_id: str, from_version: int = 0
    ) -> List[Dict[str, Any]]:
        """Retrieve events for aggregate"""
        pass


class NotificationPort(ABC):
    """Port for external notifications"""

    @abstractmethod
    async def send_workflow_created(self, workflow: Workflow) -> None:
        """Notify about workflow creation"""
        pass

    @abstractmethod
    async def send_workflow_failed(self, workflow: Workflow, error: str) -> None:
        """Notify about workflow failure"""
        pass


class MetricsPort(ABC):
    """Port for metrics and observability"""

    @abstractmethod
    async def record_operation(
        self,
        operation: str,
        duration_ms: float,
        success: bool = True,
        metadata: Dict[str, Any] = None,
    ) -> None:
        """Record operation metrics"""
        pass

    @abstractmethod
    async def increment_counter(
        self, counter_name: str, tags: Dict[str, str] = None
    ) -> None:
        """Increment a counter metric"""
        pass


class ValidationPort(ABC):
    """Port for workflow validation services"""

    @abstractmethod
    async def validate_workflow(self, workflow: Workflow) -> List[str]:
        """Validate workflow and return error messages"""
        pass

    @abstractmethod
    async def validate_component(self, component: Dict[str, Any]) -> List[str]:
        """Validate individual component"""
        pass
