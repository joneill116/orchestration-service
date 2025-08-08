"""
Command and Query Data Transfer Objects for Workflow Application Service
Follows DDD and Clean Architecture best practices.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
from domain.value_objects import WorkflowStatus

@dataclass
class CreateWorkflowCommand:
    """Command for creating a new workflow"""
    name: str
    description: str
    severity: str
    components: List[Dict[str, Any]]
    connections: List[Dict[str, Any]]
    user_id: str = "system"

@dataclass
class UpdateWorkflowCommand:
    """Command for updating an existing workflow"""
    workflow_id: str
    name: Optional[str] = None
    description: Optional[str] = None
    status: Optional[WorkflowStatus] = None
    components: Optional[List[Dict[str, Any]]] = None
    connections: Optional[List[Dict[str, Any]]] = None
    user_id: str = "system"

@dataclass
class WorkflowQuery:
    """Query object for workflow retrieval"""
    workflow_id: Optional[str] = None
    status: Optional[WorkflowStatus] = None
    severity: Optional[str] = None
    limit: int = 100
    offset: int = 0
