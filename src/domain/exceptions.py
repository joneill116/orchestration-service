"""
Domain-specific exceptions for the OpEx Platform
Following Martin Fowler's Domain-Driven Design principles
"""

from dataclasses import dataclass
from typing import Any, Dict, Optional


class OpExDomainError(Exception):
    """Base domain exception for all OpEx Platform business logic errors"""

    def __init__(
        self, message: str, error_code: str, context: Optional[Dict[str, Any]] = None
    ):
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.context = context or {}

    def to_dict(self) -> Dict[str, Any]:
        """Convert exception to dictionary for structured logging"""
        return {
            "error_type": self.__class__.__name__,
            "error_code": self.error_code,
            "message": self.message,
            "context": self.context,
        }


class WorkflowError(OpExDomainError):
    """Base class for all workflow-related domain errors"""

    pass


class WorkflowValidationError(WorkflowError):
    """Raised when workflow validation fails"""

    pass


class EmptyWorkflowNameError(WorkflowValidationError):
    """Raised when workflow name is empty or whitespace only"""

    def __init__(self):
        super().__init__(
            message="Workflow name cannot be empty or contain only whitespace",
            error_code="EMPTY_WORKFLOW_NAME",
        )


class WorkflowNameTooLongError(WorkflowValidationError):
    """Raised when workflow name exceeds maximum length"""

    def __init__(self, name: str, max_length: int = 255):
        super().__init__(
            message=f"Workflow name '{name}' exceeds maximum length of {max_length} characters",
            error_code="WORKFLOW_NAME_TOO_LONG",
            context={"name": name, "length": len(name), "max_length": max_length},
        )


class InvalidWorkflowConnectionError(WorkflowValidationError):
    """Raised when workflow connections reference non-existent components"""

    def __init__(self, connection_id: str, missing_component_id: str):
        super().__init__(
            message=f"Connection '{connection_id}' references non-existent component '{missing_component_id}'",
            error_code="INVALID_WORKFLOW_CONNECTION",
            context={
                "connection_id": connection_id,
                "missing_component_id": missing_component_id,
            },
        )


class WorkflowNotFoundError(WorkflowError):
    """Raised when a workflow cannot be found"""

    def __init__(self, workflow_id: str):
        super().__init__(
            message=f"Workflow with ID '{workflow_id}' not found",
            error_code="WORKFLOW_NOT_FOUND",
            context={"workflow_id": workflow_id},
        )


class InvalidWorkflowStateError(WorkflowError):
    """Raised when attempting invalid workflow state transitions"""

    def __init__(self, workflow_id: str, current_state: str, requested_state: str):
        super().__init__(
            message=f"Cannot transition workflow '{workflow_id}' from {current_state} to {requested_state}",
            error_code="INVALID_STATE_TRANSITION",
            context={
                "workflow_id": workflow_id,
                "current_state": current_state,
                "requested_state": requested_state,
            },
        )


class WorkflowStorageError(WorkflowError):
    """Raised when workflow storage operations fail"""

    def __init__(
        self,
        operation: str,
        workflow_id: Optional[str] = None,
        cause: Optional[Exception] = None,
    ):
        message = f"Failed to {operation} workflow"
        if workflow_id:
            message += f" '{workflow_id}'"

        super().__init__(
            message=message,
            error_code="WORKFLOW_STORAGE_ERROR",
            context={
                "operation": operation,
                "workflow_id": workflow_id,
                "cause": str(cause) if cause else None,
            },
        )


class WorkflowCreationError(WorkflowError):
    """Raised when workflow creation fails"""

    def __init__(self, workflow_name: str, cause: Optional[Exception] = None):
        super().__init__(
            message=f"Failed to create workflow '{workflow_name}'",
            error_code="WORKFLOW_CREATION_ERROR",
            context={
                "workflow_name": workflow_name,
                "cause": str(cause) if cause else None,
            },
        )


class WorkflowUpdateError(WorkflowError):
    """Raised when workflow update fails"""

    def __init__(self, workflow_id: str, cause: Optional[Exception] = None):
        super().__init__(
            message=f"Failed to update workflow '{workflow_id}'",
            error_code="WORKFLOW_UPDATE_ERROR",
            context={
                "workflow_id": workflow_id,
                "cause": str(cause) if cause else None,
            },
        )


class WorkflowDeletionError(WorkflowError):
    """Raised when workflow deletion fails"""

    def __init__(self, workflow_id: str, cause: Optional[Exception] = None):
        super().__init__(
            message=f"Failed to delete workflow '{workflow_id}'",
            error_code="WORKFLOW_DELETION_ERROR",
            context={
                "workflow_id": workflow_id,
                "cause": str(cause) if cause else None,
            },
        )


class ConcurrentWorkflowModificationError(WorkflowError):
    """Raised when concurrent modification is detected (optimistic locking)"""

    def __init__(self, workflow_id: str, expected_version: int, actual_version: int):
        super().__init__(
            message=f"Workflow '{workflow_id}' was modified by another process. Expected version {expected_version}, found {actual_version}",
            error_code="CONCURRENT_MODIFICATION",
            context={
                "workflow_id": workflow_id,
                "expected_version": expected_version,
                "actual_version": actual_version,
            },
        )
