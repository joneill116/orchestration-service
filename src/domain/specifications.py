"""
Specification Pattern Implementation
Enables complex business rule evaluation in a composable, testable manner.
Following Martin Fowler's Specification pattern from "Patterns of Enterprise Application Architecture"
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from domain.entities import Workflow
from domain.value_objects import Severity, WorkflowLimits


class Specification(ABC):
    """Abstract base specification"""

    @abstractmethod
    def is_satisfied_by(self, candidate: Any) -> bool:
        """Check if candidate satisfies this specification"""
        pass

    @abstractmethod
    def reason_for_dissatisfaction(self, candidate: Any) -> Optional[str]:
        """Return reason why specification is not satisfied"""
        pass

    def and_(self, other: "Specification") -> "CompositeSpecification":
        """Logical AND composition"""
        return AndSpecification(self, other)

    def or_(self, other: "Specification") -> "CompositeSpecification":
        """Logical OR composition"""
        return OrSpecification(self, other)

    def not_(self) -> "CompositeSpecification":
        """Logical NOT composition"""
        return NotSpecification(self)


class CompositeSpecification(Specification):
    """Base class for composite specifications"""

    pass


class AndSpecification(CompositeSpecification):
    def __init__(self, left: Specification, right: Specification):
        self.left = left
        self.right = right

    def is_satisfied_by(self, candidate: Any) -> bool:
        return self.left.is_satisfied_by(candidate) and self.right.is_satisfied_by(
            candidate
        )

    def reason_for_dissatisfaction(self, candidate: Any) -> Optional[str]:
        left_reason = self.left.reason_for_dissatisfaction(candidate)
        right_reason = self.right.reason_for_dissatisfaction(candidate)

        if left_reason and right_reason:
            return f"{left_reason} AND {right_reason}"
        return left_reason or right_reason


class OrSpecification(CompositeSpecification):
    def __init__(self, left: Specification, right: Specification):
        self.left = left
        self.right = right

    def is_satisfied_by(self, candidate: Any) -> bool:
        return self.left.is_satisfied_by(candidate) or self.right.is_satisfied_by(
            candidate
        )

    def reason_for_dissatisfaction(self, candidate: Any) -> Optional[str]:
        if not self.is_satisfied_by(candidate):
            left_reason = self.left.reason_for_dissatisfaction(candidate)
            right_reason = self.right.reason_for_dissatisfaction(candidate)
            return f"Neither {left_reason} NOR {right_reason}"
        return None


class NotSpecification(CompositeSpecification):
    def __init__(self, spec: Specification):
        self.spec = spec

    def is_satisfied_by(self, candidate: Any) -> bool:
        return not self.spec.is_satisfied_by(candidate)

    def reason_for_dissatisfaction(self, candidate: Any) -> Optional[str]:
        if not self.is_satisfied_by(candidate):
            return f"NOT ({self.spec.reason_for_dissatisfaction(candidate)})"
        return None


# Domain-specific specifications for workflows


class WorkflowNameSpecification(Specification):
    """Ensures workflow has valid name"""

    def __init__(self, limits: WorkflowLimits):
        self.limits = limits

    def is_satisfied_by(self, workflow: Workflow) -> bool:
        return (
            workflow.name
            and workflow.name.strip()
            and len(workflow.name) <= self.limits.MAX_NAME_LENGTH
        )

    def reason_for_dissatisfaction(self, workflow: Workflow) -> Optional[str]:
        if not workflow.name or not workflow.name.strip():
            return "Workflow name is required"
        if len(workflow.name) > self.limits.MAX_NAME_LENGTH:
            return (
                f"Workflow name exceeds maximum length of {self.limits.MAX_NAME_LENGTH}"
            )
        return None


class ComponentCountSpecification(Specification):
    """Ensures workflow has valid component count"""

    def __init__(self, limits: WorkflowLimits):
        self.limits = limits

    def is_satisfied_by(self, workflow: Workflow) -> bool:
        component_count = len(workflow.components) if workflow.components else 0
        return self.limits.validate_component_count(component_count)

    def reason_for_dissatisfaction(self, workflow: Workflow) -> Optional[str]:
        component_count = len(workflow.components) if workflow.components else 0
        if component_count < self.limits.MIN_COMPONENTS:
            return (
                f"Workflow must have at least {self.limits.MIN_COMPONENTS} component(s)"
            )
        if component_count > self.limits.MAX_COMPONENTS:
            return f"Workflow cannot exceed {self.limits.MAX_COMPONENTS} components"
        return None


class ConnectionCountSpecification(Specification):
    """Ensures workflow has valid connection count"""

    def __init__(self, limits: WorkflowLimits):
        self.limits = limits

    def is_satisfied_by(self, workflow: Workflow) -> bool:
        connection_count = len(workflow.connections) if workflow.connections else 0
        return self.limits.validate_connection_count(connection_count)

    def reason_for_dissatisfaction(self, workflow: Workflow) -> Optional[str]:
        connection_count = len(workflow.connections) if workflow.connections else 0
        if connection_count > self.limits.MAX_CONNECTIONS:
            return f"Workflow cannot exceed {self.limits.MAX_CONNECTIONS} connections"
        return None


class CriticalWorkflowSpecification(Specification):
    """Ensures critical workflows meet additional requirements"""

    def is_satisfied_by(self, workflow: Workflow) -> bool:
        if workflow.severity != Severity.CRITICAL:
            return True

        # Critical workflows must have description and monitoring
        return (
            workflow.description
            and len(workflow.description.strip()) >= 50
            and len(workflow.components) >= 2
        )

    def reason_for_dissatisfaction(self, workflow: Workflow) -> Optional[str]:
        if workflow.severity != Severity.CRITICAL:
            return None

        if not workflow.description or len(workflow.description.strip()) < 50:
            return "Critical workflows must have detailed description (minimum 50 characters)"
        if len(workflow.components) < 2:
            return "Critical workflows must have at least 2 components for redundancy"
        return None


@dataclass
class ValidationResult:
    """Result of specification validation"""

    is_valid: bool
    violations: List[str]

    @classmethod
    def success(cls) -> "ValidationResult":
        return cls(is_valid=True, violations=[])

    @classmethod
    def failure(cls, violations: List[str]) -> "ValidationResult":
        return cls(is_valid=False, violations=violations)


class WorkflowValidator:
    """Orchestrates workflow validation using specifications"""

    def __init__(self, limits: WorkflowLimits = WorkflowLimits()):
        self.limits = limits
        self._build_specifications()

    def _build_specifications(self):
        """Build the composite specification for workflow validation"""
        self.specification = (
            WorkflowNameSpecification(self.limits)
            .and_(ComponentCountSpecification(self.limits))
            .and_(ConnectionCountSpecification(self.limits))
            .and_(CriticalWorkflowSpecification())
        )

    def validate(self, workflow: Workflow) -> ValidationResult:
        """Validate workflow against all specifications"""
        violations = []

        # Check each specification individually for detailed feedback
        specs = [
            WorkflowNameSpecification(self.limits),
            ComponentCountSpecification(self.limits),
            ConnectionCountSpecification(self.limits),
            CriticalWorkflowSpecification(),
        ]

        for spec in specs:
            if not spec.is_satisfied_by(workflow):
                reason = spec.reason_for_dissatisfaction(workflow)
                if reason:
                    violations.append(reason)

        if violations:
            return ValidationResult.failure(violations)
        return ValidationResult.success()
