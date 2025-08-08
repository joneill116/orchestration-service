"""
Workflow validation logic for orchestration-service
Encapsulates all workflow validation concerns for clarity and reuse.
"""

from domain.specifications import WorkflowValidator
from domain.exceptions import WorkflowValidationError
from domain.value_objects import WorkflowLimits
from domain.entities import Workflow

class WorkflowValidationService:
    def __init__(self, limits: WorkflowLimits = WorkflowLimits()):
        self.validator = WorkflowValidator(limits)

    def validate(self, workflow: Workflow):
        """Validate workflow using specifications pattern."""
        validation_result = self.validator.validate(workflow)
        if not validation_result.is_valid:
            raise WorkflowValidationError(
                workflow.name, violations=validation_result.violations
            )
        return validation_result
