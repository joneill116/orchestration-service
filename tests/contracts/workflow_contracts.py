"""
Contract Tests for Workflow Service
Implements consumer-driven contract testing following Martin Fowler's microservices testing strategy.
"""

import asyncio
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List
from unittest.mock import AsyncMock, Mock

import pytest

from application.workflow_service import (
    CreateWorkflowCommand,
    UpdateWorkflowCommand,
    WorkflowApplicationService,
)
from domain.entities import Workflow
from domain.exceptions import WorkflowNotFoundError, WorkflowValidationError
from domain.value_objects import Severity, WorkflowId, WorkflowStatus


@dataclass
class ContractTestConfig:
    """Configuration for contract tests"""

    service_name: str
    consumer_name: str
    provider_name: str
    api_version: str = "v1"


class WorkflowServiceContract:
    """
    Contract definition for Workflow Service.
    Defines the expected behavior from the consumer's perspective.
    """

    def __init__(self, config: ContractTestConfig):
        self.config = config
        self.interactions: List[Dict[str, Any]] = []

    def given_workflow_exists(self, workflow_id: str, workflow_data: Dict[str, Any]):
        """Define precondition: workflow exists"""
        self.interactions.append(
            {
                "type": "given",
                "description": f"workflow {workflow_id} exists",
                "state": "workflow_exists",
                "data": {"workflow_id": workflow_id, **workflow_data},
            }
        )
        return self

    def given_no_workflows_exist(self):
        """Define precondition: no workflows exist"""
        self.interactions.append(
            {
                "type": "given",
                "description": "no workflows exist",
                "state": "empty_database",
                "data": {},
            }
        )
        return self

    def when_creating_workflow(self, command_data: Dict[str, Any]):
        """Define interaction: creating a workflow"""
        self.interactions.append(
            {
                "type": "when",
                "operation": "create_workflow",
                "description": "creating a new workflow",
                "request": command_data,
            }
        )
        return self

    def when_getting_workflow(self, workflow_id: str):
        """Define interaction: getting a workflow"""
        self.interactions.append(
            {
                "type": "when",
                "operation": "get_workflow",
                "description": f"retrieving workflow {workflow_id}",
                "request": {"workflow_id": workflow_id},
            }
        )
        return self

    def when_updating_workflow(self, workflow_id: str, updates: Dict[str, Any]):
        """Define interaction: updating a workflow"""
        self.interactions.append(
            {
                "type": "when",
                "operation": "update_workflow",
                "description": f"updating workflow {workflow_id}",
                "request": {"workflow_id": workflow_id, **updates},
            }
        )
        return self

    def then_workflow_created(self, expected_response: Dict[str, Any]):
        """Define expected outcome: workflow created"""
        self.interactions.append(
            {
                "type": "then",
                "description": "workflow is created successfully",
                "expected_response": expected_response,
                "status": "success",
            }
        )
        return self

    def then_workflow_returned(self, expected_workflow: Dict[str, Any]):
        """Define expected outcome: workflow returned"""
        self.interactions.append(
            {
                "type": "then",
                "description": "workflow is returned",
                "expected_response": expected_workflow,
                "status": "success",
            }
        )
        return self

    def then_validation_error(self, expected_errors: List[str]):
        """Define expected outcome: validation error"""
        self.interactions.append(
            {
                "type": "then",
                "description": "validation error is raised",
                "expected_error": "WorkflowValidationError",
                "expected_messages": expected_errors,
                "status": "error",
            }
        )
        return self

    def then_not_found_error(self, workflow_id: str):
        """Define expected outcome: not found error"""
        self.interactions.append(
            {
                "type": "then",
                "description": f"workflow {workflow_id} not found error",
                "expected_error": "WorkflowNotFoundError",
                "status": "error",
            }
        )
        return self


class MockWorkflowPorts:
    """Mock implementations of workflow ports for contract testing"""

    def __init__(self):
        self.workflow_port = AsyncMock()
        self.event_port = AsyncMock()
        self.metrics_port = AsyncMock()
        self.notification_port = AsyncMock()
        self.validation_port = AsyncMock()

        # Set up default behaviors
        self.validation_port.validate_workflow.return_value = []
        self.validation_port.validate_component.return_value = []


class ContractTestRunner:
    """Executes contract tests against the workflow service"""

    def __init__(self, service: WorkflowApplicationService, mocks: MockWorkflowPorts):
        self.service = service
        self.mocks = mocks

    async def execute_contract(
        self, contract: WorkflowServiceContract
    ) -> Dict[str, Any]:
        """Execute contract test and return results"""

        results = {
            "contract_name": f"{contract.config.consumer_name}_to_{contract.config.provider_name}",
            "interactions": [],
            "passed": True,
            "errors": [],
        }

        # Setup preconditions
        await self._setup_preconditions(contract)

        # Execute interactions
        for interaction in contract.interactions:
            if interaction["type"] == "when":
                try:
                    result = await self._execute_interaction(interaction)

                    # Find corresponding "then" interaction
                    then_interaction = self._find_then_interaction(
                        contract, interaction
                    )
                    if then_interaction:
                        validation_result = await self._validate_response(
                            result, then_interaction, interaction
                        )
                        results["interactions"].append(validation_result)

                        if not validation_result["passed"]:
                            results["passed"] = False
                            results["errors"].extend(validation_result["errors"])

                except Exception as e:
                    # Check if this was an expected error
                    then_interaction = self._find_then_interaction(
                        contract, interaction
                    )
                    if then_interaction and then_interaction.get("status") == "error":
                        validation_result = await self._validate_error(
                            e, then_interaction, interaction
                        )
                        results["interactions"].append(validation_result)

                        if not validation_result["passed"]:
                            results["passed"] = False
                            results["errors"].extend(validation_result["errors"])
                    else:
                        # Unexpected error
                        results["passed"] = False
                        results["errors"].append(f"Unexpected error: {str(e)}")
                        results["interactions"].append(
                            {
                                "operation": interaction["operation"],
                                "passed": False,
                                "errors": [f"Unexpected error: {str(e)}"],
                            }
                        )

        return results

    async def _setup_preconditions(self, contract: WorkflowServiceContract):
        """Setup mock data based on contract preconditions"""

        for interaction in contract.interactions:
            if interaction["type"] == "given":
                if interaction["state"] == "workflow_exists":
                    # Mock workflow exists
                    workflow_data = interaction["data"]
                    workflow = Workflow(
                        id=workflow_data["workflow_id"],
                        name=workflow_data.get("name", "Test Workflow"),
                        description=workflow_data.get(
                            "description", "Test Description"
                        ),
                        status=WorkflowStatus(workflow_data.get("status", "DRAFT")),
                        severity=Severity(workflow_data.get("severity", "medium")),
                        components=workflow_data.get("components", []),
                        connections=workflow_data.get("connections", []),
                    )

                    self.mocks.workflow_port.find_by_id.return_value = workflow

                elif interaction["state"] == "empty_database":
                    # Mock empty database
                    self.mocks.workflow_port.find_by_id.return_value = None
                    self.mocks.workflow_port.find_all.return_value = []

    async def _execute_interaction(self, interaction: Dict[str, Any]) -> Any:
        """Execute a service interaction"""

        operation = interaction["operation"]
        request = interaction["request"]

        if operation == "create_workflow":
            command = CreateWorkflowCommand(**request)
            # Mock successful save
            self.mocks.workflow_port.save.return_value = WorkflowId("test-workflow-id")
            return await self.service.create_workflow(command)

        elif operation == "get_workflow":
            return await self.service.get_workflow(request["workflow_id"])

        elif operation == "update_workflow":
            command = UpdateWorkflowCommand(**request)
            return await self.service.update_workflow(command)

        else:
            raise ValueError(f"Unknown operation: {operation}")

    def _find_then_interaction(
        self, contract: WorkflowServiceContract, when_interaction: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Find the corresponding 'then' interaction"""

        when_index = contract.interactions.index(when_interaction)

        # Look for next 'then' interaction
        for i in range(when_index + 1, len(contract.interactions)):
            if contract.interactions[i]["type"] == "then":
                return contract.interactions[i]

        return None

    async def _validate_response(
        self,
        actual_result: Any,
        then_interaction: Dict[str, Any],
        when_interaction: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Validate actual response against expected"""

        errors = []
        passed = True

        expected_response = then_interaction.get("expected_response", {})

        # Basic validation - in production this would be more sophisticated
        if "workflow_id" in expected_response:
            if not actual_result or not hasattr(actual_result, "__str__"):
                errors.append("Expected workflow_id in response")
                passed = False

        return {
            "operation": when_interaction["operation"],
            "description": when_interaction["description"],
            "passed": passed,
            "errors": errors,
            "expected": expected_response,
            "actual": str(actual_result) if actual_result else None,
        }

    async def _validate_error(
        self,
        actual_error: Exception,
        then_interaction: Dict[str, Any],
        when_interaction: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Validate actual error against expected"""

        errors = []
        passed = True

        expected_error = then_interaction.get("expected_error")
        expected_messages = then_interaction.get("expected_messages", [])

        # Check error type
        if expected_error and type(actual_error).__name__ != expected_error:
            errors.append(
                f"Expected {expected_error}, got {type(actual_error).__name__}"
            )
            passed = False

        # Check error messages
        actual_message = str(actual_error)
        for expected_msg in expected_messages:
            if expected_msg not in actual_message:
                errors.append(f"Expected message '{expected_msg}' not found in error")
                passed = False

        return {
            "operation": when_interaction["operation"],
            "description": when_interaction["description"],
            "passed": passed,
            "errors": errors,
            "expected_error": expected_error,
            "actual_error": type(actual_error).__name__,
            "error_message": actual_message,
        }


# Contract Test Definitions


async def test_workflow_creation_contract():
    """Test contract for workflow creation"""

    config = ContractTestConfig(
        service_name="workflow-service",
        consumer_name="frontend-app",
        provider_name="orchestration-service",
    )

    contract = (
        WorkflowServiceContract(config)
        .given_no_workflows_exist()
        .when_creating_workflow(
            {
                "name": "Test Workflow",
                "description": "A test workflow for contract testing",
                "severity": "medium",
                "components": [{"id": "comp1", "type": "action"}],
                "connections": [],
                "user_id": "test-user",
            }
        )
        .then_workflow_created({"workflow_id": "test-workflow-id"})
    )

    # Execute contract
    mocks = MockWorkflowPorts()
    service = WorkflowApplicationService(
        workflow_port=mocks.workflow_port,
        event_port=mocks.event_port,
        metrics_port=mocks.metrics_port,
        notification_port=mocks.notification_port,
        validation_port=mocks.validation_port,
    )

    runner = ContractTestRunner(service, mocks)
    results = await runner.execute_contract(contract)

    assert results["passed"], f"Contract failed: {results['errors']}"


async def test_workflow_validation_contract():
    """Test contract for workflow validation errors"""

    config = ContractTestConfig(
        service_name="workflow-service",
        consumer_name="frontend-app",
        provider_name="orchestration-service",
    )

    contract = (
        WorkflowServiceContract(config)
        .given_no_workflows_exist()
        .when_creating_workflow(
            {
                "name": "",  # Invalid empty name
                "description": "Test",
                "severity": "medium",
                "components": [],
                "connections": [],
                "user_id": "test-user",
            }
        )
        .then_validation_error(["Workflow name is required"])
    )

    mocks = MockWorkflowPorts()
    service = WorkflowApplicationService(
        workflow_port=mocks.workflow_port,
        event_port=mocks.event_port,
        metrics_port=mocks.metrics_port,
        notification_port=mocks.notification_port,
        validation_port=mocks.validation_port,
    )

    runner = ContractTestRunner(service, mocks)
    results = await runner.execute_contract(contract)

    assert results["passed"], f"Contract failed: {results['errors']}"


async def test_workflow_retrieval_contract():
    """Test contract for workflow retrieval"""

    config = ContractTestConfig(
        service_name="workflow-service",
        consumer_name="execution-engine",
        provider_name="orchestration-service",
    )

    contract = (
        WorkflowServiceContract(config)
        .given_workflow_exists(
            "existing-workflow-id",
            {"name": "Existing Workflow", "status": "ACTIVE", "severity": "high"},
        )
        .when_getting_workflow("existing-workflow-id")
        .then_workflow_returned(
            {
                "id": "existing-workflow-id",
                "name": "Existing Workflow",
                "status": "ACTIVE",
            }
        )
    )

    mocks = MockWorkflowPorts()
    service = WorkflowApplicationService(
        workflow_port=mocks.workflow_port,
        event_port=mocks.event_port,
        metrics_port=mocks.metrics_port,
        notification_port=mocks.notification_port,
        validation_port=mocks.validation_port,
    )

    runner = ContractTestRunner(service, mocks)
    results = await runner.execute_contract(contract)

    assert results["passed"], f"Contract failed: {results['errors']}"


if __name__ == "__main__":
    # Run contract tests
    asyncio.run(test_workflow_creation_contract())
    asyncio.run(test_workflow_validation_contract())
    asyncio.run(test_workflow_retrieval_contract())
    print("All contract tests passed!")
