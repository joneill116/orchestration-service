"""
Saga Pattern Implementation for Distributed Transaction Management
Author: World-Class Engineering Team
Purpose: Enterprise-grade saga orchestration with compensating actions,
         timeout handling, and failure recovery patterns.

Following patterns from:
- Chris Richardson (Microservices Patterns)
- Gregor Hohpe (Enterprise Integration Patterns)
- Pat Helland (Life Beyond Distributed Transactions)
"""

import asyncio
import json
import logging
import uuid
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Awaitable, Callable, Dict, List, Optional

# Configure structured logging
logger = logging.getLogger(__name__)


class SagaStatus(Enum):
    """Status of a saga execution."""

    PENDING = "pending"
    RUNNING = "running"
    COMPENSATING = "compensating"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMED_OUT = "timed_out"


class StepStatus(Enum):
    """Status of an individual saga step."""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    COMPENSATING = "compensating"
    COMPENSATED = "compensated"
    COMPENSATION_FAILED = "compensation_failed"


class SagaType(Enum):
    """Type of saga orchestration."""

    ORCHESTRATION = "orchestration"  # Central orchestrator controls the flow
    CHOREOGRAPHY = "choreography"  # Distributed coordination via events


@dataclass
class SagaStep:
    """Represents a single step in a saga."""

    step_id: str
    name: str
    service: str
    action: Callable[..., Awaitable[Any]]
    compensation: Optional[Callable[..., Awaitable[Any]]] = None
    timeout_seconds: int = 30
    retry_count: int = 3
    retry_delay_seconds: int = 1
    prerequisite_steps: List[str] = field(default_factory=list)
    parallel_group: Optional[str] = None  # Steps in same group run in parallel


@dataclass
class SagaStepExecution:
    """Runtime state of a saga step execution."""

    step_id: str
    saga_id: str
    status: StepStatus = StepStatus.PENDING
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    result: Optional[Any] = None
    error: Optional[str] = None
    retry_attempts: int = 0
    compensation_result: Optional[Any] = None
    compensation_error: Optional[str] = None


@dataclass
class SagaDefinition:
    """Definition of a saga workflow."""

    saga_id: str
    name: str
    saga_type: SagaType
    steps: List[SagaStep]
    timeout_seconds: int = 300  # 5 minutes default
    max_retries: int = 3
    enable_parallel_execution: bool = True
    failure_mode: str = "compensate"  # "compensate" or "abort"


@dataclass
class SagaExecution:
    """Runtime state of a saga execution."""

    execution_id: str
    saga_definition: SagaDefinition
    status: SagaStatus = SagaStatus.PENDING
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    current_step: Optional[str] = None
    step_executions: Dict[str, SagaStepExecution] = field(default_factory=dict)
    context: Dict[str, Any] = field(default_factory=dict)  # Shared data between steps
    error: Optional[str] = None
    retry_count: int = 0


class SagaOrchestrator(ABC):
    """Base class for saga orchestrators."""

    @abstractmethod
    async def execute_saga(
        self, saga_definition: SagaDefinition, context: Dict[str, Any] = None
    ) -> SagaExecution:
        """Execute a saga."""
        pass

    @abstractmethod
    async def compensate_saga(self, execution_id: str) -> bool:
        """Compensate a failed saga."""
        pass

    @abstractmethod
    async def get_saga_status(self, execution_id: str) -> Optional[SagaExecution]:
        """Get the status of a saga execution."""
        pass


class LocalSagaOrchestrator(SagaOrchestrator):
    """Local saga orchestrator for single-process sagas."""

    def __init__(self):
        self.executions: Dict[str, SagaExecution] = {}
        self._running_tasks: Dict[str, asyncio.Task] = {}

    async def execute_saga(
        self, saga_definition: SagaDefinition, context: Dict[str, Any] = None
    ) -> SagaExecution:
        """Execute a saga locally."""
        execution_id = str(uuid.uuid4())

        # Create saga execution
        execution = SagaExecution(
            execution_id=execution_id,
            saga_definition=saga_definition,
            context=context or {},
            started_at=datetime.now(timezone.utc),
        )

        # Initialize step executions
        for step in saga_definition.steps:
            execution.step_executions[step.step_id] = SagaStepExecution(
                step_id=step.step_id, saga_id=execution_id
            )

        self.executions[execution_id] = execution

        # Start execution task
        task = asyncio.create_task(self._execute_saga_steps(execution))
        self._running_tasks[execution_id] = task

        return execution

    async def _execute_saga_steps(self, execution: SagaExecution) -> None:
        """Execute saga steps with orchestration logic."""
        try:
            execution.status = SagaStatus.RUNNING

            # Build execution graph
            execution_graph = self._build_execution_graph(execution.saga_definition)

            # Execute steps in topological order with parallelization
            await self._execute_steps_in_order(execution, execution_graph)

            execution.status = SagaStatus.COMPLETED
            execution.completed_at = datetime.now(timezone.utc)
            logger.info(f"Saga {execution.execution_id} completed successfully")

        except Exception as e:
            logger.error(f"Saga {execution.execution_id} failed: {e}")
            execution.status = SagaStatus.FAILED
            execution.error = str(e)
            execution.completed_at = datetime.now(timezone.utc)

            # Start compensation if enabled
            if execution.saga_definition.failure_mode == "compensate":
                await self._compensate_saga(execution)

    def _build_execution_graph(
        self, saga_definition: SagaDefinition
    ) -> Dict[str, List[str]]:
        """Build a dependency graph for step execution."""
        graph = {}

        for step in saga_definition.steps:
            graph[step.step_id] = step.prerequisite_steps.copy()

        return graph

    async def _execute_steps_in_order(
        self, execution: SagaExecution, execution_graph: Dict[str, List[str]]
    ) -> None:
        """Execute steps respecting dependencies and parallel groups."""
        completed_steps = set()
        parallel_groups = {}

        # Group steps by parallel execution group
        for step in execution.saga_definition.steps:
            if step.parallel_group:
                if step.parallel_group not in parallel_groups:
                    parallel_groups[step.parallel_group] = []
                parallel_groups[step.parallel_group].append(step)

        while len(completed_steps) < len(execution.saga_definition.steps):
            # Find steps that can be executed (all prerequisites completed)
            ready_steps = []

            for step in execution.saga_definition.steps:
                if step.step_id not in completed_steps and all(
                    prereq in completed_steps
                    for prereq in execution_graph[step.step_id]
                ):
                    ready_steps.append(step)

            if not ready_steps:
                raise RuntimeError(
                    "No steps ready to execute - possible circular dependency"
                )

            # Execute ready steps, parallelizing within groups
            if execution.saga_definition.enable_parallel_execution:
                await self._execute_parallel_steps(execution, ready_steps)
            else:
                for step in ready_steps:
                    await self._execute_single_step(execution, step)

            # Mark steps as completed
            for step in ready_steps:
                step_execution = execution.step_executions[step.step_id]
                if step_execution.status == StepStatus.COMPLETED:
                    completed_steps.add(step.step_id)
                else:
                    # Step failed, trigger saga failure
                    raise RuntimeError(
                        f"Step {step.step_id} failed: {step_execution.error}"
                    )

    async def _execute_parallel_steps(
        self, execution: SagaExecution, steps: List[SagaStep]
    ) -> None:
        """Execute steps in parallel where possible."""
        # Group by parallel group
        groups = {}
        ungrouped = []

        for step in steps:
            if step.parallel_group:
                if step.parallel_group not in groups:
                    groups[step.parallel_group] = []
                groups[step.parallel_group].append(step)
            else:
                ungrouped.append(step)

        # Create tasks for parallel execution
        tasks = []

        # Execute ungrouped steps in parallel
        for step in ungrouped:
            task = asyncio.create_task(self._execute_single_step(execution, step))
            tasks.append(task)

        # Execute grouped steps in parallel within each group
        for group_name, group_steps in groups.items():
            for step in group_steps:
                task = asyncio.create_task(self._execute_single_step(execution, step))
                tasks.append(task)

        # Wait for all tasks to complete
        await asyncio.gather(*tasks)

    async def _execute_single_step(
        self, execution: SagaExecution, step: SagaStep
    ) -> None:
        """Execute a single saga step with retry logic."""
        step_execution = execution.step_executions[step.step_id]
        step_execution.status = StepStatus.RUNNING
        step_execution.started_at = datetime.now(timezone.utc)

        execution.current_step = step.step_id

        for attempt in range(step.retry_count + 1):
            try:
                # Create timeout for step execution
                timeout = step.timeout_seconds
                result = await asyncio.wait_for(
                    step.action(execution.context), timeout=timeout
                )

                step_execution.result = result
                step_execution.status = StepStatus.COMPLETED
                step_execution.completed_at = datetime.now(timezone.utc)

                logger.info(f"Step {step.step_id} completed successfully")
                return

            except asyncio.TimeoutError:
                error_msg = f"Step {step.step_id} timed out after {timeout} seconds"
                logger.warning(error_msg)
                step_execution.error = error_msg
                step_execution.retry_attempts = attempt + 1

                if attempt < step.retry_count:
                    await asyncio.sleep(step.retry_delay_seconds)
                    continue
                else:
                    step_execution.status = StepStatus.FAILED
                    raise RuntimeError(error_msg)

            except Exception as e:
                error_msg = f"Step {step.step_id} failed: {str(e)}"
                logger.warning(error_msg)
                step_execution.error = error_msg
                step_execution.retry_attempts = attempt + 1

                if attempt < step.retry_count:
                    await asyncio.sleep(step.retry_delay_seconds)
                    continue
                else:
                    step_execution.status = StepStatus.FAILED
                    raise RuntimeError(error_msg)

    async def _compensate_saga(self, execution: SagaExecution) -> None:
        """Compensate a failed saga by running compensation actions."""
        execution.status = SagaStatus.COMPENSATING
        logger.info(f"Starting compensation for saga {execution.execution_id}")

        # Find completed steps that need compensation (in reverse order)
        completed_steps = [
            step
            for step in reversed(execution.saga_definition.steps)
            if (
                execution.step_executions[step.step_id].status == StepStatus.COMPLETED
                and step.compensation is not None
            )
        ]

        compensation_failures = []

        for step in completed_steps:
            step_execution = execution.step_executions[step.step_id]
            step_execution.status = StepStatus.COMPENSATING

            try:
                result = await asyncio.wait_for(
                    step.compensation(execution.context, step_execution.result),
                    timeout=step.timeout_seconds,
                )

                step_execution.compensation_result = result
                step_execution.status = StepStatus.COMPENSATED
                logger.info(f"Compensated step {step.step_id} successfully")

            except Exception as e:
                error_msg = f"Compensation failed for step {step.step_id}: {str(e)}"
                logger.error(error_msg)
                step_execution.compensation_error = error_msg
                step_execution.status = StepStatus.COMPENSATION_FAILED
                compensation_failures.append(error_msg)

        if compensation_failures:
            execution.status = SagaStatus.FAILED
            execution.error = (
                f"Compensation failures: {'; '.join(compensation_failures)}"
            )
            logger.error(f"Saga {execution.execution_id} compensation failed")
        else:
            execution.status = SagaStatus.CANCELLED
            logger.info(f"Saga {execution.execution_id} compensated successfully")

    async def compensate_saga(self, execution_id: str) -> bool:
        """Manually trigger saga compensation."""
        execution = self.executions.get(execution_id)
        if not execution:
            return False

        await self._compensate_saga(execution)
        return execution.status == SagaStatus.CANCELLED

    async def get_saga_status(self, execution_id: str) -> Optional[SagaExecution]:
        """Get the current status of a saga."""
        return self.executions.get(execution_id)


class SagaBuilder:
    """Builder for creating saga definitions with fluent API."""

    def __init__(self, name: str):
        self.name = name
        self.saga_type = SagaType.ORCHESTRATION
        self.steps: List[SagaStep] = []
        self.timeout_seconds = 300
        self.max_retries = 3
        self.enable_parallel = True
        self.failure_mode = "compensate"

    def with_orchestration(self) -> "SagaBuilder":
        """Use orchestration-based saga."""
        self.saga_type = SagaType.ORCHESTRATION
        return self

    def with_choreography(self) -> "SagaBuilder":
        """Use choreography-based saga."""
        self.saga_type = SagaType.CHOREOGRAPHY
        return self

    def with_timeout(self, seconds: int) -> "SagaBuilder":
        """Set saga timeout."""
        self.timeout_seconds = seconds
        return self

    def with_retries(self, max_retries: int) -> "SagaBuilder":
        """Set max retry count."""
        self.max_retries = max_retries
        return self

    def with_sequential_execution(self) -> "SagaBuilder":
        """Disable parallel execution."""
        self.enable_parallel = False
        return self

    def with_abort_on_failure(self) -> "SagaBuilder":
        """Abort on failure instead of compensating."""
        self.failure_mode = "abort"
        return self

    def add_step(
        self,
        step_id: str,
        name: str,
        service: str,
        action: Callable[..., Awaitable[Any]],
        compensation: Optional[Callable[..., Awaitable[Any]]] = None,
    ) -> "SagaBuilder":
        """Add a step to the saga."""
        step = SagaStep(
            step_id=step_id,
            name=name,
            service=service,
            action=action,
            compensation=compensation,
        )
        self.steps.append(step)
        return self

    def add_parallel_step(
        self,
        step_id: str,
        name: str,
        service: str,
        action: Callable[..., Awaitable[Any]],
        parallel_group: str,
        compensation: Optional[Callable[..., Awaitable[Any]]] = None,
    ) -> "SagaBuilder":
        """Add a step that can run in parallel with others in the same group."""
        step = SagaStep(
            step_id=step_id,
            name=name,
            service=service,
            action=action,
            compensation=compensation,
            parallel_group=parallel_group,
        )
        self.steps.append(step)
        return self

    def add_dependent_step(
        self,
        step_id: str,
        name: str,
        service: str,
        action: Callable[..., Awaitable[Any]],
        depends_on: List[str],
        compensation: Optional[Callable[..., Awaitable[Any]]] = None,
    ) -> "SagaBuilder":
        """Add a step with prerequisites."""
        step = SagaStep(
            step_id=step_id,
            name=name,
            service=service,
            action=action,
            compensation=compensation,
            prerequisite_steps=depends_on,
        )
        self.steps.append(step)
        return self

    def build(self) -> SagaDefinition:
        """Build the saga definition."""
        return SagaDefinition(
            saga_id=str(uuid.uuid4()),
            name=self.name,
            saga_type=self.saga_type,
            steps=self.steps,
            timeout_seconds=self.timeout_seconds,
            max_retries=self.max_retries,
            enable_parallel_execution=self.enable_parallel,
            failure_mode=self.failure_mode,
        )


# --- Domain Service Stubs ---
class ResourceService:
    async def reserve_resources(self, workflow_id: str) -> Dict[str, Any]:
        logger.info(f"[ResourceService] Reserving resources for workflow {workflow_id}")
        await asyncio.sleep(0.1)
        resource_id = str(uuid.uuid4())
        return {"resource_id": resource_id, "reserved_at": datetime.now(timezone.utc)}

    async def release_resources(self, resource_id: str) -> None:
        logger.info(f"[ResourceService] Releasing resources: {resource_id}")
        await asyncio.sleep(0.1)


class NotificationService:
    async def send_workflow_start(
        self, workflow_id: str, user_id: str
    ) -> Dict[str, Any]:
        logger.info(
            f"[NotificationService] Sending start notification for workflow {workflow_id} to user {user_id}"
        )
        await asyncio.sleep(0.05)
        return {"notification_sent": True}


class AuditService:
    async def log_workflow_start(self, workflow_id: str) -> Dict[str, Any]:
        logger.info(f"[AuditService] Logging workflow start: {workflow_id}")
        await asyncio.sleep(0.05)
        return {"logged": True}


class WorkflowDomainService:
    async def validate_workflow(self, workflow_id: str, user_id: str) -> Dict[str, Any]:
        logger.info(
            f"[WorkflowDomainService] Validating workflow {workflow_id} for user {user_id}"
        )
        await asyncio.sleep(0.1)
        return {"validated": True, "workflow_definition": {"name": "Sample Workflow"}}

    async def execute_workflow_steps(self, workflow_id: str) -> Dict[str, Any]:
        logger.info(
            f"[WorkflowDomainService] Executing workflow steps for {workflow_id}"
        )
        await asyncio.sleep(0.5)
        return {
            "execution_result": "success",
            "output": {"result": "workflow completed"},
        }

    async def finalize_workflow(self, workflow_id: str) -> Dict[str, Any]:
        logger.info(f"[WorkflowDomainService] Finalizing workflow {workflow_id}")
        await asyncio.sleep(0.1)
        return {"finalized": True, "completed_at": datetime.now(timezone.utc)}

    async def compensate_validation(self, workflow_id: str) -> None:
        logger.info("[WorkflowDomainService] Compensation for validation (no-op)")

    async def compensate_workflow_execution(self, workflow_id: str) -> None:
        logger.info(
            f"[WorkflowDomainService] Compensating workflow execution for {workflow_id}"
        )
        await asyncio.sleep(0.1)


# --- Refactored WorkflowExecutionSaga ---
class WorkflowExecutionSaga:
    """Example saga for workflow execution with distributed services (refactored for domain service delegation)."""

    def __init__(self, orchestrator: SagaOrchestrator):
        self.orchestrator = orchestrator
        self.resource_service = ResourceService()
        self.notification_service = NotificationService()
        self.audit_service = AuditService()
        self.workflow_service = WorkflowDomainService()

    async def execute_workflow(self, workflow_id: str, user_id: str) -> SagaExecution:
        saga = (
            SagaBuilder("workflow_execution")
            .with_timeout(600)
            .add_step(
                "validate_workflow",
                "Validate Workflow",
                "metadata-service",
                self._validate_workflow,
                self._compensate_validation,
            )
            .add_step(
                "reserve_resources",
                "Reserve Resources",
                "orchestration-service",
                self._reserve_resources,
                self._release_resources,
            )
            .add_parallel_step(
                "notify_start",
                "Notify Start",
                "notification-service",
                self._notify_workflow_start,
                parallel_group="notifications",
            )
            .add_parallel_step(
                "log_start",
                "Log Start",
                "audit-service",
                self._log_workflow_start,
                parallel_group="notifications",
            )
            .add_dependent_step(
                "execute_steps",
                "Execute Workflow Steps",
                "orchestration-service",
                self._execute_workflow_steps,
                self._compensate_workflow_execution,
                depends_on=["validate_workflow", "reserve_resources"],
            )
            .add_step(
                "finalize_workflow",
                "Finalize Workflow",
                "orchestration-service",
                self._finalize_workflow,
            )
            .build()
        )

        context = {
            "workflow_id": workflow_id,
            "user_id": user_id,
            "start_time": datetime.now(timezone.utc),
        }
        return await self.orchestrator.execute_saga(saga, context)

    # --- Step Methods Delegating to Services ---
    async def _validate_workflow(self, context: Dict[str, Any]) -> Dict[str, Any]:
        return await self.workflow_service.validate_workflow(
            context["workflow_id"], context["user_id"]
        )

    async def _compensate_validation(
        self, context: Dict[str, Any], result: Any
    ) -> None:
        await self.workflow_service.compensate_validation(context["workflow_id"])

    async def _reserve_resources(self, context: Dict[str, Any]) -> Dict[str, Any]:
        result = await self.resource_service.reserve_resources(context["workflow_id"])
        context["resource_id"] = result["resource_id"]
        return result

    async def _release_resources(self, context: Dict[str, Any], result: Any) -> None:
        resource_id = result.get("resource_id")
        if resource_id:
            await self.resource_service.release_resources(resource_id)

    async def _notify_workflow_start(self, context: Dict[str, Any]) -> Dict[str, Any]:
        return await self.notification_service.send_workflow_start(
            context["workflow_id"], context["user_id"]
        )

    async def _log_workflow_start(self, context: Dict[str, Any]) -> Dict[str, Any]:
        return await self.audit_service.log_workflow_start(context["workflow_id"])

    async def _execute_workflow_steps(self, context: Dict[str, Any]) -> Dict[str, Any]:
        return await self.workflow_service.execute_workflow_steps(
            context["workflow_id"]
        )

    async def _compensate_workflow_execution(
        self, context: Dict[str, Any], result: Any
    ) -> None:
        await self.workflow_service.compensate_workflow_execution(
            context["workflow_id"]
        )

    async def _finalize_workflow(self, context: Dict[str, Any]) -> Dict[str, Any]:
        return await self.workflow_service.finalize_workflow(context["workflow_id"])


# Example usage
async def main():
    """Example of using the saga pattern."""
    # Create orchestrator
    orchestrator = LocalSagaOrchestrator()

    # Create workflow saga
    workflow_saga = WorkflowExecutionSaga(orchestrator)

    # Execute workflow
    execution = await workflow_saga.execute_workflow("workflow_123", "user_456")

    # Monitor execution
    while execution.status in [
        SagaStatus.PENDING,
        SagaStatus.RUNNING,
        SagaStatus.COMPENSATING,
    ]:
        await asyncio.sleep(0.1)
        execution = await orchestrator.get_saga_status(execution.execution_id)

    print(f"Saga completed with status: {execution.status}")

    # Print step details
    for step_id, step_execution in execution.step_executions.items():
        print(f"Step {step_id}: {step_execution.status}")
        if step_execution.error:
            print(f"  Error: {step_execution.error}")


if __name__ == "__main__":
    # Configure logging
    logging.basicConfig(level=logging.INFO)

    # Run example
    asyncio.run(main())
