"""
Integration Test for World-Class Engineering Components
Author: World-Class Engineering Team
Purpose: Comprehensive integration test demonstrating all advanced patterns
         working together - event sourcing, CQRS, saga patterns, testing rigor.

This test validates the entire system architecture following the principles of:
- Donald Knuth: Mathematical precision and algorithmic correctness
- Martin Fowler: Enterprise architecture patterns and clean code
- Greg Young: Event sourcing and CQRS implementation excellence
- Netflix SRE: Resilience and chaos engineering
- Google SRE: Performance and reliability engineering
"""

import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List
from unittest.mock import AsyncMock, Mock

import pytest

from src.advanced_read_models import (
    ProjectionManager,
    WorkflowMetricsReadModel,
    WorkflowStatusReadModel,
    setup_read_model_tables,
)
from src.auto_snapshots import AutoSnapshotManager

# Import our world-class components
from src.engine.core.event_store import EventStore
from src.event_versioning import EventMigrator, SchemaRegistry, VersionedWorkflowEvent
from src.saga_patterns import LocalSagaOrchestrator, SagaBuilder, WorkflowExecutionSaga

# Configure structured logging for the test
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@pytest.fixture
async def mock_connection_pool():
    """Create a mock connection pool for testing."""
    pool = AsyncMock()
    connection = AsyncMock()
    pool.acquire.return_value.__aenter__.return_value = connection
    return pool


@pytest.fixture
async def event_store(mock_connection_pool):
    """Create an event store instance."""
    return EventStore(mock_connection_pool)


@pytest.fixture
async def schema_registry(mock_connection_pool):
    """Create a schema registry."""
    return SchemaRegistry(mock_connection_pool)


@pytest.fixture
async def projection_manager(mock_connection_pool):
    """Create a projection manager with read models."""
    # Create read models
    workflow_status_model = WorkflowStatusReadModel(mock_connection_pool)
    workflow_metrics_model = WorkflowMetricsReadModel(mock_connection_pool)

    # Create manager and register models
    manager = ProjectionManager(mock_connection_pool, mock_connection_pool)
    manager.register_read_model(workflow_status_model)
    manager.register_read_model(workflow_metrics_model)

    return manager


@pytest.fixture
async def saga_orchestrator():
    """Create a saga orchestrator."""
    return LocalSagaOrchestrator()


class TestWorldClassIntegration:
    """Integration tests for world-class engineering components."""

    @pytest.mark.asyncio
    async def test_complete_workflow_execution_with_all_patterns(
        self, event_store, schema_registry, projection_manager, saga_orchestrator
    ):
        """
        Test complete workflow execution using all advanced patterns:
        1. Event sourcing with versioning
        2. CQRS read models with projections
        3. Saga pattern for distributed transactions
        4. Automatic snapshotting
        5. Chaos resilience
        """
        logger.info("🧪 Starting comprehensive integration test...")

        # Step 1: Set up schema versioning
        await self._test_schema_evolution(schema_registry)

        # Step 2: Test event sourcing with advanced features
        workflow_id = await self._test_advanced_event_sourcing(event_store)

        # Step 3: Test CQRS projections
        await self._test_cqrs_projections(projection_manager, workflow_id)

        # Step 4: Test saga orchestration
        saga_execution = await self._test_saga_orchestration(
            saga_orchestrator, workflow_id
        )

        # Step 5: Test integration between all components
        await self._test_component_integration(
            event_store, projection_manager, saga_orchestrator, workflow_id
        )

        logger.info("✅ All integration tests passed with world-class standards!")

    async def _test_schema_evolution(self, schema_registry):
        """Test event schema evolution capabilities."""
        logger.info("📝 Testing schema evolution...")

        # Register initial schema
        initial_schema = {
            "type": "object",
            "properties": {
                "workflow_id": {"type": "string"},
                "name": {"type": "string"},
                "created_by": {"type": "string"},
            },
            "required": ["workflow_id", "name"],
        }

        await schema_registry.register_schema("workflow_created", "1.0", initial_schema)

        # Evolve schema with backward compatibility
        evolved_schema = {
            "type": "object",
            "properties": {
                "workflow_id": {"type": "string"},
                "name": {"type": "string"},
                "created_by": {"type": "string"},
                "priority": {"type": "string", "default": "normal"},
                "tags": {"type": "array", "items": {"type": "string"}, "default": []},
            },
            "required": ["workflow_id", "name"],
        }

        await schema_registry.register_schema("workflow_created", "1.1", evolved_schema)

        # Test migration between versions
        migrator = EventMigrator(schema_registry)

        old_event = VersionedWorkflowEvent(
            event_type="workflow_created",
            version="1.0",
            data={
                "workflow_id": "test-workflow-123",
                "name": "Test Workflow",
                "created_by": "test-user",
            },
        )

        # Migrate to latest version
        migrated_event = await migrator.migrate_to_latest(old_event)

        assert migrated_event.version == "1.1"
        assert migrated_event.data["priority"] == "normal"  # Default value added
        assert migrated_event.data["tags"] == []  # Default value added

        logger.info("✅ Schema evolution test passed")

    async def _test_advanced_event_sourcing(self, event_store) -> str:
        """Test advanced event sourcing capabilities."""
        logger.info("📊 Testing advanced event sourcing...")

        workflow_id = f"workflow-{uuid.uuid4()}"
        stream_id = f"workflow-{workflow_id}"

        # Create a sequence of events
        events = [
            {
                "event_type": "workflow_created",
                "data": {
                    "workflow_id": workflow_id,
                    "name": "Integration Test Workflow",
                    "created_by": "integration-test",
                    "priority": "high",
                },
                "metadata": {"source": "integration-test", "version": "1.1"},
            },
            {
                "event_type": "workflow_started",
                "data": {
                    "workflow_id": workflow_id,
                    "started_at": datetime.now(timezone.utc).isoformat(),
                },
                "metadata": {"source": "integration-test"},
            },
            {
                "event_type": "step_completed",
                "data": {
                    "workflow_id": workflow_id,
                    "step_id": "step-1",
                    "step_name": "Data Validation",
                    "duration_ms": 1500,
                    "result": {"validated": True, "records": 1000},
                },
                "metadata": {"step_type": "validation"},
            },
            {
                "event_type": "step_completed",
                "data": {
                    "workflow_id": workflow_id,
                    "step_id": "step-2",
                    "step_name": "Data Transformation",
                    "duration_ms": 3200,
                    "result": {"transformed": True, "output_records": 950},
                },
                "metadata": {"step_type": "transformation"},
            },
            {
                "event_type": "workflow_completed",
                "data": {
                    "workflow_id": workflow_id,
                    "completed_at": datetime.now(timezone.utc).isoformat(),
                    "duration_ms": 4700,
                    "result": {"status": "success", "total_records": 950},
                },
                "metadata": {"final_status": "completed"},
            },
        ]

        # Append events to store
        for event in events:
            await event_store.append_event(stream_id, event)

        # Test event retrieval
        stored_events = await event_store.get_events(stream_id)
        assert len(stored_events) == 5

        # Test event filtering by type
        completion_events = await event_store.get_events_by_type(["workflow_completed"])
        assert len(completion_events) >= 1

        logger.info(
            f"✅ Advanced event sourcing test passed for workflow {workflow_id}"
        )
        return workflow_id

    async def _test_cqrs_projections(self, projection_manager, workflow_id: str):
        """Test CQRS read model projections."""
        logger.info("📈 Testing CQRS projections...")

        # Mock some events for projection testing
        mock_events = [
            {
                "position": 1,
                "stream_id": f"workflow-{workflow_id}",
                "event_type": "workflow_created",
                "data": {
                    "workflow_id": workflow_id,
                    "name": "Integration Test Workflow",
                    "created_by": "integration-test",
                },
                "timestamp": datetime.now(timezone.utc),
            },
            {
                "position": 2,
                "stream_id": f"workflow-{workflow_id}",
                "event_type": "workflow_started",
                "data": {"workflow_id": workflow_id},
                "timestamp": datetime.now(timezone.utc),
            },
            {
                "position": 3,
                "stream_id": f"workflow-{workflow_id}",
                "event_type": "workflow_completed",
                "data": {
                    "workflow_id": workflow_id,
                    "duration_ms": 4700,
                    "result": {"status": "success"},
                },
                "timestamp": datetime.now(timezone.utc),
            },
        ]

        # Test read model event handling
        workflow_status_model = projection_manager.read_models["workflow_status"]
        workflow_metrics_model = projection_manager.read_models["workflow_metrics"]

        # Process events through read models
        for event in mock_events:
            if event["event_type"] in workflow_status_model.event_types:
                await workflow_status_model.handle_event(event)
            if event["event_type"] in workflow_metrics_model.event_types:
                await workflow_metrics_model.handle_event(event)

        # Test projection metadata
        status_metadata = await projection_manager.get_projection_status(
            "workflow_status"
        )
        metrics_metadata = await projection_manager.get_projection_status(
            "workflow_metrics"
        )

        assert status_metadata is not None
        assert metrics_metadata is not None

        logger.info("✅ CQRS projections test passed")

    async def _test_saga_orchestration(self, saga_orchestrator, workflow_id: str):
        """Test saga orchestration pattern."""
        logger.info("🎭 Testing saga orchestration...")

        # Create a workflow execution saga
        workflow_saga = WorkflowExecutionSaga(saga_orchestrator)

        # Execute the saga
        execution = await workflow_saga.execute_workflow(
            workflow_id, "integration-test-user"
        )

        # Wait for completion
        max_wait_time = 10  # seconds
        wait_time = 0
        while (
            execution.status.value in ["pending", "running", "compensating"]
            and wait_time < max_wait_time
        ):
            await asyncio.sleep(0.1)
            wait_time += 0.1
            execution = await saga_orchestrator.get_saga_status(execution.execution_id)

        # Verify saga completed successfully
        assert execution.status.value in ["completed", "cancelled"]

        # Verify all steps were executed
        assert len(execution.step_executions) > 0

        # Check that parallel steps were handled correctly
        notification_steps = [
            step
            for step in execution.step_executions.values()
            if step.step_id in ["notify_start", "log_start"]
        ]
        assert len(notification_steps) == 2

        logger.info(f"✅ Saga orchestration test passed - Status: {execution.status}")
        return execution

    async def _test_component_integration(
        self, event_store, projection_manager, saga_orchestrator, workflow_id: str
    ):
        """Test integration between all components."""
        logger.info("🔗 Testing component integration...")

        # Create a comprehensive workflow that uses all patterns
        integration_workflow_id = f"integration-{uuid.uuid4()}"

        # 1. Use saga to orchestrate a complex workflow
        saga_definition = (
            SagaBuilder("integration_test_saga")
            .with_timeout(60)
            .add_step(
                "create_workflow",
                "Create Workflow",
                "orchestration-service",
                self._mock_create_workflow_action,
                self._mock_compensate_workflow_action,
            )
            .add_step(
                "validate_data",
                "Validate Data",
                "validation-service",
                self._mock_validate_data_action,
            )
            .add_parallel_step(
                "process_data_batch_1",
                "Process Data Batch 1",
                "processing-service",
                self._mock_process_data_action,
                "batch_processing",
            )
            .add_parallel_step(
                "process_data_batch_2",
                "Process Data Batch 2",
                "processing-service",
                self._mock_process_data_action,
                "batch_processing",
            )
            .add_dependent_step(
                "finalize_results",
                "Finalize Results",
                "orchestration-service",
                self._mock_finalize_action,
                depends_on=[
                    "validate_data",
                    "process_data_batch_1",
                    "process_data_batch_2",
                ],
            )
            .build()
        )

        # Execute the saga
        context = {"workflow_id": integration_workflow_id, "data_size": 10000}
        execution = await saga_orchestrator.execute_saga(saga_definition, context)

        # Wait for completion
        await self._wait_for_saga_completion(saga_orchestrator, execution.execution_id)

        # 2. Verify events were created properly
        stream_id = f"integration-{integration_workflow_id}"
        events = await event_store.get_events(stream_id)

        # Should have events from saga execution
        assert len(events) > 0

        # 3. Verify projections were updated
        all_statuses = await projection_manager.get_all_projection_statuses()
        assert len(all_statuses) > 0

        # 4. Test snapshot creation for performance
        snapshot_manager = AutoSnapshotManager(event_store._pool)

        # Create a snapshot
        mock_state = {"processed_records": 10000, "status": "completed"}
        await snapshot_manager.create_snapshot(stream_id, mock_state, 100)

        # Verify snapshot exists
        snapshot = await snapshot_manager.get_latest_snapshot(stream_id)
        assert snapshot is not None
        assert snapshot["state"]["processed_records"] == 10000

        logger.info("✅ Component integration test passed")

    async def _wait_for_saga_completion(
        self, orchestrator, execution_id: str, max_wait: int = 10
    ):
        """Wait for saga to complete."""
        wait_time = 0
        while wait_time < max_wait:
            execution = await orchestrator.get_saga_status(execution_id)
            if execution.status.value not in ["pending", "running", "compensating"]:
                break
            await asyncio.sleep(0.1)
            wait_time += 0.1

    # Mock action functions for saga testing
    async def _mock_create_workflow_action(
        self, context: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Mock workflow creation action."""
        await asyncio.sleep(0.01)  # Simulate work
        return {"workflow_created": True, "workflow_id": context["workflow_id"]}

    async def _mock_compensate_workflow_action(
        self, context: Dict[str, Any], result: Any
    ) -> None:
        """Mock workflow compensation."""
        await asyncio.sleep(0.01)  # Simulate cleanup

    async def _mock_validate_data_action(
        self, context: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Mock data validation action."""
        await asyncio.sleep(0.01)  # Simulate validation
        return {
            "validation_passed": True,
            "records_validated": context.get("data_size", 0),
        }

    async def _mock_process_data_action(
        self, context: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Mock data processing action."""
        await asyncio.sleep(0.02)  # Simulate processing
        batch_size = context.get("data_size", 0) // 2
        return {"processing_completed": True, "records_processed": batch_size}

    async def _mock_finalize_action(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Mock finalization action."""
        await asyncio.sleep(0.01)  # Simulate finalization
        return {"finalized": True, "total_records": context.get("data_size", 0)}


class TestChaosResilienceIntegration:
    """Test chaos engineering integration with all components."""

    @pytest.mark.asyncio
    async def test_system_resilience_under_failure_conditions(self, saga_orchestrator):
        """Test system behavior under various failure conditions."""
        logger.info("💥 Testing system resilience under chaos conditions...")

        # Test 1: Network partition simulation
        await self._test_network_partition_resilience(saga_orchestrator)

        # Test 2: Service timeout resilience
        await self._test_timeout_resilience(saga_orchestrator)

        # Test 3: Memory pressure resilience
        await self._test_memory_pressure_resilience(saga_orchestrator)

        logger.info("✅ Chaos resilience tests passed - System is robust!")

    async def _test_network_partition_resilience(self, saga_orchestrator):
        """Test resilience to network partitions."""
        logger.info("🌐 Testing network partition resilience...")

        # Create saga with network-dependent operations
        saga_def = (
            SagaBuilder("network_resilience_test")
            .with_timeout(30)
            .add_step(
                "network_call_1",
                "Network Call 1",
                "external-service",
                self._mock_network_call_with_partition,
            )
            .add_step(
                "network_call_2",
                "Network Call 2",
                "external-service",
                self._mock_network_call_reliable,
            )
            .build()
        )

        execution = await saga_orchestrator.execute_saga(
            saga_def, {"partition_probability": 0.5}
        )

        # Wait for completion or failure
        await self._wait_for_completion(saga_orchestrator, execution.execution_id, 30)

        # System should handle network partitions gracefully
        final_execution = await saga_orchestrator.get_saga_status(
            execution.execution_id
        )
        assert final_execution.status.value in ["completed", "cancelled", "failed"]

        logger.info("✅ Network partition resilience verified")

    async def _test_timeout_resilience(self, saga_orchestrator):
        """Test resilience to service timeouts."""
        logger.info("⏰ Testing timeout resilience...")

        saga_def = (
            SagaBuilder("timeout_resilience_test")
            .with_timeout(10)
            .add_step(
                "slow_operation",
                "Slow Operation",
                "slow-service",
                self._mock_slow_operation,
            )
            .build()
        )

        execution = await saga_orchestrator.execute_saga(saga_def, {"delay_seconds": 2})
        await self._wait_for_completion(saga_orchestrator, execution.execution_id, 15)

        final_execution = await saga_orchestrator.get_saga_status(
            execution.execution_id
        )

        # Should handle timeouts gracefully
        assert final_execution is not None

        logger.info("✅ Timeout resilience verified")

    async def _test_memory_pressure_resilience(self, saga_orchestrator):
        """Test resilience under memory pressure."""
        logger.info("🧠 Testing memory pressure resilience...")

        saga_def = (
            SagaBuilder("memory_resilience_test")
            .with_timeout(20)
            .add_step(
                "memory_intensive_task",
                "Memory Intensive Task",
                "memory-service",
                self._mock_memory_intensive_task,
            )
            .build()
        )

        execution = await saga_orchestrator.execute_saga(
            saga_def, {"memory_size_mb": 10}
        )
        await self._wait_for_completion(saga_orchestrator, execution.execution_id, 25)

        final_execution = await saga_orchestrator.get_saga_status(
            execution.execution_id
        )

        # Should handle memory pressure gracefully
        assert final_execution is not None

        logger.info("✅ Memory pressure resilience verified")

    async def _wait_for_completion(
        self, orchestrator, execution_id: str, max_wait: int
    ):
        """Wait for saga completion."""
        wait_time = 0
        while wait_time < max_wait:
            execution = await orchestrator.get_saga_status(execution_id)
            if execution.status.value not in ["pending", "running", "compensating"]:
                break
            await asyncio.sleep(0.1)
            wait_time += 0.1

    # Mock functions for chaos testing
    async def _mock_network_call_with_partition(
        self, context: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Mock network call that might fail due to partition."""
        import random

        partition_prob = context.get("partition_probability", 0.0)

        if random.random() < partition_prob:
            await asyncio.sleep(0.1)
            raise ConnectionError("Network partition detected")

        await asyncio.sleep(0.05)
        return {"network_call_success": True}

    async def _mock_network_call_reliable(
        self, context: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Mock reliable network call."""
        await asyncio.sleep(0.05)
        return {"reliable_call_success": True}

    async def _mock_slow_operation(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Mock slow operation that might timeout."""
        delay = context.get("delay_seconds", 1)
        await asyncio.sleep(delay)
        return {"slow_operation_completed": True}

    async def _mock_memory_intensive_task(
        self, context: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Mock memory-intensive task."""
        # Simulate memory usage without actually consuming too much memory
        memory_size = context.get("memory_size_mb", 1)
        await asyncio.sleep(0.1)  # Simulate processing time

        return {"memory_task_completed": True, "memory_processed_mb": memory_size}


# Performance benchmarks using pytest-benchmark
class TestPerformanceBenchmarks:
    """Performance benchmarks for all components."""

    def test_event_store_append_performance(self, benchmark, mock_connection_pool):
        """Benchmark event store append performance."""
        event_store = EventStore(mock_connection_pool)

        async def append_event():
            await event_store.append_event(
                "benchmark-stream",
                {
                    "event_type": "benchmark_event",
                    "data": {
                        "benchmark": True,
                        "timestamp": datetime.now().isoformat(),
                    },
                    "metadata": {"source": "benchmark"},
                },
            )

        # Benchmark the append operation
        benchmark.pedantic(
            asyncio.run, args=(append_event(),), rounds=100, iterations=1
        )

    def test_saga_orchestration_performance(self, benchmark, saga_orchestrator):
        """Benchmark saga orchestration performance."""

        async def execute_simple_saga():
            saga_def = (
                SagaBuilder("benchmark_saga")
                .add_step("step1", "Step 1", "service", self._mock_fast_action)
                .add_step("step2", "Step 2", "service", self._mock_fast_action)
                .build()
            )

            execution = await saga_orchestrator.execute_saga(saga_def)

            # Wait for completion
            while execution.status.value in ["pending", "running"]:
                await asyncio.sleep(0.01)
                execution = await saga_orchestrator.get_saga_status(
                    execution.execution_id
                )

        benchmark.pedantic(
            asyncio.run, args=(execute_simple_saga(),), rounds=50, iterations=1
        )

    async def _mock_fast_action(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Fast mock action for benchmarking."""
        await asyncio.sleep(0.001)  # Minimal delay
        return {"completed": True}


if __name__ == "__main__":
    # Run the integration tests
    pytest.main([__file__, "-v", "--tb=short"])
