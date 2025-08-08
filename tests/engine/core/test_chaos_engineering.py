"""
CHAOS ENGINEERING TESTS
Netflix-inspired chaos testing to verify system resilience under failure conditions.
Tests Byzantine failures, network partitions, and resource exhaustion.
"""

import asyncio
import os
import random
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Callable, Dict, List, Optional
from unittest.mock import MagicMock, patch

import asyncpg
import pytest

# Add src to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../../"))

from src.engine.core.event_store import EventStore, WorkflowEvent
from src.engine.runtime.workflow_executor import WorkflowExecutor


class ChaosMonkey:
    """
    Chaos engineering utilities for introducing controlled failures.
    Inspired by Netflix's Chaos Monkey and Principles of Chaos Engineering.
    """

    def __init__(self):
        self.active_chaos: List[Callable] = []
        self.chaos_executor = ThreadPoolExecutor(max_workers=4)
        self.original_methods: Dict[str, Callable] = {}

    @asynccontextmanager
    async def network_partition(self, failure_rate: float = 0.3):
        """Simulate network partition by randomly failing database connections"""

        original_execute = None
        original_fetch = None

        async def chaotic_execute(*args, **kwargs):
            if random.random() < failure_rate:
                raise asyncpg.exceptions.ConnectionDoesNotExistError(
                    "Chaos: Network partition"
                )
            return await original_execute(*args, **kwargs)

        async def chaotic_fetch(*args, **kwargs):
            if random.random() < failure_rate:
                raise asyncpg.exceptions.ConnectionDoesNotExistError(
                    "Chaos: Network partition"
                )
            return await original_fetch(*args, **kwargs)

        try:
            # Patch asyncpg connection methods
            if hasattr(asyncpg.Connection, "execute"):
                original_execute = asyncpg.Connection.execute
                asyncpg.Connection.execute = chaotic_execute

            if hasattr(asyncpg.Connection, "fetch"):
                original_fetch = asyncpg.Connection.fetch
                asyncpg.Connection.fetch = chaotic_fetch

            yield

        finally:
            # Restore original methods
            if original_execute:
                asyncpg.Connection.execute = original_execute
            if original_fetch:
                asyncpg.Connection.fetch = original_fetch

    @asynccontextmanager
    async def memory_pressure(self, allocation_mb: int = 100):
        """Simulate memory pressure by allocating large amounts of memory"""

        memory_hogs = []

        def allocate_memory():
            # Allocate memory in chunks to simulate pressure
            for _ in range(allocation_mb // 10):
                # Allocate 10MB chunks
                chunk = bytearray(10 * 1024 * 1024)
                memory_hogs.append(chunk)
                time.sleep(0.1)  # Gradual allocation

        try:
            # Start memory allocation in background
            future = self.chaos_executor.submit(allocate_memory)
            yield

        finally:
            # Clean up allocated memory
            memory_hogs.clear()
            if not future.done():
                future.cancel()

    @asynccontextmanager
    async def slow_database(self, delay_range: tuple = (0.1, 1.0)):
        """Simulate slow database responses with random delays"""

        original_methods = {}

        async def add_delay_wrapper(original_method):
            async def delayed_method(*args, **kwargs):
                delay = random.uniform(*delay_range)
                await asyncio.sleep(delay)
                return await original_method(*args, **kwargs)

            return delayed_method

        try:
            # Patch database methods with delays
            if hasattr(asyncpg.Connection, "execute"):
                original_methods["execute"] = asyncpg.Connection.execute
                asyncpg.Connection.execute = await add_delay_wrapper(
                    original_methods["execute"]
                )

            if hasattr(asyncpg.Connection, "fetch"):
                original_methods["fetch"] = asyncpg.Connection.fetch
                asyncpg.Connection.fetch = await add_delay_wrapper(
                    original_methods["fetch"]
                )

            yield

        finally:
            # Restore original methods
            for method_name, original_method in original_methods.items():
                setattr(asyncpg.Connection, method_name, original_method)

    @asynccontextmanager
    async def random_failures(self, failure_probability: float = 0.1):
        """Introduce random failures across system components"""

        original_append = None
        original_get_events = None

        async def chaotic_append(self, event):
            if random.random() < failure_probability:
                raise Exception(
                    f"Chaos: Random failure in append - {random.choice(['timeout', 'connection_lost', 'constraint_violation'])}"
                )
            return await original_append(self, event)

        async def chaotic_get_events(self, **kwargs):
            if random.random() < failure_probability:
                raise Exception(
                    f"Chaos: Random failure in get_events - {random.choice(['timeout', 'invalid_query', 'connection_reset'])}"
                )
            return await original_get_events(self, **kwargs)

        try:
            # Patch EventStore methods
            original_append = EventStore.append
            original_get_events = EventStore.get_events

            EventStore.append = chaotic_append
            EventStore.get_events = chaotic_get_events

            yield

        finally:
            # Restore original methods
            EventStore.append = original_append
            EventStore.get_events = original_get_events


# Chaos Engineering Test Suite
@pytest.mark.asyncio
@pytest.mark.chaos
async def test_event_store_survives_network_partition():
    """
    Chaos Test: Event Store must handle network partitions gracefully.
    Expected: System should retry and eventually succeed or fail gracefully.
    """
    database_url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql://orchestration:orchestration@localhost:5434/orchestration",
    )

    try:
        db_pool = await asyncpg.create_pool(database_url, min_size=1, max_size=3)
        event_store = EventStore(db_pool)
        await event_store.initialize()
    except Exception:
        pytest.skip("Database not available for chaos testing")
        return

    chaos = ChaosMonkey()

    try:
        # Create test event
        test_event = WorkflowEvent(
            workflow_id="chaos-test-workflow",
            execution_id="chaos-test-execution",
            event_type="chaos.network_partition.test",
            actor="chaos_engineer",
            data={"test": "network_partition_survival"},
        )

        successful_appends = 0
        failed_appends = 0
        total_attempts = 20

        async with chaos.network_partition(failure_rate=0.5):  # 50% failure rate
            for i in range(total_attempts):
                try:
                    # Attempt to append event under chaotic conditions
                    sequence_number = await event_store.append(test_event)
                    successful_appends += 1

                    # Verify the append was successful
                    assert sequence_number > 0, "Invalid sequence number returned"

                except Exception as e:
                    failed_appends += 1
                    print(f"Expected failure #{failed_appends}: {e}")

                # Small delay between attempts
                await asyncio.sleep(0.1)

        # Analysis: Some operations should succeed despite network issues
        success_rate = successful_appends / total_attempts
        print(
            f"✓ Network partition survival: {successful_appends}/{total_attempts} succeeded ({success_rate:.1%})"
        )

        # Resilience assertion: at least 30% should succeed (realistic expectation)
        assert (
            success_rate >= 0.3
        ), f"Too many failures: {success_rate:.1%} success rate"

        # Verify data integrity: successful appends should be retrievable
        if successful_appends > 0:
            retrieved_events = await event_store.get_events(
                workflow_id="chaos-test-workflow"
            )
            assert (
                len(retrieved_events) >= successful_appends
            ), "Some successful appends not retrievable"

    finally:
        await db_pool.close()


@pytest.mark.asyncio
@pytest.mark.chaos
async def test_workflow_executor_under_memory_pressure():
    """
    Chaos Test: Workflow execution under extreme memory pressure.
    Expected: System should handle memory constraints without corruption.
    """
    database_url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql://orchestration:orchestration@localhost:5434/orchestration",
    )

    try:
        db_pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2)
        event_store = EventStore(db_pool)
        await event_store.initialize()

        # Simple component registry for testing
        component_registry = {
            "test_component": type(
                "TestComponent",
                (),
                {
                    "execute": lambda self, inputs: {
                        "result": "success",
                        "inputs": inputs,
                    }
                },
            )()
        }

        executor = WorkflowExecutor(event_store, component_registry)

    except Exception:
        pytest.skip("Dependencies not available for chaos testing")
        return

    chaos = ChaosMonkey()

    try:
        # Define simple test workflow
        test_workflow = {
            "id": "chaos-memory-workflow",
            "name": "Memory Pressure Test Workflow",
            "components": [
                {"id": "comp1", "type": "test_component", "name": "Test Component 1"}
            ],
            "connections": [],
        }

        execution_results = []

        # Execute workflow under memory pressure
        async with chaos.memory_pressure(allocation_mb=50):  # 50MB pressure

            # Attempt multiple workflow executions
            for i in range(5):
                try:
                    start_time = asyncio.get_event_loop().time()
                    execution_id = await executor.execute(
                        test_workflow, {"memory_test": True}
                    )
                    end_time = asyncio.get_event_loop().time()

                    execution_results.append(
                        {
                            "success": True,
                            "execution_id": execution_id,
                            "duration": end_time - start_time,
                        }
                    )

                except Exception as e:
                    execution_results.append(
                        {"success": False, "error": str(e), "duration": None}
                    )

                # Brief pause between executions
                await asyncio.sleep(0.2)

        # Analysis
        successful_executions = [r for r in execution_results if r["success"]]
        failed_executions = [r for r in execution_results if not r["success"]]

        print(
            f"✓ Memory pressure test: {len(successful_executions)}/5 executions succeeded"
        )

        # Resilience assertion: most executions should succeed
        assert (
            len(successful_executions) >= 3
        ), f"Too many failures under memory pressure: {len(failed_executions)}/5"

        # Performance assertion: successful executions shouldn't be excessively slow
        if successful_executions:
            avg_duration = sum(r["duration"] for r in successful_executions) / len(
                successful_executions
            )
            assert (
                avg_duration < 5.0
            ), f"Executions too slow under pressure: {avg_duration:.2f}s average"

    finally:
        await db_pool.close()


@pytest.mark.asyncio
@pytest.mark.chaos
async def test_event_store_consistency_under_chaos():
    """
    Chaos Test: Event Store data consistency under random failures.
    Expected: Data integrity must be maintained despite failures.
    """
    database_url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql://orchestration:orchestration@localhost:5434/orchestration",
    )

    try:
        db_pool = await asyncpg.create_pool(database_url, min_size=1, max_size=3)
        event_store = EventStore(db_pool)
        await event_store.initialize()
    except Exception:
        pytest.skip("Database not available for chaos testing")
        return

    chaos = ChaosMonkey()

    try:
        workflow_id = "chaos-consistency-test"
        execution_id = "chaos-consistency-execution"

        # Track what we attempt vs what should succeed
        attempted_events = []

        async with chaos.random_failures(failure_probability=0.2):  # 20% failure rate

            # Attempt to append a sequence of events
            for i in range(30):
                event = WorkflowEvent(
                    workflow_id=workflow_id,
                    execution_id=execution_id,
                    event_type=f"chaos.consistency.test.{i}",
                    actor="chaos_tester",
                    data={"sequence": i, "test_data": f"event_{i}"},
                )

                attempted_events.append(event)

                try:
                    sequence_number = await event_store.append(event)
                    # Mark this event as successfully appended
                    event.metadata = {"appended": True, "sequence": sequence_number}

                except Exception as e:
                    # Mark this event as failed to append
                    event.metadata = {"appended": False, "error": str(e)}

                # Small delay between attempts
                await asyncio.sleep(0.05)

        # After chaos, verify data consistency
        await asyncio.sleep(0.5)  # Allow system to stabilize

        # Retrieve all events for this execution
        retrieved_events = await event_store.get_events(execution_id=execution_id)

        # Consistency checks
        successfully_appended = [
            e for e in attempted_events if e.metadata.get("appended")
        ]

        print(
            f"✓ Chaos consistency test: {len(successfully_appended)}/{len(attempted_events)} events appended"
        )
        print(f"✓ Retrieved {len(retrieved_events)} events from store")

        # Data consistency assertions

        # 1. All retrieved events should have been successfully appended
        retrieved_event_ids = {e.event_id for e in retrieved_events}
        successfully_appended_ids = {e.event_id for e in successfully_appended}

        assert retrieved_event_ids.issubset(
            successfully_appended_ids
        ), "Retrieved events contain events that weren't successfully appended"

        # 2. Most successfully appended events should be retrievable
        missing_events = successfully_appended_ids - retrieved_event_ids
        missing_rate = (
            len(missing_events) / len(successfully_appended_ids)
            if successfully_appended_ids
            else 0
        )

        assert (
            missing_rate < 0.1
        ), f"Too many successfully appended events missing: {missing_rate:.1%}"

        # 3. Retrieved events should maintain data integrity
        for retrieved_event in retrieved_events:
            # Find corresponding attempted event
            original_events = [
                e for e in attempted_events if e.event_id == retrieved_event.event_id
            ]
            if original_events:
                original = original_events[0]
                assert (
                    original.workflow_id == retrieved_event.workflow_id
                ), "Workflow ID corrupted"
                assert (
                    original.event_type == retrieved_event.event_type
                ), "Event type corrupted"
                assert original.actor == retrieved_event.actor, "Actor corrupted"
                assert original.data == retrieved_event.data, "Event data corrupted"

        # 4. Event ordering should be preserved
        if len(retrieved_events) > 1:
            for i in range(1, len(retrieved_events)):
                assert (
                    retrieved_events[i - 1].timestamp <= retrieved_events[i].timestamp
                ), "Event ordering corrupted under chaos"

        print("✓ All consistency checks passed under chaos conditions")

    finally:
        await db_pool.close()


@pytest.mark.asyncio
@pytest.mark.chaos
async def test_database_recovery_after_chaos():
    """
    Chaos Test: System recovery after database becomes available again.
    Expected: System should automatically recover and continue functioning.
    """
    database_url = os.getenv(
        "TEST_DATABASE_URL",
        "postgresql://orchestration:orchestration@localhost:5434/orchestration",
    )

    try:
        db_pool = await asyncpg.create_pool(database_url, min_size=1, max_size=3)
        event_store = EventStore(db_pool)
        await event_store.initialize()
    except Exception:
        pytest.skip("Database not available for chaos testing")
        return

    chaos = ChaosMonkey()

    try:
        # Phase 1: Normal operation
        normal_event = WorkflowEvent(
            workflow_id="recovery-test",
            execution_id="recovery-execution",
            event_type="normal.operation",
            actor="recovery_tester",
            data={"phase": "normal"},
        )

        normal_sequence = await event_store.append(normal_event)
        assert normal_sequence > 0, "Normal operation should work"
        print("✓ Phase 1: Normal operation successful")

        # Phase 2: Chaos period with total database failure
        chaos_events = []
        chaos_failures = 0

        async with chaos.network_partition(failure_rate=1.0):  # 100% failure rate

            # Attempt operations during total failure
            for i in range(10):
                chaos_event = WorkflowEvent(
                    workflow_id="recovery-test",
                    execution_id="recovery-execution",
                    event_type=f"chaos.period.{i}",
                    actor="chaos_tester",
                    data={"phase": "chaos", "attempt": i},
                )

                try:
                    await event_store.append(chaos_event)
                    # This should not succeed during 100% failure
                    pytest.fail(
                        "Operation succeeded during total failure - chaos not working"
                    )
                except Exception:
                    chaos_failures += 1
                    chaos_events.append(chaos_event)

                await asyncio.sleep(0.1)

        print(
            f"✓ Phase 2: All {chaos_failures} operations failed as expected during chaos"
        )

        # Phase 3: Recovery - system should work again
        recovery_events = []
        recovery_successes = 0

        # Allow brief recovery time
        await asyncio.sleep(0.5)

        for i in range(10):
            recovery_event = WorkflowEvent(
                workflow_id="recovery-test",
                execution_id="recovery-execution",
                event_type=f"recovery.test.{i}",
                actor="recovery_tester",
                data={"phase": "recovery", "attempt": i},
            )

            try:
                sequence_number = await event_store.append(recovery_event)
                recovery_successes += 1
                recovery_events.append((recovery_event, sequence_number))

            except Exception as e:
                print(f"Recovery attempt {i} failed: {e}")

            await asyncio.sleep(0.1)

        print(f"✓ Phase 3: {recovery_successes}/10 recovery operations succeeded")

        # Recovery assertions
        recovery_rate = recovery_successes / 10
        assert recovery_rate >= 0.8, f"Poor recovery rate: {recovery_rate:.1%}"

        # Verify data integrity after recovery
        all_events = await event_store.get_events(workflow_id="recovery-test")

        # Should have: 1 normal + recovery_successes events
        expected_minimum = 1 + recovery_successes
        assert (
            len(all_events) >= expected_minimum
        ), f"Missing events after recovery: {len(all_events)} < {expected_minimum}"

        # Verify event ordering maintained
        if len(all_events) > 1:
            for i in range(1, len(all_events)):
                assert (
                    all_events[i - 1].timestamp <= all_events[i].timestamp
                ), "Event ordering corrupted during recovery"

        print("✓ Full recovery test passed - system resilient to total failures")

    finally:
        await db_pool.close()


# Chaos test runner
if __name__ == "__main__":
    print("🔥 Running Chaos Engineering Tests (Netflix-Style Resilience)")
    print("=" * 70)
    print("Testing system behavior under:")
    print("• Network partitions and connectivity loss")
    print("• Memory pressure and resource exhaustion")
    print("• Random component failures")
    print("• Database recovery scenarios")
    print()

    # Run with: python -m pytest test_chaos_engineering.py -v -m chaos
    pytest.main([__file__, "-v", "-m", "chaos", "--tb=short"])
