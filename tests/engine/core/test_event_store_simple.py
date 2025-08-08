import asyncio
import json
import logging
import os
import uuid
from datetime import datetime, timezone

import asyncpg

from src.engine.core.event_store import EventStore, WorkflowEvent


async def test_event_store_connection():
    """Test basic database connection and table creation"""
    # Use environment variable for database URL to avoid hardcoding
    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql://orchestration:orchestration@postgres-orchestration:5432/orchestration",
    )
    db_pool = await asyncpg.create_pool(database_url)

    logging.info("Testing Event Store Connection...")

    # Verify tables exist
    async with db_pool.acquire() as conn:
        result = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT FROM information_schema.tables
                WHERE table_name = 'workflow_events'
            )
        """
        )
        assert result, "workflow_events table should exist"
        logging.info("✓ workflow_events table exists")

        result = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT FROM information_schema.tables
                WHERE table_name = 'execution_snapshots'
            )
        """
        )
        assert result, "execution_snapshots table should exist"
        logging.info("✓ execution_snapshots table exists")

    await db_pool.close()
    logging.info("✓ Database connection test passed!")


async def test_event_append_and_retrieve():
    """Test appending and retrieving events"""
    # Use environment variable for database URL to avoid hardcoding
    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql://orchestration:orchestration@postgres-orchestration:5432/orchestration",
    )
    db_pool = await asyncpg.create_pool(database_url)

    logging.info("\nTesting Event Append and Retrieve...")

    # Create event store
    event_store = EventStore(db_pool)

    # Create test workflow and execution
    workflow_id = str(uuid.uuid4())
    execution_id = str(uuid.uuid4())

    # Test event 1: Workflow started
    event1 = WorkflowEvent(
        workflow_id=workflow_id,
        execution_id=execution_id,
        event_type="workflow.started",
        actor="system",
        data={"components": 3, "user": "test-user"},
    )

    seq1 = await event_store.append(event1)
    logging.info(f"✓ Appended workflow.started (sequence: {seq1})")

    # Test event 2: Component started
    event2 = WorkflowEvent(
        workflow_id=workflow_id,
        execution_id=execution_id,
        event_type="component.started",
        actor="acquisition-1",
        data={"type": "s3", "bucket": "test-bucket"},
    )

    seq2 = await event_store.append(event2)
    logging.info(f"✓ Appended component.started (sequence: {seq2})")
    assert seq2 > seq1, "Sequence numbers should increment"

    # Retrieve events
    events = await event_store.get_events(execution_id=execution_id)
    assert len(events) == 2, f"Should have 2 events, got {len(events)}"
    logging.info(f"✓ Retrieved {len(events)} events")

    # Verify event order
    assert events[0].event_type == "workflow.started"
    assert events[1].event_type == "component.started"
    logging.info("✓ Events in correct order")

    await db_pool.close()
    logging.info("✓ Event append/retrieve test passed!")


async def test_event_filtering():
    """Test event filtering capabilities"""
    # Use environment variable for database URL to avoid hardcoding
    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql://orchestration:orchestration@postgres-orchestration:5432/orchestration",
    )
    db_pool = await asyncpg.create_pool(database_url)

    logging.info("\nTesting Event Filtering...")

    event_store = EventStore(db_pool)

    # Create multiple workflows
    workflow1_id = str(uuid.uuid4())
    workflow2_id = str(uuid.uuid4())
    execution1_id = str(uuid.uuid4())
    execution2_id = str(uuid.uuid4())

    # Add events for workflow 1
    await event_store.append(
        WorkflowEvent(
            workflow_id=workflow1_id,
            execution_id=execution1_id,
            event_type="workflow.started",
            actor="system",
            data={},
        )
    )

    await event_store.append(
        WorkflowEvent(
            workflow_id=workflow1_id,
            execution_id=execution1_id,
            event_type="component.started",
            actor="comp-1",
            data={},
        )
    )

    # Add events for workflow 2
    await event_store.append(
        WorkflowEvent(
            workflow_id=workflow2_id,
            execution_id=execution2_id,
            event_type="workflow.started",
            actor="system",
            data={},
        )
    )

    # Test filtering by workflow
    events = await event_store.get_events(workflow_id=workflow1_id)
    assert len(events) == 2, "Should have 2 events for workflow 1"
    logging.info("✓ Filter by workflow_id works")

    # Test filtering by event type
    events = await event_store.get_events(event_types=["workflow.started"])
    assert len(events) >= 2, "Should have at least 2 workflow.started events"
    assert all(e.event_type == "workflow.started" for e in events)
    logging.info("✓ Filter by event_type works")

    await db_pool.close()
    logging.info("✓ Event filtering test passed!")


async def run_all_tests():
    """Run all event store tests"""
    logging.basicConfig(level=logging.INFO)
    logging.info("=" * 50)
    logging.info("Running Event Store Tests")
    logging.info("=" * 50)

    try:
        await test_event_store_connection()
        await test_event_append_and_retrieve()
        await test_event_filtering()

        logging.info("\n" + "=" * 50)
        logging.info("✅ All tests passed!")
        logging.info("=" * 50)

    except Exception as e:
        logging.error(f"\n❌ Test failed: {e}")
        import traceback

        traceback.print_exc()
        raise


if __name__ == "__main__":
    asyncio.run(run_all_tests())
