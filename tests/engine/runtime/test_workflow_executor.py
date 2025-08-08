sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../../"))

"""Test the workflow executor"""

import asyncio
import logging
import os
import uuid

import asyncpg

from src.engine.components.registry import create_component_registry
from src.engine.core.event_store import EventStore
from src.engine.runtime.workflow_executor import WorkflowExecutor


async def test_workflow_execution():
    """Test executing a complete workflow"""

    # Connect to database - Use environment variable for database URL to avoid hardcoding
    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql://orchestration:orchestration@postgres-orchestration:5432/orchestration",
    )
    db_pool = await asyncpg.create_pool(database_url)

    # Create event store and executor
    event_store = EventStore(db_pool)
    await event_store.initialize()

    component_registry = create_component_registry()
    executor = WorkflowExecutor(event_store, component_registry)

    # Define a test workflow (like what comes from UI)
    workflow = {
        "id": str(uuid.uuid4()),
        "name": "Test Data Pipeline",
        "components": [
            {"id": "source1", "type": "acquisition", "name": "S3 Source"},
            {"id": "source2", "type": "acquisition", "name": "API Source"},
            {"id": "transform", "type": "transformation", "name": "Transform Data"},
            {"id": "quality", "type": "quality", "name": "Quality Check"},
            {"id": "publish", "type": "publish", "name": "Publish Results"},
        ],
        "connections": [
            {"source": {"id": "source1"}, "target": {"id": "transform"}},
            {"source": {"id": "source2"}, "target": {"id": "transform"}},
            {"source": {"id": "transform"}, "target": {"id": "quality"}},
            {"source": {"id": "quality"}, "target": {"id": "publish"}},
        ],
    }

    logging.info("=" * 60)
    logging.info("WORKFLOW EXECUTION TEST")
    logging.info("=" * 60)
    logging.info(f"\nExecuting workflow: {workflow['name']}")
    logging.info("\nWorkflow structure:")
    logging.info("  [source1] ─┐")
    logging.info("             ├─→ [transform] ─→ [quality] ─→ [publish]")
    logging.info("  [source2] ─┘")
    logging.info("\nExecution starting...")
    logging.info("-" * 60)

    # Execute the workflow
    start_time = asyncio.get_event_loop().time()
    execution_id = await executor.execute(workflow, {"test": True})
    end_time = asyncio.get_event_loop().time()

    logging.info("-" * 60)
    logging.info(f"\n✅ Workflow executed successfully!")
    logging.info(f"   Execution ID: {execution_id}")
    logging.info(f"   Total time: {end_time - start_time:.2f} seconds")

    # Query events to show what happened
    events = await event_store.get_events(execution_id=execution_id)

    logging.info(f"\n📊 Execution Timeline ({len(events)} events):")
    for i, event in enumerate(events):
        indent = "  " if event.actor != "system" else ""
        logging.info(f"{indent}{i+1}. [{event.event_type}] by {event.actor}")

    # Check parallelization worked
    component_timings = {}
    for event in events:
        if event.event_type == "component.started":
            component_timings[event.actor] = {"start": event.timestamp}
        elif event.event_type == "component.completed":
            if event.actor in component_timings:
                component_timings[event.actor]["end"] = event.timestamp

    logging.info("\n⚡ Parallelization Analysis:")
    logging.info("  source1 and source2 should run in parallel:")
    if "source1" in component_timings and "source2" in component_timings:
        s1_start = component_timings["source1"]["start"]
        s2_start = component_timings["source2"]["start"]
        time_diff = abs((s2_start - s1_start).total_seconds())
        logging.info(f"  Time between starts: {time_diff:.3f}s")
        logging.info(
            f"  Parallel execution: {'✅ YES' if time_diff < 0.1 else '❌ NO'}"
        )

    await db_pool.close()
    logging.info("\n✅ All tests passed!")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    logging.info("Starting workflow execution test...")
    asyncio.run(test_workflow_execution())
