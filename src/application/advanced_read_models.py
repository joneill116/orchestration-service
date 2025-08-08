"""
Advanced CQRS Read Models with Projection Management
Author: World-Class Engineering Team
Purpose: Enterprise-grade read model management with automatic projection maintenance,
         eventual consistency guarantees, and performance optimization patterns.

Following patterns from:
- Greg Young (CQRS/Event Sourcing architect)
- Martin Fowler (Enterprise Architecture Patterns)
- Udi Dahan (Domain-Driven Design)
"""

import asyncio
import json
import logging
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Union

import asyncpg

# Configure structured logging
logger = logging.getLogger(__name__)


class ProjectionStatus(Enum):
    """Status of a read model projection."""

    BUILDING = "building"
    CURRENT = "current"
    REBUILDING = "rebuilding"
    FAILED = "failed"
    PAUSED = "paused"


class ProjectionStrategy(Enum):
    """Strategy for projection updates."""

    REALTIME = "realtime"  # Update immediately on events
    BATCH = "batch"  # Update in batches for performance
    SCHEDULED = "scheduled"  # Update on schedule
    MANUAL = "manual"  # Manual trigger only


@dataclass
class ProjectionMetadata:
    """Metadata about a projection's state."""

    projection_name: str
    last_processed_position: int
    last_updated: datetime
    status: ProjectionStatus
    strategy: ProjectionStrategy
    error_count: int = 0
    last_error: Optional[str] = None
    performance_metrics: Dict[str, Any] = None

    def __post_init__(self):
        if self.performance_metrics is None:
            self.performance_metrics = {}


class ReadModelBase(ABC):
    """Base class for all read models."""

    @property
    @abstractmethod
    def model_name(self) -> str:
        """Name of the read model."""
        pass

    @property
    @abstractmethod
    def event_types(self) -> Set[str]:
        """Event types this read model subscribes to."""
        pass

    @abstractmethod
    async def handle_event(self, event: Dict[str, Any]) -> None:
        """Handle a single event."""
        pass

    @abstractmethod
    async def rebuild_from_events(self, events: List[Dict[str, Any]]) -> None:
        """Rebuild the entire read model from events."""
        pass

    @abstractmethod
    async def clear(self) -> None:
        """Clear all data in this read model."""
        pass


class WorkflowStatusReadModel(ReadModelBase):
    """Read model for workflow status queries - optimized for dashboard views."""

    def __init__(self, connection_pool: asyncpg.Pool):
        self.pool = connection_pool
        self._model_name = "workflow_status"
        self._event_types = {
            "workflow_created",
            "workflow_started",
            "workflow_paused",
            "workflow_resumed",
            "workflow_completed",
            "workflow_failed",
            "workflow_cancelled",
        }

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def event_types(self) -> Set[str]:
        return self._event_types

    async def handle_event(self, event: Dict[str, Any]) -> None:
        """Handle workflow status events."""
        event_type = event["event_type"]
        event_data = event["data"]
        workflow_id = event_data["workflow_id"]
        timestamp = event["timestamp"]

        async with self.pool.acquire() as conn:
            if event_type == "workflow_created":
                await self._handle_workflow_created(
                    conn, workflow_id, event_data, timestamp
                )
            elif event_type == "workflow_started":
                await self._handle_workflow_started(conn, workflow_id, timestamp)
            elif event_type in ["workflow_paused", "workflow_resumed"]:
                await self._handle_workflow_state_change(
                    conn, workflow_id, event_type, timestamp
                )
            elif event_type in [
                "workflow_completed",
                "workflow_failed",
                "workflow_cancelled",
            ]:
                await self._handle_workflow_ended(
                    conn, workflow_id, event_type, timestamp, event_data
                )

    async def _handle_workflow_created(
        self,
        conn: asyncpg.Connection,
        workflow_id: str,
        event_data: Dict[str, Any],
        timestamp: datetime,
    ):
        """Handle workflow creation."""
        await conn.execute(
            """
            INSERT INTO workflow_status_view (
                workflow_id, name, created_at, status, created_by, estimated_duration
            ) VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (workflow_id) DO UPDATE SET
                name = EXCLUDED.name,
                created_at = EXCLUDED.created_at,
                status = EXCLUDED.status,
                created_by = EXCLUDED.created_by,
                estimated_duration = EXCLUDED.estimated_duration
        """,
            workflow_id,
            event_data.get("name"),
            timestamp,
            "created",
            event_data.get("created_by"),
            event_data.get("estimated_duration"),
        )

    async def _handle_workflow_started(
        self, conn: asyncpg.Connection, workflow_id: str, timestamp: datetime
    ):
        """Handle workflow start."""
        await conn.execute(
            """
            UPDATE workflow_status_view
            SET status = $1, started_at = $2, updated_at = $3
            WHERE workflow_id = $4
        """,
            "running",
            timestamp,
            timestamp,
            workflow_id,
        )

    async def _handle_workflow_state_change(
        self,
        conn: asyncpg.Connection,
        workflow_id: str,
        event_type: str,
        timestamp: datetime,
    ):
        """Handle workflow state changes (pause/resume)."""
        status = "paused" if event_type == "workflow_paused" else "running"
        await conn.execute(
            """
            UPDATE workflow_status_view
            SET status = $1, updated_at = $2
            WHERE workflow_id = $3
        """,
            status,
            timestamp,
            workflow_id,
        )

    async def _handle_workflow_ended(
        self,
        conn: asyncpg.Connection,
        workflow_id: str,
        event_type: str,
        timestamp: datetime,
        event_data: Dict[str, Any],
    ):
        """Handle workflow completion/failure/cancellation."""
        status_map = {
            "workflow_completed": "completed",
            "workflow_failed": "failed",
            "workflow_cancelled": "cancelled",
        }
        status = status_map[event_type]

        await conn.execute(
            """
            UPDATE workflow_status_view
            SET status = $1, ended_at = $2, updated_at = $3,
                result = $4, error_message = $5
            WHERE workflow_id = $6
        """,
            status,
            timestamp,
            timestamp,
            event_data.get("result"),
            event_data.get("error_message"),
            workflow_id,
        )

    async def rebuild_from_events(self, events: List[Dict[str, Any]]) -> None:
        """Rebuild the entire read model from events."""
        await self.clear()

        # Process events in order
        for event in sorted(events, key=lambda e: e["position"]):
            if event["event_type"] in self.event_types:
                await self.handle_event(event)

    async def clear(self) -> None:
        """Clear all data in this read model."""
        async with self.pool.acquire() as conn:
            await conn.execute("TRUNCATE workflow_status_view")


class WorkflowMetricsReadModel(ReadModelBase):
    """Read model for workflow metrics and analytics."""

    def __init__(self, connection_pool: asyncpg.Pool):
        self.pool = connection_pool
        self._model_name = "workflow_metrics"
        self._event_types = {
            "workflow_started",
            "workflow_completed",
            "workflow_failed",
            "step_started",
            "step_completed",
            "step_failed",
        }

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def event_types(self) -> Set[str]:
        return self._event_types

    async def handle_event(self, event: Dict[str, Any]) -> None:
        """Handle metrics events."""
        event_type = event["event_type"]
        event_data = event["data"]
        timestamp = event["timestamp"]

        async with self.pool.acquire() as conn:
            if event_type == "workflow_completed":
                await self._record_workflow_completion(conn, event_data, timestamp)
            elif event_type == "workflow_failed":
                await self._record_workflow_failure(conn, event_data, timestamp)
            elif event_type == "step_completed":
                await self._record_step_completion(conn, event_data, timestamp)

    async def _record_workflow_completion(
        self, conn: asyncpg.Connection, event_data: Dict[str, Any], timestamp: datetime
    ):
        """Record successful workflow completion metrics."""
        duration = event_data.get("duration_ms", 0)
        await conn.execute(
            """
            INSERT INTO workflow_metrics (
                workflow_id, metric_type, value, timestamp, metadata
            ) VALUES ($1, $2, $3, $4, $5)
        """,
            event_data["workflow_id"],
            "completion_time",
            duration,
            timestamp,
            json.dumps({"status": "success"}),
        )

    async def _record_workflow_failure(
        self, conn: asyncpg.Connection, event_data: Dict[str, Any], timestamp: datetime
    ):
        """Record workflow failure metrics."""
        await conn.execute(
            """
            INSERT INTO workflow_metrics (
                workflow_id, metric_type, value, timestamp, metadata
            ) VALUES ($1, $2, $3, $4, $5)
        """,
            event_data["workflow_id"],
            "failure",
            1,
            timestamp,
            json.dumps({"error": event_data.get("error_message", "unknown")}),
        )

    async def _record_step_completion(
        self, conn: asyncpg.Connection, event_data: Dict[str, Any], timestamp: datetime
    ):
        """Record step completion metrics."""
        duration = event_data.get("duration_ms", 0)
        await conn.execute(
            """
            INSERT INTO step_metrics (
                workflow_id, step_id, step_name, duration_ms, timestamp, metadata
            ) VALUES ($1, $2, $3, $4, $5, $6)
        """,
            event_data["workflow_id"],
            event_data["step_id"],
            event_data.get("step_name"),
            duration,
            timestamp,
            json.dumps(event_data.get("metadata", {})),
        )

    async def rebuild_from_events(self, events: List[Dict[str, Any]]) -> None:
        """Rebuild metrics from events."""
        await self.clear()
        for event in sorted(events, key=lambda e: e["position"]):
            if event["event_type"] in self.event_types:
                await self.handle_event(event)

    async def clear(self) -> None:
        """Clear all metrics data."""
        async with self.pool.acquire() as conn:
            await conn.execute("TRUNCATE workflow_metrics, step_metrics")


class ProjectionManager:
    """Manages all read model projections with enterprise-grade patterns."""

    def __init__(self, connection_pool: asyncpg.Pool, event_store_pool: asyncpg.Pool):
        self.pool = connection_pool
        self.event_store_pool = event_store_pool
        self.read_models: Dict[str, ReadModelBase] = {}
        self.projections: Dict[str, ProjectionMetadata] = {}
        self._running = False
        self._tasks: Set[asyncio.Task] = set()

    def register_read_model(
        self,
        read_model: ReadModelBase,
        strategy: ProjectionStrategy = ProjectionStrategy.REALTIME,
    ) -> None:
        """Register a read model for projection management."""
        self.read_models[read_model.model_name] = read_model
        self.projections[read_model.model_name] = ProjectionMetadata(
            projection_name=read_model.model_name,
            last_processed_position=0,
            last_updated=datetime.now(timezone.utc),
            status=ProjectionStatus.BUILDING,
            strategy=strategy,
        )
        logger.info(f"Registered read model: {read_model.model_name}")

    async def start_all_projections(self) -> None:
        """Start all registered projections."""
        self._running = True

        # Initialize projection metadata table
        await self._initialize_projection_metadata()

        # Load existing projection states
        await self._load_projection_states()

        # Start projection tasks based on strategy
        for model_name, metadata in self.projections.items():
            if metadata.strategy == ProjectionStrategy.REALTIME:
                task = asyncio.create_task(self._run_realtime_projection(model_name))
                self._tasks.add(task)
            elif metadata.strategy == ProjectionStrategy.BATCH:
                task = asyncio.create_task(self._run_batch_projection(model_name))
                self._tasks.add(task)

        logger.info(f"Started {len(self._tasks)} projection tasks")

    async def stop_all_projections(self) -> None:
        """Stop all projection tasks gracefully."""
        self._running = False

        # Cancel all tasks
        for task in self._tasks:
            task.cancel()

        # Wait for all tasks to complete
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

        self._tasks.clear()
        logger.info("All projections stopped")

    async def rebuild_projection(self, model_name: str) -> None:
        """Rebuild a specific projection from scratch."""
        if model_name not in self.read_models:
            raise ValueError(f"Unknown read model: {model_name}")

        read_model = self.read_models[model_name]
        metadata = self.projections[model_name]

        try:
            # Mark as rebuilding
            metadata.status = ProjectionStatus.REBUILDING
            await self._save_projection_metadata(metadata)

            # Get all events that this read model cares about
            events = await self._get_events_for_projection(read_model)

            # Rebuild the read model
            await read_model.rebuild_from_events(events)

            # Update metadata
            if events:
                metadata.last_processed_position = max(e["position"] for e in events)
            metadata.status = ProjectionStatus.CURRENT
            metadata.last_updated = datetime.now(timezone.utc)
            metadata.error_count = 0
            metadata.last_error = None

            await self._save_projection_metadata(metadata)
            logger.info(f"Successfully rebuilt projection: {model_name}")

        except Exception as e:
            metadata.status = ProjectionStatus.FAILED
            metadata.error_count += 1
            metadata.last_error = str(e)
            await self._save_projection_metadata(metadata)
            logger.error(f"Failed to rebuild projection {model_name}: {e}")
            raise

    async def get_projection_status(
        self, model_name: str
    ) -> Optional[ProjectionMetadata]:
        """Get the current status of a projection."""
        return self.projections.get(model_name)

    async def get_all_projection_statuses(self) -> List[ProjectionMetadata]:
        """Get status of all projections."""
        return list(self.projections.values())

    async def _run_realtime_projection(self, model_name: str) -> None:
        """Run a real-time projection that processes events as they arrive."""
        read_model = self.read_models[model_name]
        metadata = self.projections[model_name]

        try:
            while self._running:
                # Get new events since last processed position
                events = await self._get_new_events_for_projection(
                    read_model, metadata.last_processed_position
                )

                if events:
                    # Process events
                    for event in events:
                        await read_model.handle_event(event)
                        metadata.last_processed_position = event["position"]

                    # Update metadata
                    metadata.last_updated = datetime.now(timezone.utc)
                    metadata.status = ProjectionStatus.CURRENT
                    await self._save_projection_metadata(metadata)

                # Wait before checking for new events
                await asyncio.sleep(1)

        except asyncio.CancelledError:
            logger.info(f"Realtime projection {model_name} cancelled")
        except Exception as e:
            metadata.status = ProjectionStatus.FAILED
            metadata.error_count += 1
            metadata.last_error = str(e)
            await self._save_projection_metadata(metadata)
            logger.error(f"Realtime projection {model_name} failed: {e}")

    async def _run_batch_projection(self, model_name: str) -> None:
        """Run a batch projection that processes events in larger batches."""
        read_model = self.read_models[model_name]
        metadata = self.projections[model_name]
        batch_size = 100  # Process 100 events at a time

        try:
            while self._running:
                # Get batch of new events
                events = await self._get_new_events_for_projection(
                    read_model, metadata.last_processed_position, batch_size
                )

                if events:
                    # Process batch
                    for event in events:
                        await read_model.handle_event(event)

                    # Update position to last processed event
                    metadata.last_processed_position = events[-1]["position"]
                    metadata.last_updated = datetime.now(timezone.utc)
                    metadata.status = ProjectionStatus.CURRENT
                    await self._save_projection_metadata(metadata)

                    logger.debug(f"Processed {len(events)} events for {model_name}")
                else:
                    # No new events, wait longer
                    await asyncio.sleep(10)

        except asyncio.CancelledError:
            logger.info(f"Batch projection {model_name} cancelled")
        except Exception as e:
            metadata.status = ProjectionStatus.FAILED
            metadata.error_count += 1
            metadata.last_error = str(e)
            await self._save_projection_metadata(metadata)
            logger.error(f"Batch projection {model_name} failed: {e}")

    async def _get_events_for_projection(
        self, read_model: ReadModelBase
    ) -> List[Dict[str, Any]]:
        """Get all events that a projection needs."""
        event_types_list = list(read_model.event_types)

        async with self.event_store_pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT position, stream_id, event_type, data, metadata, timestamp
                FROM events
                WHERE event_type = ANY($1)
                ORDER BY position ASC
            """,
                event_types_list,
            )

            return [dict(row) for row in rows]

    async def _get_new_events_for_projection(
        self, read_model: ReadModelBase, last_position: int, limit: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """Get new events for a projection since the last processed position."""
        event_types_list = list(read_model.event_types)

        query = """
            SELECT position, stream_id, event_type, data, metadata, timestamp
            FROM events
            WHERE event_type = ANY($1) AND position > $2
            ORDER BY position ASC
        """
        params = [event_types_list, last_position]

        if limit:
            query += " LIMIT $3"
            params.append(limit)

        async with self.event_store_pool.acquire() as conn:
            rows = await conn.fetch(query, *params)
            return [dict(row) for row in rows]

    async def _initialize_projection_metadata(self) -> None:
        """Initialize the projection metadata table."""
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS projection_metadata (
                    projection_name VARCHAR PRIMARY KEY,
                    last_processed_position BIGINT NOT NULL DEFAULT 0,
                    last_updated TIMESTAMP WITH TIME ZONE NOT NULL,
                    status VARCHAR NOT NULL,
                    strategy VARCHAR NOT NULL,
                    error_count INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    performance_metrics JSONB
                )
            """
            )

    async def _load_projection_states(self) -> None:
        """Load projection states from the database."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT * FROM projection_metadata")

            for row in rows:
                if row["projection_name"] in self.projections:
                    metadata = self.projections[row["projection_name"]]
                    metadata.last_processed_position = row["last_processed_position"]
                    metadata.last_updated = row["last_updated"]
                    metadata.status = ProjectionStatus(row["status"])
                    metadata.strategy = ProjectionStrategy(row["strategy"])
                    metadata.error_count = row["error_count"]
                    metadata.last_error = row["last_error"]
                    metadata.performance_metrics = row["performance_metrics"] or {}

    async def _save_projection_metadata(self, metadata: ProjectionMetadata) -> None:
        """Save projection metadata to the database."""
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO projection_metadata (
                    projection_name, last_processed_position, last_updated,
                    status, strategy, error_count, last_error, performance_metrics
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (projection_name) DO UPDATE SET
                    last_processed_position = EXCLUDED.last_processed_position,
                    last_updated = EXCLUDED.last_updated,
                    status = EXCLUDED.status,
                    error_count = EXCLUDED.error_count,
                    last_error = EXCLUDED.last_error,
                    performance_metrics = EXCLUDED.performance_metrics
            """,
                metadata.projection_name,
                metadata.last_processed_position,
                metadata.last_updated,
                metadata.status.value,
                metadata.strategy.value,
                metadata.error_count,
                metadata.last_error,
                json.dumps(metadata.performance_metrics),
            )


# Factory function for easy setup
async def create_projection_manager(
    connection_pool: asyncpg.Pool, event_store_pool: asyncpg.Pool
) -> ProjectionManager:
    """Create a projection manager with default read models."""
    manager = ProjectionManager(connection_pool, event_store_pool)

    # Register default read models
    workflow_status_model = WorkflowStatusReadModel(connection_pool)
    workflow_metrics_model = WorkflowMetricsReadModel(connection_pool)

    manager.register_read_model(workflow_status_model, ProjectionStrategy.REALTIME)
    manager.register_read_model(workflow_metrics_model, ProjectionStrategy.BATCH)

    return manager


# Example usage and integration
async def setup_read_model_tables(pool: asyncpg.Pool) -> None:
    """Set up the database tables for read models."""
    async with pool.acquire() as conn:
        # Workflow Status View table
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS workflow_status_view (
                workflow_id VARCHAR PRIMARY KEY,
                name VARCHAR NOT NULL,
                created_at TIMESTAMP WITH TIME ZONE NOT NULL,
                started_at TIMESTAMP WITH TIME ZONE,
                ended_at TIMESTAMP WITH TIME ZONE,
                updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
                status VARCHAR NOT NULL,
                created_by VARCHAR,
                estimated_duration INTEGER,
                result JSONB,
                error_message TEXT
            )
        """
        )

        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_workflow_status_status
            ON workflow_status_view (status)
        """
        )

        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_workflow_status_created_at
            ON workflow_status_view (created_at)
        """
        )

        # Workflow Metrics table
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS workflow_metrics (
                id SERIAL PRIMARY KEY,
                workflow_id VARCHAR NOT NULL,
                metric_type VARCHAR NOT NULL,
                value NUMERIC NOT NULL,
                timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
                metadata JSONB
            )
        """
        )

        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_workflow_metrics_workflow_id
            ON workflow_metrics (workflow_id)
        """
        )

        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_workflow_metrics_type_timestamp
            ON workflow_metrics (metric_type, timestamp)
        """
        )

        # Step Metrics table
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS step_metrics (
                id SERIAL PRIMARY KEY,
                workflow_id VARCHAR NOT NULL,
                step_id VARCHAR NOT NULL,
                step_name VARCHAR,
                duration_ms BIGINT NOT NULL,
                timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
                metadata JSONB
            )
        """
        )

        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_step_metrics_workflow_id
            ON step_metrics (workflow_id)
        """
        )

        logger.info("Read model tables initialized successfully")


if __name__ == "__main__":
    # Example of how to use the projection manager
    async def main():
        # This would typically be called from your application startup

        # Create connection pools (example)
        connection_pool = await asyncpg.create_pool(
            "postgresql://user:password@localhost/opex_orchestration"
        )
        event_store_pool = await asyncpg.create_pool(
            "postgresql://user:password@localhost/opex_orchestration"
        )

        # Set up read model tables
        await setup_read_model_tables(connection_pool)

        # Create and start projection manager
        manager = await create_projection_manager(connection_pool, event_store_pool)
        await manager.start_all_projections()

        try:
            # Let it run (in real application, this would be your main event loop)
            await asyncio.sleep(3600)  # Run for 1 hour
        finally:
            await manager.stop_all_projections()
            await connection_pool.close()
            await event_store_pool.close()

    # Uncomment to run example
    # asyncio.run(main())
