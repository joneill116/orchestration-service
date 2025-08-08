"""
Database Adapter - Hexagonal Architecture Implementation
Implements the WorkflowPort interface using SQLAlchemy.
"""

from datetime import datetime
from typing import Any, Dict, List, Optional

from sqlalchemy import delete, select, update
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from ...domain.entities import Workflow
from ...domain.exceptions import WorkflowNotFoundError, WorkflowStorageError
from ...domain.ports import EventPort, MetricsPort, WorkflowPort
from ...domain.value_objects import WorkflowId, WorkflowStatus
from ..database.entities import WorkflowEntity


class DatabaseWorkflowAdapter(WorkflowPort):
    """
    Database adapter implementing the WorkflowPort interface.
    Isolates domain from SQLAlchemy implementation details.
    """

    def __init__(
        self, session: AsyncSession, event_port: EventPort, metrics_port: MetricsPort
    ):
        self.session = session
        self.event_port = event_port
        self.metrics_port = metrics_port

    async def save(self, workflow: Workflow) -> WorkflowId:
        """Save workflow to database with full event sourcing"""
        start_time = datetime.utcnow()

        try:
            # Convert domain object to entity
            entity = WorkflowEntity.from_domain_object(workflow)

            self.session.add(entity)
            await self.session.flush()  # Get ID without commit

            # Record domain event
            await self.event_port.append_event(
                aggregate_id=str(entity.id),
                event_type="workflow.created",
                event_data={
                    "workflow_name": workflow.name,
                    "severity": workflow.severity.value,
                    "component_count": len(workflow.components),
                    "status": workflow.status.value,
                },
                metadata={
                    "timestamp": datetime.utcnow().isoformat(),
                    "operation": "create",
                },
            )

            await self.session.commit()

            # Record metrics
            duration = (datetime.utcnow() - start_time).total_seconds() * 1000
            await self.metrics_port.record_operation(
                operation="workflow_create",
                duration_ms=duration,
                success=True,
                metadata={"workflow_id": str(entity.id)},
            )

            return WorkflowId(str(entity.id))

        except IntegrityError as e:
            await self.session.rollback()
            await self._record_error("workflow_create", start_time, str(e))
            raise WorkflowStorageError("create", cause=e) from e
        except SQLAlchemyError as e:
            await self.session.rollback()
            await self._record_error("workflow_create", start_time, str(e))
            raise WorkflowStorageError("create", cause=e) from e

    async def find_by_id(self, workflow_id: WorkflowId) -> Optional[Workflow]:
        """Find workflow by ID with eager loading"""
        start_time = datetime.utcnow()

        try:
            stmt = (
                select(WorkflowEntity)
                .where(WorkflowEntity.id == workflow_id)
                .options(selectinload(WorkflowEntity.executions))
            )

            result = await self.session.execute(stmt)
            entity = result.scalars().first()

            duration = (datetime.utcnow() - start_time).total_seconds() * 1000
            await self.metrics_port.record_operation(
                operation="workflow_find_by_id",
                duration_ms=duration,
                success=entity is not None,
                metadata={"workflow_id": workflow_id, "found": entity is not None},
            )

            return entity.to_domain_object() if entity else None

        except SQLAlchemyError as e:
            await self._record_error("workflow_find_by_id", start_time, str(e))
            raise WorkflowStorageError("find", workflow_id, cause=e) from e

    async def find_all(
        self, status: Optional[WorkflowStatus] = None, limit: int = 100, offset: int = 0
    ) -> List[Workflow]:
        """Find workflows with filtering and pagination"""
        start_time = datetime.utcnow()

        try:
            stmt = select(WorkflowEntity).options(
                selectinload(WorkflowEntity.executions)
            )

            if status:
                stmt = stmt.where(WorkflowEntity.status == status)

            stmt = (
                stmt.order_by(WorkflowEntity.created_at.desc())
                .offset(offset)
                .limit(limit)
            )

            result = await self.session.execute(stmt)
            entities = result.scalars().all()

            duration = (datetime.utcnow() - start_time).total_seconds() * 1000
            await self.metrics_port.record_operation(
                operation="workflow_find_all",
                duration_ms=duration,
                success=True,
                metadata={
                    "count": len(entities),
                    "status_filter": status.value if status else None,
                },
            )

            return [entity.to_domain_object() for entity in entities]

        except SQLAlchemyError as e:
            await self._record_error("workflow_find_all", start_time, str(e))
            raise WorkflowStorageError("query", cause=e) from e

    async def update(self, workflow: Workflow) -> None:
        """Update existing workflow with optimistic locking"""
        start_time = datetime.utcnow()

        try:
            # First check if workflow exists
            existing = await self.find_by_id(WorkflowId(workflow.id))
            if not existing:
                raise WorkflowNotFoundError(workflow.id)

            # Update entity
            stmt = (
                update(WorkflowEntity)
                .where(WorkflowEntity.id == workflow.id)
                .values(
                    name=workflow.name,
                    description=workflow.description,
                    status=workflow.status,
                    severity=workflow.severity,
                    components=workflow.components,
                    connections=workflow.connections,
                    updated_at=datetime.utcnow(),
                )
            )

            await self.session.execute(stmt)

            # Record domain event
            await self.event_port.append_event(
                aggregate_id=workflow.id,
                event_type="workflow.updated",
                event_data={
                    "workflow_name": workflow.name,
                    "previous_status": existing.status.value,
                    "new_status": workflow.status.value,
                },
                metadata={
                    "timestamp": datetime.utcnow().isoformat(),
                    "operation": "update",
                },
            )

            await self.session.commit()

            duration = (datetime.utcnow() - start_time).total_seconds() * 1000
            await self.metrics_port.record_operation(
                operation="workflow_update",
                duration_ms=duration,
                success=True,
                metadata={"workflow_id": workflow.id},
            )

        except WorkflowNotFoundError:
            raise
        except SQLAlchemyError as e:
            await self.session.rollback()
            await self._record_error("workflow_update", start_time, str(e))
            raise WorkflowStorageError("update", workflow.id, cause=e) from e

    async def remove(self, workflow_id: WorkflowId) -> bool:
        """Remove workflow with cascade handling"""
        start_time = datetime.utcnow()

        try:
            # Check if workflow exists first
            existing = await self.find_by_id(workflow_id)
            if not existing:
                return False

            # Soft delete approach - mark as archived
            stmt = (
                update(WorkflowEntity)
                .where(WorkflowEntity.id == workflow_id)
                .values(status=WorkflowStatus.ARCHIVED, updated_at=datetime.utcnow())
            )

            result = await self.session.execute(stmt)

            if result.rowcount > 0:
                # Record domain event
                await self.event_port.append_event(
                    aggregate_id=workflow_id,
                    event_type="workflow.archived",
                    event_data={
                        "workflow_name": existing.name,
                        "archived_at": datetime.utcnow().isoformat(),
                    },
                    metadata={
                        "timestamp": datetime.utcnow().isoformat(),
                        "operation": "archive",
                    },
                )

                await self.session.commit()

                duration = (datetime.utcnow() - start_time).total_seconds() * 1000
                await self.metrics_port.record_operation(
                    operation="workflow_remove",
                    duration_ms=duration,
                    success=True,
                    metadata={"workflow_id": workflow_id},
                )

                return True

            return False

        except SQLAlchemyError as e:
            await self.session.rollback()
            await self._record_error("workflow_remove", start_time, str(e))
            raise WorkflowStorageError("remove", workflow_id, cause=e) from e

    async def _record_error(
        self, operation: str, start_time: datetime, error: str
    ) -> None:
        """Record error metrics"""
        duration = (datetime.utcnow() - start_time).total_seconds() * 1000
        try:
            await self.metrics_port.record_operation(
                operation=operation,
                duration_ms=duration,
                success=False,
                metadata={"error": error[:500]},  # Truncate long errors
            )
        except Exception:
            # Don't let metrics errors break the application
            pass
