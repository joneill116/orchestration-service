"""
Event Store Adapter - Event Sourcing Implementation
Implements the EventPort interface for comprehensive audit trails.
"""

import json
from datetime import datetime
from typing import Any, Dict, List, Optional

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from ...domain.ports import EventPort
from ..database.entities import EventEntity


class EventStoreAdapter(EventPort):
    """
    Event store implementation using PostgreSQL.
    Provides immutable audit log for all domain events.
    """

    def __init__(self, session: AsyncSession):
        self.session = session

    async def append_event(
        self,
        aggregate_id: str,
        event_type: str,
        event_data: Dict[str, Any],
        metadata: Dict[str, Any] = None,
    ) -> None:
        """Append event to the event stream with idempotency"""

        # Get next sequence number for this aggregate
        seq_result = await self.session.execute(
            select(func.coalesce(func.max(EventEntity.sequence_number), 0) + 1).where(
                EventEntity.aggregate_id == aggregate_id
            )
        )
        sequence_number = seq_result.scalar()

        # Create event entity
        event_entity = EventEntity(
            aggregate_id=aggregate_id,
            sequence_number=sequence_number,
            event_type=event_type,
            event_data=event_data,
            metadata=metadata or {},
            timestamp=datetime.utcnow(),
        )

        # Insert with conflict resolution
        stmt = (
            insert(EventEntity)
            .values(
                aggregate_id=event_entity.aggregate_id,
                sequence_number=event_entity.sequence_number,
                event_type=event_entity.event_type,
                event_data=event_entity.event_data,
                metadata=event_entity.metadata,
                timestamp=event_entity.timestamp,
            )
            .on_conflict_do_nothing(index_elements=["aggregate_id", "sequence_number"])
        )

        await self.session.execute(stmt)
        # Note: Don't commit here - let the calling service manage transactions

    async def get_events(
        self, aggregate_id: str, from_version: int = 0
    ) -> List[Dict[str, Any]]:
        """Retrieve events for aggregate from specified version"""

        stmt = (
            select(EventEntity)
            .where(EventEntity.aggregate_id == aggregate_id)
            .where(EventEntity.sequence_number >= from_version)
            .order_by(EventEntity.sequence_number)
        )

        result = await self.session.execute(stmt)
        events = result.scalars().all()

        return [
            {
                "aggregate_id": event.aggregate_id,
                "sequence_number": event.sequence_number,
                "event_type": event.event_type,
                "event_data": event.event_data,
                "metadata": event.metadata,
                "timestamp": event.timestamp.isoformat(),
            }
            for event in events
        ]

    async def get_aggregate_version(self, aggregate_id: str) -> int:
        """Get current version (highest sequence number) for aggregate"""

        result = await self.session.execute(
            select(func.coalesce(func.max(EventEntity.sequence_number), 0)).where(
                EventEntity.aggregate_id == aggregate_id
            )
        )

        return result.scalar()

    async def get_events_by_type(
        self, event_type: str, limit: int = 100, offset: int = 0
    ) -> List[Dict[str, Any]]:
        """Get events by type for analytics and monitoring"""

        stmt = (
            select(EventEntity)
            .where(EventEntity.event_type == event_type)
            .order_by(EventEntity.timestamp.desc())
            .offset(offset)
            .limit(limit)
        )

        result = await self.session.execute(stmt)
        events = result.scalars().all()

        return [
            {
                "aggregate_id": event.aggregate_id,
                "sequence_number": event.sequence_number,
                "event_type": event.event_type,
                "event_data": event.event_data,
                "metadata": event.metadata,
                "timestamp": event.timestamp.isoformat(),
            }
            for event in events
        ]
