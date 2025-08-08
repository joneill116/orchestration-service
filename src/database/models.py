"""
SQLAlchemy models for the orchestration service database tables.
These models are used by Alembic for migrations.
"""

import uuid

from sqlalchemy import (
    TIMESTAMP,
    BigInteger,
    Column,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.ext.declarative import declarative_base

Base = declarative_base()


class WorkflowEvent(Base):
    """Event Store table for workflow events"""

    __tablename__ = "workflow_events"

    # Use String for UUIDs to match EventStore usage
    event_id = Column(String(36), primary_key=True)
    workflow_id = Column(String(36), nullable=False, index=True)
    execution_id = Column(String(36), nullable=False, index=True)
    event_type = Column(String(100), nullable=False, index=True)
    event_version = Column(Integer, default=1)
    timestamp = Column(TIMESTAMP(timezone=True), nullable=False, index=True)
    actor = Column(String(255), nullable=False)
    data = Column(JSONB, nullable=False)
    event_metadata = Column(JSONB, nullable=False, default=dict)

    # Deterministic ordering
    sequence_number = Column(BigInteger, unique=True, autoincrement=True)

    # Timestamp for partitioning later if needed
    created_at = Column(
        TIMESTAMP(timezone=True), server_default=text("NOW()"), index=True
    )


class ExecutionSnapshot(Base):
    """Execution state snapshots for fast recovery"""

    __tablename__ = "execution_snapshots"

    snapshot_id = Column(String(36), primary_key=True)
    execution_id = Column(String(36), nullable=False, index=True)
    workflow_id = Column(String(36), nullable=False)
    sequence_number = Column(BigInteger, nullable=False)
    state = Column(JSONB, nullable=False)
    created_at = Column(TIMESTAMP(timezone=True), server_default=text("NOW()"))

    # Add the unique constraint that's in the migration
    __table_args__ = (
        UniqueConstraint(
            "execution_id", "sequence_number", name="uq_execution_sequence"
        ),
    )


# --- Workflow Builder Models ---


class Workflow(Base):
    """Workflow definition for builder UI"""

    __tablename__ = "workflows"
    id = Column(String(36), primary_key=True)
    name = Column(String(255), nullable=False)
    description = Column(Text, nullable=True)
    severity = Column(String(32), nullable=False)
    status = Column(String(32), nullable=False)
    solutions = Column(JSONB, nullable=False, default=list)
    created_at = Column(
        TIMESTAMP(timezone=True), server_default=text("NOW()"), nullable=False
    )
    updated_at = Column(
        TIMESTAMP(timezone=True), server_default=text("NOW()"), nullable=False
    )
    created_by = Column(String(255), nullable=False)


class Component(Base):
    """Workflow component/node"""

    __tablename__ = "components"
    id = Column(String(36), primary_key=True)
    workflow_id = Column(String(36), nullable=False, index=True)
    type = Column(String(64), nullable=False)
    name = Column(String(255), nullable=False)
    config = Column(JSONB, nullable=False, default=dict)
    position_x = Column(Integer, nullable=False)
    position_y = Column(Integer, nullable=False)


class Connection(Base):
    """Edge between workflow components"""

    __tablename__ = "connections"
    id = Column(String(36), primary_key=True)
    workflow_id = Column(String(36), nullable=False, index=True)
    source_id = Column(String(36), nullable=False)
    target_id = Column(String(36), nullable=False)
