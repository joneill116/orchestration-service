"""
Enhanced Database Entities with Event Sourcing Support
"""

from datetime import datetime
from typing import Any, Dict, List
from uuid import uuid4

from sqlalchemy import (
    JSON,
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import relationship

from ...domain.entities import Workflow
from ...domain.value_objects import Severity, WorkflowStatus

Base = declarative_base()


class EventEntity(Base):
    """Event sourcing entity for audit trails"""

    __tablename__ = "events"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid4)
    aggregate_id = Column(String(255), nullable=False, index=True)
    sequence_number = Column(Integer, nullable=False)
    event_type = Column(String(100), nullable=False)
    event_data = Column(JSON, nullable=False)
    metadata = Column(JSON, default=dict)
    timestamp = Column(DateTime, default=datetime.utcnow, index=True)

    __table_args__ = (
        Index("ix_aggregate_sequence", "aggregate_id", "sequence_number", unique=True),
        Index("ix_event_type_timestamp", "event_type", "timestamp"),
    )


class WorkflowEntity(Base):
    """Enhanced workflow entity with proper constraints"""

    __tablename__ = "workflows"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid4)
    name = Column(String(255), nullable=False)
    description = Column(Text)
    status = Column(String(20), nullable=False, default=WorkflowStatus.DRAFT.value)
    severity = Column(String(20), nullable=False, default=Severity.MEDIUM.value)
    components = Column(JSON, default=list)
    connections = Column(JSON, default=list)
    created_at = Column(DateTime, default=datetime.utcnow, index=True)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    created_by = Column(String(255), default="system")
    version = Column(Integer, default=1)
    is_active = Column(Boolean, default=True)

    # Relationships
    executions = relationship(
        "WorkflowExecutionEntity", back_populates="workflow", lazy="select"
    )

    __table_args__ = (
        Index("ix_workflow_status_created", "status", "created_at"),
        Index("ix_workflow_severity", "severity"),
        Index("ix_workflow_active", "is_active"),
    )

    @classmethod
    def from_domain_object(cls, workflow: Workflow) -> "WorkflowEntity":
        """Create entity from domain object"""
        return cls(
            id=workflow.id if workflow.id else uuid4(),
            name=workflow.name,
            description=workflow.description,
            status=(
                workflow.status.value
                if hasattr(workflow.status, "value")
                else workflow.status
            ),
            severity=(
                workflow.severity.value
                if hasattr(workflow.severity, "value")
                else workflow.severity
            ),
            components=workflow.components or [],
            connections=workflow.connections or [],
            created_by=getattr(workflow, "created_by", "system"),
            version=getattr(workflow, "version", 1),
        )

    def to_domain_object(self) -> Workflow:
        """Convert entity to domain object"""
        return Workflow(
            id=str(self.id),
            name=self.name,
            description=self.description,
            status=(
                WorkflowStatus(self.status)
                if isinstance(self.status, str)
                else self.status
            ),
            severity=(
                Severity(self.severity)
                if isinstance(self.severity, str)
                else self.severity
            ),
            components=self.components or [],
            connections=self.connections or [],
            created_at=self.created_at,
            updated_at=self.updated_at,
        )


class WorkflowExecutionEntity(Base):
    """Workflow execution tracking with metrics"""

    __tablename__ = "workflow_executions"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid4)
    workflow_id = Column(
        UUID(as_uuid=True), ForeignKey("workflows.id"), nullable=False, index=True
    )
    execution_id = Column(String(255), nullable=False, unique=True, index=True)
    status = Column(String(20), nullable=False, default="PENDING")
    started_at = Column(DateTime, default=datetime.utcnow)
    completed_at = Column(DateTime)
    duration_ms = Column(Integer)
    success = Column(Boolean)
    error_message = Column(Text)
    metrics = Column(JSON, default=dict)

    # Relationship
    workflow = relationship("WorkflowEntity", back_populates="executions")

    __table_args__ = (
        Index("ix_execution_status_started", "status", "started_at"),
        Index("ix_execution_workflow_started", "workflow_id", "started_at"),
    )


class MetricsEntity(Base):
    """Metrics storage for observability"""

    __tablename__ = "metrics"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid4)
    metric_name = Column(String(255), nullable=False, index=True)
    metric_type = Column(String(50), nullable=False)  # counter, histogram, gauge
    value = Column(JSON, nullable=False)
    labels = Column(JSON, default=dict)
    timestamp = Column(DateTime, default=datetime.utcnow, index=True)

    __table_args__ = (Index("ix_metrics_name_timestamp", "metric_name", "timestamp"),)
