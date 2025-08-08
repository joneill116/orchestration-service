"""
SQLAlchemy ORM models for workflow entities
Enterprise-grade database models with proper relationships and constraints
"""

import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional

from sqlalchemy import (
    JSON,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import relationship

Base = declarative_base()


class WorkflowEntity(Base):
    """
    SQLAlchemy entity for workflow persistence
    Implements proper database constraints and relationships
    """

    __tablename__ = "workflows"

    # Primary key
    id = Column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))

    # Core workflow attributes
    name = Column(String(255), nullable=False)
    description = Column(Text)
    severity = Column(String(50))
    solutions = Column(Text)
    status = Column(String(50), nullable=False, default="DRAFT")

    # Versioning and audit fields
    version = Column(Integer, nullable=False, default=1)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    updated_at = Column(
        DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow
    )

    # JSON fields for complex data
    components = Column(JSON, default=list)
    connections = Column(JSON, default=list)
    metadata = Column(JSON, default=dict)

    # Relationships
    executions = relationship(
        "WorkflowExecutionEntity",
        back_populates="workflow",
        cascade="all, delete-orphan",
    )

    # Indexes for performance
    __table_args__ = (
        Index("ix_workflows_name", "name"),
        Index("ix_workflows_status", "status"),
        Index("ix_workflows_severity", "severity"),
        Index("ix_workflows_created_at", "created_at"),
        Index("ix_workflows_updated_at", "updated_at"),
        UniqueConstraint("name", "version", name="uq_workflow_name_version"),
    )

    def to_domain_object(self):
        """Convert entity to domain object"""
        from models import Component, Connection, Workflow, WorkflowStatus

        return Workflow(
            id=self.id,
            name=self.name,
            description=self.description,
            severity=self.severity,
            solutions=self.solutions,
            status=WorkflowStatus(self.status),
            components=[Component(**comp) for comp in (self.components or [])],
            connections=[Connection(**conn) for conn in (self.connections or [])],
            version=self.version,
            created_at=self.created_at,
            updated_at=self.updated_at,
            metadata=self.metadata or {},
        )

    @classmethod
    def from_domain_object(cls, workflow):
        """Create entity from domain object"""
        return cls(
            id=workflow.id,
            name=workflow.name,
            description=workflow.description,
            severity=workflow.severity,
            solutions=workflow.solutions,
            status=(
                workflow.status.value
                if hasattr(workflow.status, "value")
                else str(workflow.status)
            ),
            components=[
                comp.dict() if hasattr(comp, "dict") else comp
                for comp in (workflow.components or [])
            ],
            connections=[
                conn.dict() if hasattr(conn, "dict") else conn
                for conn in (workflow.connections or [])
            ],
            version=getattr(workflow, "version", 1),
            created_at=getattr(workflow, "created_at", datetime.utcnow()),
            updated_at=getattr(workflow, "updated_at", datetime.utcnow()),
            metadata=getattr(workflow, "metadata", {}),
        )


class WorkflowExecutionEntity(Base):
    """
    SQLAlchemy entity for workflow execution tracking
    """

    __tablename__ = "workflow_executions"

    # Primary key
    id = Column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))

    # Foreign key to workflow
    workflow_id = Column(String(36), ForeignKey("workflows.id"), nullable=False)

    # Execution attributes
    status = Column(String(50), nullable=False)
    started_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    completed_at = Column(DateTime)
    error_message = Column(Text)

    # Execution context
    actor = Column(String(255))
    trigger = Column(String(100))
    execution_context = Column(JSON, default=dict)

    # Relationship back to workflow
    workflow = relationship("WorkflowEntity", back_populates="executions")

    # Indexes for performance
    __table_args__ = (
        Index("ix_executions_workflow_id", "workflow_id"),
        Index("ix_executions_status", "status"),
        Index("ix_executions_started_at", "started_at"),
    )
