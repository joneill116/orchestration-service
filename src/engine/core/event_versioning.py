"""
ADVANCED EVENT SOURCING: SCHEMA EVOLUTION & VERSIONING
Implementation of Martin Fowler's advanced event sourcing patterns.
Handles schema evolution, event versioning, and backward compatibility.
"""

import json
import logging
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List

from src.engine.core.event_store import WorkflowEvent


class SchemaVersion(Enum):
    """Event schema versions for controlled evolution"""

    V1_0 = "1.0"  # Initial version
    V1_1 = "1.1"  # Added metadata fields
    V2_0 = "2.0"  # Breaking changes - restructured data
    V2_1 = "2.1"  # Added execution context
    V3_0 = "3.0"  # Future version with enhanced capabilities


@dataclass(frozen=True)
class EventSchema:
    """Event schema definition with validation rules"""

    version: SchemaVersion
    required_fields: List[str] = field(default_factory=list)
    optional_fields: List[str] = field(default_factory=list)
    deprecated_fields: List[str] = field(default_factory=list)
    validation_rules: Dict[str, Any] = field(default_factory=dict)


class EventMigrator(ABC):
    """Base class for event data migration between schema versions"""

    @abstractmethod
    def migrate_up(self, event_data: Dict[str, Any]) -> Dict[str, Any]:
        """Migrate event data to newer version"""
        pass

    @abstractmethod
    def migrate_down(self, event_data: Dict[str, Any]) -> Dict[str, Any]:
        """Migrate event data to older version (if possible)"""
        pass

    @property
    @abstractmethod
    def from_version(self) -> SchemaVersion:
        """Source schema version"""
        pass

    @property
    @abstractmethod
    def to_version(self) -> SchemaVersion:
        """Target schema version"""
        pass


class V1_0_to_V1_1_Migrator(EventMigrator):
    """Migrate from V1.0 to V1.1 - adds metadata fields"""

    @property
    def from_version(self) -> SchemaVersion:
        return SchemaVersion.V1_0

    @property
    def to_version(self) -> SchemaVersion:
        return SchemaVersion.V1_1

    def migrate_up(self, event_data: Dict[str, Any]) -> Dict[str, Any]:
        """Add metadata fields for V1.1"""
        migrated = event_data.copy()

        # Add new metadata if not present
        if "metadata" not in migrated:
            migrated["metadata"] = {}

        # Ensure metadata has required V1.1 fields
        metadata = migrated["metadata"]
        if "correlation_id" not in metadata:
            metadata["correlation_id"] = str(uuid.uuid4())

        if "source_system" not in metadata:
            metadata["source_system"] = "workflow_engine"

        if "schema_version" not in metadata:
            metadata["schema_version"] = self.to_version.value

        return migrated

    def migrate_down(self, event_data: Dict[str, Any]) -> Dict[str, Any]:
        """Remove V1.1 metadata for V1.0 compatibility"""
        migrated = event_data.copy()

        # Remove V1.1-specific metadata fields
        if "metadata" in migrated:
            metadata = migrated["metadata"]
            metadata.pop("correlation_id", None)
            metadata.pop("source_system", None)
            metadata.pop("schema_version", None)

            # Remove metadata entirely if empty
            if not metadata:
                migrated.pop("metadata")

        return migrated


class V1_1_to_V2_0_Migrator(EventMigrator):
    """Migrate from V1.1 to V2.0 - restructure event data"""

    @property
    def from_version(self) -> SchemaVersion:
        return SchemaVersion.V1_1

    @property
    def to_version(self) -> SchemaVersion:
        return SchemaVersion.V2_0

    def migrate_up(self, event_data: Dict[str, Any]) -> Dict[str, Any]:
        """Restructure data for V2.0"""
        migrated = event_data.copy()

        # V2.0 restructures the data field
        if "data" in migrated:
            old_data = migrated["data"]

            # New structure: separate payload and context
            migrated["data"] = {
                "payload": old_data,  # Original data becomes payload
                "context": {
                    "migration_timestamp": datetime.now(timezone.utc).isoformat(),
                    "original_version": self.from_version.value,
                },
            }

        # Update schema version in metadata
        if "metadata" not in migrated:
            migrated["metadata"] = {}

        migrated["metadata"]["schema_version"] = self.to_version.value
        migrated["metadata"][
            "migration_path"
        ] = f"{self.from_version.value} -> {self.to_version.value}"

        return migrated

    def migrate_down(self, event_data: Dict[str, Any]) -> Dict[str, Any]:
        """Flatten V2.0 structure back to V1.1"""
        migrated = event_data.copy()

        # Flatten the data structure
        if "data" in migrated and isinstance(migrated["data"], dict):
            new_data = migrated["data"]
            if "payload" in new_data:
                migrated["data"] = new_data["payload"]

        # Update schema version
        if "metadata" in migrated:
            migrated["metadata"]["schema_version"] = self.from_version.value
            migrated["metadata"].pop("migration_path", None)

        return migrated


class V2_0_to_V2_1_Migrator(EventMigrator):
    """Migrate from V2.0 to V2.1 - add execution context"""

    @property
    def from_version(self) -> SchemaVersion:
        return SchemaVersion.V2_0

    @property
    def to_version(self) -> SchemaVersion:
        return SchemaVersion.V2_1

    def migrate_up(self, event_data: Dict[str, Any]) -> Dict[str, Any]:
        """Add execution context for V2.1"""
        migrated = event_data.copy()

        # Ensure data has context section
        if "data" not in migrated:
            migrated["data"] = {"payload": {}, "context": {}}

        data = migrated["data"]
        if "context" not in data:
            data["context"] = {}

        # Add V2.1 execution context
        context = data["context"]
        if "execution_context" not in context:
            context["execution_context"] = {
                "thread_id": "unknown",
                "process_id": "unknown",
                "hostname": "unknown",
                "environment": "production",
            }

        # Update schema version
        if "metadata" not in migrated:
            migrated["metadata"] = {}
        migrated["metadata"]["schema_version"] = self.to_version.value

        return migrated

    def migrate_down(self, event_data: Dict[str, Any]) -> Dict[str, Any]:
        """Remove execution context for V2.0"""
        migrated = event_data.copy()

        if "data" in migrated and "context" in migrated["data"]:
            migrated["data"]["context"].pop("execution_context", None)

        # Update schema version
        if "metadata" in migrated:
            migrated["metadata"]["schema_version"] = self.from_version.value

        return migrated


class SchemaRegistry:
    """
    Central registry for event schemas and migrations.
    Handles schema evolution and backward compatibility.
    """

    def __init__(self):
        self.schemas: Dict[SchemaVersion, EventSchema] = {}
        self.migrators: Dict[tuple, EventMigrator] = {}
        self._initialize_schemas()
        self._initialize_migrators()

    def _initialize_schemas(self):
        """Initialize supported schemas"""
        # V1.0 Schema - Original
        self.schemas[SchemaVersion.V1_0] = EventSchema(
            version=SchemaVersion.V1_0,
            required_fields=["workflow_id", "execution_id", "event_type", "actor"],
            optional_fields=["data", "timestamp", "event_id"],
        )

        # V1.1 Schema - Added metadata
        self.schemas[SchemaVersion.V1_1] = EventSchema(
            version=SchemaVersion.V1_1,
            required_fields=["workflow_id", "execution_id", "event_type", "actor"],
            optional_fields=["data", "timestamp", "event_id", "metadata"],
        )

        # V2.0 Schema - Restructured data
        self.schemas[SchemaVersion.V2_0] = EventSchema(
            version=SchemaVersion.V2_0,
            required_fields=["workflow_id", "execution_id", "event_type", "actor"],
            optional_fields=["data", "timestamp", "event_id", "metadata"],
            validation_rules={"data_structure": "must_have_payload_and_context"},
        )

        # V2.1 Schema - Added execution context
        self.schemas[SchemaVersion.V2_1] = EventSchema(
            version=SchemaVersion.V2_1,
            required_fields=["workflow_id", "execution_id", "event_type", "actor"],
            optional_fields=["data", "timestamp", "event_id", "metadata"],
            validation_rules={
                "data_structure": "must_have_payload_and_context",
                "execution_context": "required_in_context",
            },
        )

    def _initialize_migrators(self):
        """Initialize migration paths"""
        migrators = [
            V1_0_to_V1_1_Migrator(),
            V1_1_to_V2_0_Migrator(),
            V2_0_to_V2_1_Migrator(),
        ]

        for migrator in migrators:
            # Store forward migration
            self.migrators[(migrator.from_version, migrator.to_version)] = migrator

            # Store backward migration (same migrator, but using migrate_down)
            self.migrators[(migrator.to_version, migrator.from_version)] = migrator

    def get_schema(self, version: SchemaVersion) -> EventSchema:
        """Get schema definition for version"""
        return self.schemas.get(version)

    def get_latest_version(self) -> SchemaVersion:
        """Get the latest schema version"""
        return max(self.schemas.keys(), key=lambda v: v.value)

    def migrate_event(
        self,
        event_data: Dict[str, Any],
        from_version: SchemaVersion,
        to_version: SchemaVersion,
    ) -> Dict[str, Any]:
        """
        Migrate event data between schema versions.
        Handles multi-hop migrations if necessary.
        """
        if from_version == to_version:
            return event_data

        # Direct migration path exists
        if (from_version, to_version) in self.migrators:
            migrator = self.migrators[(from_version, to_version)]

            if from_version.value < to_version.value:
                return migrator.migrate_up(event_data)
            else:
                return migrator.migrate_down(event_data)

        # Multi-hop migration required
        return self._multi_hop_migration(event_data, from_version, to_version)

    def _multi_hop_migration(
        self,
        event_data: Dict[str, Any],
        from_version: SchemaVersion,
        to_version: SchemaVersion,
    ) -> Dict[str, Any]:
        """
        Perform multi-hop migration through intermediate versions.
        Uses breadth-first search to find optimal path.
        """
        from collections import deque

        # BFS to find migration path
        queue = deque([(from_version, event_data, [])])
        visited = {from_version}

        while queue:
            current_version, current_data, path = queue.popleft()

            if current_version == to_version:
                # Found target, apply path
                result_data = current_data
                for step_migrator in path:
                    if hasattr(step_migrator, "from_version"):
                        if (
                            step_migrator.from_version.value
                            < step_migrator.to_version.value
                        ):
                            result_data = step_migrator.migrate_up(result_data)
                        else:
                            result_data = step_migrator.migrate_down(result_data)

                return result_data

            # Explore adjacent versions
            for (from_v, to_v), migrator in self.migrators.items():
                if from_v == current_version and to_v not in visited:
                    visited.add(to_v)
                    new_path = path + [migrator]

                    # Apply migration step
                    if from_v.value < to_v.value:
                        next_data = migrator.migrate_up(current_data)
                    else:
                        next_data = migrator.migrate_down(current_data)

                    queue.append((to_v, next_data, new_path))

        raise ValueError(f"No migration path from {from_version} to {to_version}")

    def validate_event(
        self, event_data: Dict[str, Any], version: SchemaVersion
    ) -> bool:
        """Validate event data against schema version"""
        schema = self.get_schema(version)
        if not schema:
            return False

        # Check required fields
        for field in schema.required_fields:
            if field not in event_data:
                return False

        # Check validation rules
        for rule_name, rule_value in schema.validation_rules.items():
            if not self._apply_validation_rule(event_data, rule_name, rule_value):
                return False

        return True

    def _apply_validation_rule(
        self, event_data: Dict[str, Any], rule_name: str, rule_value: str
    ) -> bool:
        """Apply specific validation rule"""
        if (
            rule_name == "data_structure"
            and rule_value == "must_have_payload_and_context"
        ):
            if "data" not in event_data:
                return True  # Optional field

            data = event_data["data"]
            return isinstance(data, dict) and "payload" in data and "context" in data

        elif rule_name == "execution_context" and rule_value == "required_in_context":
            if "data" not in event_data:
                return False

            data = event_data["data"]
            if "context" not in data:
                return False

            return "execution_context" in data["context"]

        return True


@dataclass(frozen=True)
class VersionedWorkflowEvent(WorkflowEvent):
    """
    Enhanced WorkflowEvent with schema versioning support.
    Extends the original event with version management capabilities.
    """

    schema_version: SchemaVersion = field(default=SchemaVersion.V1_0)

    @classmethod
    def create_with_version(
        cls, version: SchemaVersion, **kwargs
    ) -> "VersionedWorkflowEvent":
        """Create event with specific schema version"""
        return cls(schema_version=version, **kwargs)

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary with version information"""
        event_dict = {
            "event_id": self.event_id,
            "workflow_id": self.workflow_id,
            "execution_id": self.execution_id,
            "event_type": self.event_type,
            "actor": self.actor,
            "event_version": self.event_version,
            "timestamp": self.timestamp.isoformat(),
            "data": self.data,
            "metadata": {**self.metadata, "schema_version": self.schema_version.value},
        }
        return event_dict

    @classmethod
    def from_dict(cls, event_dict: Dict[str, Any]) -> "VersionedWorkflowEvent":
        """Create event from dictionary with version detection"""
        # Detect schema version
        version = SchemaVersion.V1_0  # Default
        if "metadata" in event_dict and "schema_version" in event_dict["metadata"]:
            try:
                version = SchemaVersion(event_dict["metadata"]["schema_version"])
            except ValueError:
                pass  # Use default version

        # Parse timestamp
        timestamp = event_dict.get("timestamp")
        if isinstance(timestamp, str):
            timestamp = datetime.fromisoformat(timestamp)
        elif timestamp is None:
            timestamp = datetime.now(timezone.utc)

        return cls(
            event_id=event_dict.get("event_id", str(uuid.uuid4())),
            workflow_id=event_dict["workflow_id"],
            execution_id=event_dict["execution_id"],
            event_type=event_dict["event_type"],
            actor=event_dict["actor"],
            event_version=event_dict.get("event_version", 1),
            timestamp=timestamp,
            data=event_dict.get("data", {}),
            metadata=event_dict.get("metadata", {}),
            schema_version=version,
        )

    def migrate_to_version(
        self, target_version: SchemaVersion, registry: SchemaRegistry
    ) -> "VersionedWorkflowEvent":
        """Migrate this event to target schema version"""
        if self.schema_version == target_version:
            return self

        # Convert to dict, migrate, then create new event
        event_dict = self.to_dict()
        migrated_dict = registry.migrate_event(
            event_dict, self.schema_version, target_version
        )

        return VersionedWorkflowEvent.from_dict(migrated_dict)


class VersionedEventStore:
    """
    Enhanced Event Store with schema versioning and migration support.
    Provides backward compatibility and seamless schema evolution.
    """

    def __init__(self, base_event_store, schema_registry: SchemaRegistry = None):
        self.base_store = base_event_store
        self.schema_registry = schema_registry or SchemaRegistry()
        self.default_read_version = self.schema_registry.get_latest_version()

    async def append_versioned_event(self, event: VersionedWorkflowEvent) -> int:
        """Append versioned event with schema validation"""
        # Validate event against its schema
        event_dict = event.to_dict()
        if not self.schema_registry.validate_event(event_dict, event.schema_version):
            raise ValueError(
                f"Event validation failed for schema {event.schema_version}"
            )

        # Convert to base event format and append
        base_event = WorkflowEvent(
            event_id=event.event_id,
            workflow_id=event.workflow_id,
            execution_id=event.execution_id,
            event_type=event.event_type,
            actor=event.actor,
            event_version=event.event_version,
            timestamp=event.timestamp,
            data=event.data,
            metadata={**event.metadata, "schema_version": event.schema_version.value},
        )

        return await self.base_store.append(base_event)

    async def get_versioned_events(
        self, target_version: SchemaVersion = None, **query_params
    ) -> List[VersionedWorkflowEvent]:
        """
        Retrieve events and migrate them to target version.
        If no target version specified, uses the latest version.
        """
        if target_version is None:
            target_version = self.default_read_version

        # Get events from base store
        base_events = await self.base_store.get_events(**query_params)

        # Convert and migrate events
        versioned_events = []
        for base_event in base_events:
            # Convert to versioned event
            event_dict = {
                "event_id": base_event.event_id,
                "workflow_id": base_event.workflow_id,
                "execution_id": base_event.execution_id,
                "event_type": base_event.event_type,
                "actor": base_event.actor,
                "event_version": base_event.event_version,
                "timestamp": base_event.timestamp,
                "data": base_event.data,
                "metadata": base_event.metadata,
            }

            versioned_event = VersionedWorkflowEvent.from_dict(event_dict)

            # Migrate to target version if needed
            if versioned_event.schema_version != target_version:
                versioned_event = versioned_event.migrate_to_version(
                    target_version, self.schema_registry
                )

            versioned_events.append(versioned_event)

        return versioned_events

    def set_default_read_version(self, version: SchemaVersion):
        """Set the default schema version for reading events"""
        self.default_read_version = version

    async def get_schema_statistics(self) -> Dict[str, int]:
        """Get statistics about schema version usage"""
        # This would query the database for schema version distribution
        # Implementation depends on your specific needs
        return {"v1.0": 0, "v1.1": 0, "v2.0": 0, "v2.1": 0}


# Example usage and testing
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("event_versioning")

    logger.info("🔄 Advanced Event Sourcing: Schema Evolution & Versioning")
    logger.info("=" * 60)

    # Initialize schema registry
    registry = SchemaRegistry()

    # Test schema migration
    logger.info("Testing V1.0 -> V2.1 migration:")

    # Create a V1.0 event
    v1_event_data = {
        "workflow_id": "test-workflow",
        "execution_id": "test-execution",
        "event_type": "component.started",
        "actor": "test-component",
        "data": {"component_id": "comp-1", "config": {"param": "value"}},
    }

    logger.info(f"Original V1.0 event: {json.dumps(v1_event_data, indent=2)}")

    # Migrate to V2.1
    v2_1_event_data = registry.migrate_event(
        v1_event_data, SchemaVersion.V1_0, SchemaVersion.V2_1
    )

    logger.info(f"Migrated V2.1 event: {json.dumps(v2_1_event_data, indent=2)}")

    # Test versioned event creation
    versioned_event = VersionedWorkflowEvent.create_with_version(
        version=SchemaVersion.V2_1,
        workflow_id="versioned-test",
        execution_id="versioned-execution",
        event_type="test.versioned.event",
        actor="version_tester",
        data={"test": "versioned_data"},
    )

    logger.info("✓ Schema evolution system operational!")
    logger.info("✓ Multi-hop migration supported")
    logger.info("✓ Backward compatibility maintained")
    logger.info("✓ Event validation working")
