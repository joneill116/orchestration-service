"""
Event handlers and subscribers for orchestration-service
Integrate with the event bus for cross-cutting concerns and side effects.
"""

from dependency_injector.wiring import inject, Provide
from container import Container
import logging

logger = logging.getLogger(__name__)

@inject
def on_workflow_created(payload, event_bus=Provide[Container.event_bus]):
    logger.info(f"Workflow created event received: {payload}")
    # Example: send notification, update audit log, etc.
    # ...

# Register subscribers on startup
@inject
def register_event_subscribers(event_bus=Provide[Container.event_bus]):
    event_bus.subscribe("workflow.created", on_workflow_created)
    # Add more subscriptions as needed
