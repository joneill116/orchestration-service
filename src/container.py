"""
Dependency Injection container for orchestration-service
World-class setup using python-dependency-injector.
"""

from dependency_injector import containers, providers
from application.workflow_service import WorkflowApplicationService
from application.cross_cutting_services import NotificationService, MetricsService, SLOService
from application.validators import WorkflowValidationService
from domain.ports import WorkflowPort, EventPort, MetricsPort, NotificationPort, ValidationPort
from engine.runtime.workflow_executor import WorkflowExecutor
from domain.value_objects import WorkflowLimits, ServiceLevelObjective
from event_bus import EventBus


class Container(containers.DeclarativeContainer):
    # Event bus singleton for application-wide use
    event_bus = providers.Singleton(EventBus)
    wiring_config = containers.WiringConfiguration(packages=["api"])

    # Core domain and infra providers (to be replaced with real implementations)
    workflow_port = providers.Dependency(instance_of=WorkflowPort)
    event_port = providers.Dependency(instance_of=EventPort)
    metrics_port = providers.Dependency(instance_of=MetricsPort)
    notification_port = providers.Dependency(instance_of=NotificationPort)
    validation_port = providers.Dependency(instance_of=ValidationPort)
    workflow_executor = providers.Dependency(instance_of=WorkflowExecutor)

    # Value objects
    limits = providers.Singleton(WorkflowLimits)
    slo = providers.Singleton(ServiceLevelObjective)

    # Cross-cutting services
    notification_service = providers.Singleton(NotificationService)
    metrics_service = providers.Singleton(MetricsService)
    slo_service = providers.Singleton(SLOService, slo=slo)
    validation_service = providers.Singleton(WorkflowValidationService, limits=limits)

    # Application service
    workflow_app_service = providers.Factory(
        WorkflowApplicationService,
        workflow_port=workflow_port,
        event_port=event_port,
        metrics_port=metrics_port,
        notification_port=notification_port,
        validation_port=validation_port,
        workflow_executor=workflow_executor,
        limits=limits,
        slo=slo,
    )
