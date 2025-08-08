from fastapi import Depends, Request

from src.repositories.workflow_repository import WorkflowRepository


async def get_workflow_repository(request: Request) -> WorkflowRepository:
    """
    Dependency provider for FastAPI dependency injection.
    Uses application state to get properly initialized dependencies.
    """
    db_session = request.app.state.db_session
    event_store = request.app.state.event_store
    observability = request.app.state.observability
    return WorkflowRepository(db_session, event_store, observability)
