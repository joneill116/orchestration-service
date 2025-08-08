import uuid
from datetime import datetime
from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from dependency_injector.wiring import inject, Provide
from container import Container

from api.dependencies import get_workflow_repository
from api.schemas import (
    Component,
    ComponentType,
    Connection,
    Workflow,
    WorkflowCreate,
    WorkflowStatus,
)
from repositories.workflow_repository import WorkflowRepository


# --- Domain Service Stubs ---
class WorkflowService:
    def __init__(self, repository: WorkflowRepository):
        self.repository = repository

    async def create_workflow(self, workflow_data: WorkflowCreate) -> Workflow:
        return await self.repository.create_workflow(workflow_data)

    async def add_component(self, workflow_id: str, component: Component) -> Workflow:
        workflow = await self.repository.get_workflow_by_id(workflow_id)
        if not workflow:
            raise HTTPException(status_code=404, detail="Workflow not found")
        workflow.components.append(component)
        return await self.repository.update_workflow(
            workflow_id, {"components": [comp.dict() for comp in workflow.components]}
        )


class WorkflowExecutionService:
    def __init__(self, repository: WorkflowRepository, executor):
        self.repository = repository
        self.executor = executor

    async def execute_workflow(self, workflow_id: str) -> str:
        workflow = await self.repository.get_workflow_by_id(workflow_id)
        if not workflow:
            raise HTTPException(status_code=404, detail="Workflow not found")
        workflow_data = {
            "id": workflow.id,
            "name": workflow.name,
            "components": [comp.dict() for comp in workflow.components],
            "connections": [conn.dict() for conn in workflow.connections],
        }
        return await self.executor.execute(workflow_data)



router = APIRouter()


@router.get("/test")
async def test_endpoint():
    """Simple test endpoint to verify API is working"""
    return {
        "status": "ok",
        "message": "Orchestration API is working",
        "timestamp": datetime.utcnow().isoformat(),
    }


@router.get("/workflows", response_model=List[Workflow])
@inject
async def list_workflows(
    status: Optional[str] = Query(None, description="Filter by status"),
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=100),
    workflow_app_service = Depends(Provide[Container.workflow_app_service]),
):
    """List all workflows with optional filtering using DI application service"""
    # Adapt input to query object as needed
    # For now, just call the service method (update as needed for your query object)
    workflows = await workflow_app_service.list_workflows(status=status, skip=skip, limit=limit)
    return workflows


@router.post("/workflows", response_model=Workflow)
@inject
async def create_workflow(
    workflow_data: WorkflowCreate,
    workflow_app_service = Depends(Provide[Container.workflow_app_service]),
):
    """Create a new workflow using DI application service"""
    try:
        # Adapt input to command object as needed
        command = workflow_data  # Replace with actual command if needed
        return await workflow_app_service.create_workflow(command)
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Failed to create workflow: {str(e)}"
        )


@router.get("/workflows/{workflow_id}", response_model=Workflow)
@inject
async def get_workflow(
    workflow_id: str,
    workflow_app_service = Depends(Provide[Container.workflow_app_service]),
):
    """Get a specific workflow by ID using DI application service"""
    workflow = await workflow_app_service.get_workflow(workflow_id)
    if not workflow:
        raise HTTPException(status_code=404, detail="Workflow not found")
    return workflow


@router.put("/workflows/{workflow_id}", response_model=Workflow)
@inject
async def update_workflow(
    workflow_id: str,
    workflow_data: WorkflowCreate,
    workflow_app_service = Depends(Provide[Container.workflow_app_service]),
):
    """Update an existing workflow using DI application service"""
    # Adapt input to command object as needed
    command = workflow_data  # Replace with actual command if needed
    workflow = await workflow_app_service.update_workflow(workflow_id, command)
    if not workflow:
        raise HTTPException(status_code=404, detail="Workflow not found")
    return workflow


@router.delete("/workflows/{workflow_id}")
@inject
async def delete_workflow(
    workflow_id: str,
    workflow_app_service = Depends(Provide[Container.workflow_app_service]),
):
    """Delete a workflow (soft delete - archives it) using DI application service"""
    success = await workflow_app_service.delete_workflow(workflow_id)
    if not success:
        raise HTTPException(status_code=404, detail="Workflow not found")
    return {"message": "Workflow archived successfully"}


@router.post("/workflows/{workflow_id}/components", response_model=Workflow)
@inject
async def add_component(
    workflow_id: str,
    component: Component,
    workflow_app_service = Depends(Provide[Container.workflow_app_service]),
):
    """Add a component to a workflow using DI application service"""
    return await workflow_app_service.add_component(workflow_id, component)


@router.post("/workflows/{workflow_id}/execute")
@inject
async def execute_workflow(
    workflow_id: str,
    workflow_app_service = Depends(Provide[Container.workflow_app_service]),
):
    """Execute a workflow using DI application service"""
    execution_id = await workflow_app_service.execute_workflow(workflow_id)
    return {
        "execution_id": execution_id,
        "status": "started",
        "workflow_id": workflow_id,
    }


@router.get("/components/types")
async def get_component_types():
    """Get available component types and their configurations (static, no DI needed)"""
    return {
        "types": [
            {
                "type": ComponentType.ACQUISITION,
                "name": "Data Acquisition",
                "description": "Collect data from various sources",
                "icon": "database",
                "color": "#3B82F6",
            },
            {
                "type": ComponentType.TRANSFORMATION,
                "name": "Transformation",
                "description": "Transform and reshape data",
                "icon": "shuffle",
                "color": "#8B5CF6",
            },
            {
                "type": ComponentType.TECHNICAL_QUALITY,
                "name": "Technical Quality",
                "description": "Validate data quality",
                "icon": "check-circle",
                "color": "#10B981",
            },
            {
                "type": ComponentType.BUSINESS_QUALITY,
                "name": "Business Quality",
                "description": "Apply business rules",
                "icon": "briefcase",
                "color": "#F59E0B",
            },
            {
                "type": ComponentType.ENRICHMENT,
                "name": "Enrichment",
                "description": "Enhance data with additional information",
                "icon": "plus-circle",
                "color": "#6366F1",
            },
            {
                "type": ComponentType.PUBLISH,
                "name": "Publish",
                "description": "Send data to destinations",
                "icon": "upload",
                "color": "#EF4444",
            },
        ]
    }


@router.get("/executions/{execution_id}")
async def get_execution_status(execution_id: str, request: Request):
    """Get execution status and events (event_store from app state)"""
    event_store = request.app.state.event_store

    # Validate UUID format
    try:
        uuid.UUID(execution_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid execution ID format")

    # Get all events for this execution
    events = await event_store.get_events(execution_id=execution_id)

    if not events:
        raise HTTPException(status_code=404, detail="Execution not found")

    # Determine status
    status = "running"
    for event in events:
        if event.event_type == "workflow.completed":
            status = "completed"
        elif event.event_type == "workflow.failed":
            status = "failed"

    return {
        "execution_id": execution_id,
        "status": status,
        "event_count": len(events),
        "events": [
            {
                "event_type": event.event_type,
                "actor": event.actor,
                "timestamp": event.timestamp.isoformat(),
            }
            for event in events[-10:]  # Last 10 events
        ],
    }
