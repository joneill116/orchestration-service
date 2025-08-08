import pytest
from fastapi.testclient import TestClient

from src.main import app

client = TestClient(app)


def test_api_health():
    resp = client.get("/test")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


def test_workflow_lifecycle():
    # Create workflow
    workflow_data = {
        "name": "Test Workflow",
        "description": "A test workflow",
        "severity": "low",
        "solutions": [],
        "components": [],
        "connections": [],
    }
    create_resp = client.post("/workflows", json=workflow_data)
    assert create_resp.status_code == 200
    workflow = create_resp.json()
    workflow_id = workflow["id"]

    # Get workflow
    get_resp = client.get(f"/workflows/{workflow_id}")
    assert get_resp.status_code == 200
    assert get_resp.json()["name"] == "Test Workflow"

    # Update workflow
    update_data = workflow_data.copy()
    update_data["description"] = "Updated description"
    put_resp = client.put(f"/workflows/{workflow_id}", json=update_data)
    assert put_resp.status_code == 200
    assert put_resp.json()["description"] == "Updated description"

    # Delete workflow
    del_resp = client.delete(f"/workflows/{workflow_id}")
    assert del_resp.status_code == 200
    assert "archived" in del_resp.json()["message"].lower()
