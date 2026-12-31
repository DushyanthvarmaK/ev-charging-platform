import pytest
from fastapi.testclient import TestClient

from api.main import app


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


def test_home_endpoint_points_to_documentation(client):
    response = client.get("/")

    assert response.status_code == 200
    assert response.json() == {
        "message": "EV charging API is running",
        "documentation": "/docs",
    }


def test_openapi_lists_current_api_routes(client):
    response = client.get("/openapi.json")

    assert response.status_code == 200
    paths = response.json()["paths"]
    assert {
        "/",
        "/health",
        "/forecast/baseline",
        "/forecast/experimental-rf/status",
        "/forecast/experimental-rf",
    } <= set(paths)


def test_experimental_forecast_rejects_wrong_history_length_before_model_load(
    client,
):
    response = client.post(
        "/forecast/experimental-rf",
        json={
            "forecast_date": "2021-09-14",
            "history": [
                {"date": "2021-09-13", "energy_kwh": 20},
            ],
        },
    )

    assert response.status_code == 422
    assert "exactly 14" in response.json()["detail"]
