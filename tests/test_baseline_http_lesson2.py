import pytest
from fastapi.testclient import TestClient

from api.main import app


@pytest.fixture
def client():
    test_client = TestClient(app)
    yield test_client
    test_client.close()


@pytest.fixture
def forecast_payload():
    return {
        "forecast_date": "2021-09-14",
        "history": [
            {"date": "2021-09-07", "energy_kwh": 10},
            {"date": "2021-09-08", "energy_kwh": 20},
            {"date": "2021-09-09", "energy_kwh": 30},
            {"date": "2021-09-10", "energy_kwh": 40},
            {"date": "2021-09-11", "energy_kwh": 50},
            {"date": "2021-09-12", "energy_kwh": 60},
            {"date": "2021-09-13", "energy_kwh": 70},
        ],
    }


def test_health_endpoint(client):
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "service": "ev-charging-api",
    }


def test_baseline_endpoint_returns_forecast(client, forecast_payload):
    response = client.post(
        "/forecast/baseline",
        json=forecast_payload,
    )

    assert response.status_code == 200

    result = response.json()
    assert result["forecast_kwh"] == 40.0
    assert result["unit"] == "kWh"
    assert result["history_start"] == "2021-09-07"
    assert result["history_end"] == "2021-09-13"


def test_baseline_endpoint_rejects_missing_history(client):
    response = client.post(
        "/forecast/baseline",
        json={"forecast_date": "2021-09-14"},
    )

    assert response.status_code == 422


def test_baseline_endpoint_rejects_negative_energy(client, forecast_payload):
    forecast_payload["history"][0]["energy_kwh"] = -1

    response = client.post(
        "/forecast/baseline",
        json=forecast_payload,
    )

    assert response.status_code == 422