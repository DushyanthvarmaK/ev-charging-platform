from datetime import date

from api.main import BaselineForecastRequest, forecast_baseline
import pytest
from fastapi import HTTPException

def test_baseline_forecast_with_unordered_history():
    # Arrange: prepare seven days immediately before the forecast date.
    request = BaselineForecastRequest(
        forecast_date="2021-09-14",
        history=[
            {"date": "2021-09-13", "energy_kwh": 70},
            {"date": "2021-09-07", "energy_kwh": 10},
            {"date": "2021-09-11", "energy_kwh": 50},
            {"date": "2021-09-09", "energy_kwh": 30},
            {"date": "2021-09-12", "energy_kwh": 60},
            {"date": "2021-09-08", "energy_kwh": 20},
            {"date": "2021-09-10", "energy_kwh": 40},
        ],
    )

    # Act: call the actual project function.
    result = forecast_baseline(request)

    # Assert: check the forecast and history period.
    assert result["forecast_kwh"] == 40.0
    assert result["history_start"] == date(2021, 9, 7)
    assert result["history_end"] == date(2021, 9, 13)
    assert result["unit"] == "kWh"

@pytest.mark.parametrize(
    ("days", "expected_message"),
    [
        ([7, 8, 9, 10, 11, 12], "exactly 7"),
        ([7, 8, 9, 10, 11, 12, 12], "only once"),
        ([7, 8, 9, 10, 11, 12, 14], "immediately before"),
    ],
    ids=["missing-day", "duplicate-day", "forecast-day"],
)
def test_baseline_rejects_invalid_history(days, expected_message):
    history = [
        {"date": f"2021-09-{day:02d}", "energy_kwh": 10}
        for day in days
    ]

    request = BaselineForecastRequest(
        forecast_date="2021-09-14",
        history=history,
    )

    with pytest.raises(HTTPException) as error:
        forecast_baseline(request)

    assert error.value.status_code == 422
    assert expected_message in error.value.detail