from datetime import date as Date, timedelta
from math import isfinite
from statistics import mean

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from api.experimental_rf import router as experimental_rf_router


app = FastAPI(
    title="EV Charging API",
    description="Local API for the EV charging project.",
    version="0.1.0",
)


@app.get("/")
def home():
    return {
        "message": "EV charging API is running",
        "documentation": "/docs",
    }


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "ev-charging-api",
    }


class DailyEnergy(BaseModel):
    date: Date
    energy_kwh: float = Field(..., ge=0)


class BaselineForecastRequest(BaseModel):
    forecast_date: Date
    history: list[DailyEnergy]


class BaselineForecastResponse(BaseModel):
    forecast_date: Date
    forecast_kwh: float
    unit: str
    method: str
    target: str
    history_start: Date
    history_end: Date


@app.post(
    "/forecast/baseline",
    response_model=BaselineForecastResponse,
)
def forecast_baseline(data: BaselineForecastRequest):
    if len(data.history) != 7:
        raise HTTPException(
            status_code=422,
            detail="Provide exactly 7 daily history entries.",
        )

    history_dates = [entry.date for entry in data.history]

    if len(set(history_dates)) != 7:
        raise HTTPException(
            status_code=422,
            detail="Each history date must appear only once.",
        )

    try:
        expected_dates = {
            data.forecast_date - timedelta(days=i)
            for i in range(1, 8)
        }
    except OverflowError as exc:
        raise HTTPException(
            status_code=422,
            detail="Forecast date must have 7 earlier calendar days.",
        ) from exc

    if set(history_dates) != expected_dates:
        raise HTTPException(
            status_code=422,
            detail=(
                "History must contain each of the 7 days "
                "immediately before forecast_date."
            ),
        )

    if any(not isfinite(entry.energy_kwh) for entry in data.history):
        raise HTTPException(
            status_code=422,
            detail="All energy values must be finite numbers.",
        )

    prediction = mean(entry.energy_kwh for entry in data.history)

    return {
        "forecast_date": data.forecast_date,
        "forecast_kwh": prediction,
        "unit": "kWh",
        "method": "previous_7_calendar_day_mean",
        "target": "session_energy_grouped_by_connection_date",
        "history_start": min(expected_dates),
        "history_end": max(expected_dates),
    }

app.include_router(experimental_rf_router)