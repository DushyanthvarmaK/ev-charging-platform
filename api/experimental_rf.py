from datetime import date as Date, timedelta
from functools import lru_cache
import logging
from math import isfinite
import os
from statistics import mean

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter()
logger = logging.getLogger(__name__)

RAW_FEATURES = [
    "lag_1",
    "lag_7",
    "lag_14",
    "rolling_mean_7",
]

RF_FEATURE_COLUMNS = RAW_FEATURES + ["day_of_week"] + [
    f"{name}_missing" for name in RAW_FEATURES
]


class RFHistoryEntry(BaseModel):
    date: Date
    energy_kwh: float | None = Field(..., ge=0)


class RFForecastRequest(BaseModel):
    forecast_date: Date
    history: list[RFHistoryEntry]


class RFForecastResponse(BaseModel):
    forecast_date: Date
    forecast_kwh: float
    unit: str
    method: str
    target: str
    model_use: str
    missing_history_days: int


@lru_cache(maxsize=1)
def load_experimental_model():
    model_uri = os.getenv("EV_FORECAST_MODEL_URI")

    if not model_uri:
        raise RuntimeError("EV_FORECAST_MODEL_URI is not set.")

    import mlflow
    import mlflow.sklearn

    tracking_uri = os.getenv(
        "MLFLOW_TRACKING_URI",
        "http://127.0.0.1:5000",
    )

    mlflow.set_tracking_uri(tracking_uri)

    model = mlflow.sklearn.load_model(model_uri)

    trained_columns = getattr(model, "feature_names_in_", None)

    if (
        trained_columns is None
        or list(trained_columns) != RF_FEATURE_COLUMNS
    ):
        raise RuntimeError(
            "The loaded model does not have the expected input columns."
        )

    return model


@router.get("/forecast/experimental-rf/status")
def experimental_rf_status():
    try:
        load_experimental_model()
    except Exception:
        logger.exception("Could not load the experimental model.")
        return {
            "model_ready": False,
            "model_use": "experimental",
        }

    return {
        "model_ready": True,
        "model_use": "experimental",
    }

@router.post(
    "/forecast/experimental-rf",
    response_model=RFForecastResponse,
)
def forecast_experimental_rf(data: RFForecastRequest):

    if len(data.history) != 14:
        raise HTTPException(
            status_code=422,
            detail="Provide exactly 14 daily history entries.",
        )

    history_dates = [entry.date for entry in data.history]

    if len(set(history_dates)) != 14:
        raise HTTPException(
            status_code=422,
            detail="Each history date must appear only once.",
        )

    try:
        expected_dates = {
            data.forecast_date - timedelta(days=i)
            for i in range(1, 15)
        }
    except OverflowError as exc:
        raise HTTPException(
            status_code=422,
            detail="Forecast date must have 14 earlier calendar days.",
        ) from exc

    if set(history_dates) != expected_dates:
        raise HTTPException(
            status_code=422,
            detail=(
                "History must contain each of the 14 days "
                "immediately before forecast_date."
            ),
        )

    if any(
        entry.energy_kwh is not None
        and not isfinite(entry.energy_kwh)
        for entry in data.history
    ):
        raise HTTPException(
            status_code=422,
            detail="Energy values must be finite numbers or null.",
        )

    if all(entry.energy_kwh is None for entry in data.history):
        raise HTTPException(
            status_code=422,
            detail="Provide at least one observed energy value.",
        )

    values_by_date = {
        entry.date: entry.energy_kwh
        for entry in data.history
    }

    forecast_date = data.forecast_date

    last_seven = [
        values_by_date[forecast_date - timedelta(days=i)]
        for i in range(1, 8)
    ]

    rolling_mean = (
        mean(last_seven)
        if all(value is not None for value in last_seven)
        else None
    )

    raw_features = {
        "lag_1": values_by_date[forecast_date - timedelta(days=1)],
        "lag_7": values_by_date[forecast_date - timedelta(days=7)],
        "lag_14": values_by_date[forecast_date - timedelta(days=14)],
        "rolling_mean_7": rolling_mean,
    }

    row = {
        name: (
            float("nan")
            if raw_features[name] is None
            else raw_features[name]
        )
        for name in RAW_FEATURES
    }

    row["day_of_week"] = forecast_date.weekday()

    for name in RAW_FEATURES:
        row[f"{name}_missing"] = int(raw_features[name] is None)

    try:
        import pandas as pd

        model = load_experimental_model()

    except Exception as exc:
        logger.exception("Experimental model could not be loaded.")
        raise HTTPException(
            status_code=503,
            detail=(
                "Experimental model unavailable. "
                "Check the model URI and MLflow server."
            ),
        ) from exc

    try:
        model_input = pd.DataFrame(
            [row],
            columns=RF_FEATURE_COLUMNS,
        )

        prediction = float(model.predict(model_input)[0])

    except Exception as exc:
        logger.exception("Experimental prediction failed.")
        raise HTTPException(
            status_code=500,
            detail="Experimental prediction failed; check server logs.",
        ) from exc

    if not isfinite(prediction):
        raise HTTPException(
            status_code=500,
            detail="The model returned an invalid forecast.",
        )

    return {
        "forecast_date": forecast_date,
        "forecast_kwh": prediction,
        "unit": "kWh",
        "method": "random_forest_with_missing_flags",
        "target": "session_energy_grouped_by_connection_date",
        "model_use": "experimental",
        "missing_history_days": sum(
            entry.energy_kwh is None
            for entry in data.history
        ),
    }
