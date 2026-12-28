"""The webhook payload of a fault alert: what a receiver can rely on."""

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class Location(BaseModel):
    x: float
    y: float


class Deviation(BaseModel):
    feature: str
    value: float


class Alert(BaseModel):
    model_config = ConfigDict(extra="forbid")

    alert_id: str = Field(description="sensor and window, so a repeat is the same alert")
    moteid: int = Field(ge=1, le=54)
    location: Location
    window_start: datetime = Field(description="start of the 5-minute window of event time")
    fault_score: float = Field(ge=0, le=1)
    threshold: float = Field(ge=0, le=1, description="the score at or above which it is a fault")
    deviating_features: list[Deviation]
    model_version: int = Field(ge=1)


def alert_id(moteid: int, window_start: datetime) -> str:
    return f"{moteid}-{window_start:%Y%m%dT%H%M}"
