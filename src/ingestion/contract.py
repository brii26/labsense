"""The message contract: every consumed reading must parse into `Reading` or go to the DLQ."""

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, ValidationError


class Reading(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=False)

    moteid: int = Field(ge=1, le=54)
    timestamp: datetime
    epoch: int = Field(ge=0)
    temperature: float = Field(ge=-40, le=60)  # degrees Celsius
    humidity: float = Field(ge=0, le=100)  # percent
    light: float = Field(ge=0)  # lux
    voltage: float = Field(ge=0, le=3.5)  # volts
    send_time: datetime | None = None  # UTC send time added by the live streamer


def error_reason(exc: ValidationError) -> str:
    """Short DLQ reason: each failing field and why, for example 'humidity: less_than_equal'."""
    return "; ".join(f"{'.'.join(map(str, e['loc'])) or 'body'}: {e['type']}" for e in exc.errors())


def parse(raw: str | bytes) -> Reading:
    """Raises pydantic.ValidationError when the body is not JSON or breaks the contract."""
    return Reading.model_validate_json(raw)
