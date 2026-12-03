import hashlib
from datetime import datetime, timezone
from typing import Any, TypeVar

from pydantic import BaseModel, Field, ValidationError, field_validator

T = TypeVar("T", bound=BaseModel)


class OpenSkyStateVector(BaseModel):
    """Validated ADS-B aircraft state vector from OpenSky Network."""

    icao24: str = Field(..., min_length=1)
    callsign: str | None = None
    origin_country: str = Field(..., min_length=1)
    time_position: int | None = None
    last_contact: int
    longitude: float = Field(..., ge=-180.0, le=180.0)
    latitude: float = Field(..., ge=-90.0, le=90.0)
    baro_altitude: float | None = Field(default=None, ge=-500.0, le=20000.0)
    on_ground: bool
    velocity: float | None = Field(default=None, ge=0.0, le=400.0)
    true_track: float | None = None
    vertical_rate: float | None = None

    @field_validator("icao24", mode="before")
    @classmethod
    def clean_icao24(cls, value: Any) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("icao24 must be a non-empty string")
        return value.strip().lower()

    @field_validator("callsign", mode="before")
    @classmethod
    def clean_callsign(cls, value: Any) -> str | None:
        if value is None:
            return None
        cleaned = str(value).strip()
        return cleaned if cleaned else None


class MetarObservation(BaseModel):
    """Validated hourly METAR weather observation from AviationWeather.gov."""

    icao_id: str = Field(..., min_length=4, max_length=10)
    obs_time_utc: datetime
    temp_c: float | None = Field(default=None, ge=-90.0, le=65.0)
    wind_speed_kt: float | None = Field(default=None, ge=0.0)
    visibility_sm: float | None = Field(default=None, ge=0.0)
    flight_category: str | None = None
    raw_metar: str = Field(..., min_length=1)

    @field_validator("icao_id", mode="before")
    @classmethod
    def clean_icao_id(cls, value: Any) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("icao_id must be a non-empty string")
        return value.strip().upper()

    @field_validator("obs_time_utc", mode="before")
    @classmethod
    def parse_obs_time(cls, value: Any) -> datetime:
        if value is None or value == "":
            raise ValueError("obs_time_utc is required")
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(value, tz=timezone.utc)
        if isinstance(value, datetime):
            return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        raise ValueError(f"Unsupported obs_time_utc format: {value!r}")

    @field_validator("visibility_sm", mode="before")
    @classmethod
    def parse_visibility(cls, value: Any) -> float | None:
        if value is None or value == "":
            return None
        if isinstance(value, str):
            cleaned = value.strip().rstrip("+")
            return float(cleaned) if cleaned else None
        return float(value)

    @field_validator("flight_category", mode="before")
    @classmethod
    def clean_flight_category(cls, value: Any) -> str | None:
        if value is None:
            return None
        cleaned = str(value).strip().upper()
        return cleaned if cleaned else None


def compute_event_hash(*parts: Any) -> str:
    """Canonicalize values to lowercase/trimmed strings and return a 64-char SHA-256 hex digest."""
    canonical = "|".join("" if part is None else str(part).strip().lower() for part in parts)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def validate_batch(
    raw_records: list[dict[str, Any]],
    model_cls: type[T],
    batch_id: str,
) -> tuple[list[T], list[dict[str, Any]]]:
    """Validate raw records against a Pydantic model and quarantine any failures."""
    valid_records: list[T] = []
    quarantined_records: list[dict[str, Any]] = []

    for raw in raw_records:
        try:
            valid_records.append(model_cls.model_validate(raw))
        except ValidationError as exc:
            quarantined_records.append(
                {
                    "batch_id": batch_id,
                    "rejected_at_utc": datetime.now(timezone.utc).isoformat(),
                    "error_reason": "; ".join(
                        f"{'.'.join(str(loc) for loc in err['loc'])}: {err['msg']}"
                        for err in exc.errors()
                    ),
                    "raw_payload": raw,
                }
            )

    return valid_records, quarantined_records
