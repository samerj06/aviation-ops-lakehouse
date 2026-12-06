import hashlib
from datetime import UTC, datetime
from fractions import Fraction
from typing import Any, TypeVar

from pydantic import BaseModel, Field, ValidationError, field_validator

T = TypeVar("T", bound=BaseModel)


class OpenSkyStateVector(BaseModel):
    """Validated 17-field ADS-B aircraft state vector contract."""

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
    sensors: list[int] | None = None
    geo_altitude: float | None = Field(default=None, ge=-500.0, le=25000.0)
    squawk: str | None = None
    spi: bool | None = None
    position_source: int | None = Field(default=None, ge=0, le=10)

    @field_validator(
        "time_position",
        "last_contact",
        "longitude",
        "latitude",
        "baro_altitude",
        "velocity",
        "true_track",
        "vertical_rate",
        "geo_altitude",
        "position_source",
        mode="before",
    )
    @classmethod
    def reject_bool_for_numeric(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("Boolean value is not valid for numeric telemetry field")
        return value

    @field_validator("sensors", mode="before")
    @classmethod
    def validate_sensors_list(cls, value: Any) -> Any:
        if value is None:
            return None
        if not isinstance(value, list):
            raise ValueError("sensors must be a list of integers or null")
        for elem in value:
            if isinstance(elem, bool):
                raise ValueError("Boolean value is not valid in sensors list")
        return value

    @field_validator("icao24", mode="before")
    @classmethod
    def clean_icao24(cls, value: Any) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("icao24 must be a non-empty string")
        return value.strip().lower()

    @field_validator("callsign", "squawk", mode="before")
    @classmethod
    def clean_optional_code(cls, value: Any) -> str | None:
        if value is None:
            return None
        if isinstance(value, bool):
            raise ValueError("Boolean value is not valid for string code field")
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

    @field_validator("temp_c", "wind_speed_kt", mode="before")
    @classmethod
    def reject_bool_for_numeric(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("Boolean value is not valid for numeric weather field")
        return value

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
        if isinstance(value, bool):
            raise ValueError("obs_time_utc cannot be a boolean")
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(value, tz=UTC)
        if isinstance(value, datetime):
            return value if value.tzinfo else value.replace(tzinfo=UTC)
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
        raise ValueError(f"Unsupported obs_time_utc format: {value!r}")

    @field_validator("visibility_sm", mode="before")
    @classmethod
    def parse_visibility(cls, value: Any) -> float | None:
        if value is None or value == "":
            return None
        if isinstance(value, bool):
            raise ValueError("visibility_sm cannot be a boolean")
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str):
            cleaned = value.strip().upper()
            if not cleaned:
                return None
            if cleaned.endswith("SM"):
                cleaned = cleaned[:-2].strip()
            cleaned = cleaned.rstrip("+").strip()
            if cleaned.startswith(("M", "P")):
                cleaned = cleaned[1:].strip()
            if not cleaned:
                return None
            parts = cleaned.split()
            try:
                if len(parts) == 1:
                    return float(Fraction(parts[0]))
                if len(parts) == 2 and "/" in parts[1]:
                    whole = Fraction(parts[0])
                    frac = Fraction(parts[1])
                    if whole < 0 or frac < 0:
                        raise ValueError(f"Invalid mixed visibility fraction: {value!r}")
                    return float(whole + frac)
            except (ValueError, ZeroDivisionError) as exc:
                raise ValueError(f"Unsupported visibility_sm format: {value!r}") from exc
            raise ValueError(f"Unsupported visibility_sm format: {value!r}")
        raise ValueError(f"Unsupported visibility_sm type: {value!r}")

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
                    "rejected_at_utc": datetime.now(UTC).isoformat(),
                    "error_reason": "; ".join(
                        f"{'.'.join(str(loc) for loc in err['loc'])}: {err['msg']}"
                        for err in exc.errors()
                    ),
                    "raw_payload": raw,
                }
            )

    return valid_records, quarantined_records
