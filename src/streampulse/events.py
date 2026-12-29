"""Event schema definitions and validation for StreamPulse retail events."""
from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any

EVENT_TYPES = ("order_created", "payment_completed", "order_cancelled")

# Fields required for every event, regardless of type.
COMMON_REQUIRED_FIELDS = (
    "event_id",
    "event_type",
    "timestamp",
    "customer_id",
    "product_id",
)

# Additional fields required per event type.
TYPE_REQUIRED_FIELDS: dict[str, tuple[str, ...]] = {
    "order_created": ("quantity", "unit_price", "order_id"),
    "payment_completed": ("order_id", "transaction_value"),
    "order_cancelled": ("order_id",),
}


class ValidationError(Exception):
    """Raised when an event fails schema validation."""

    def __init__(self, message: str, field_name: str | None = None):
        super().__init__(message)
        self.field_name = field_name


def new_event_id() -> str:
    return str(uuid.uuid4())


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


@dataclass
class RetailEvent:
    """In-memory representation of a canonical (normalized) retail event."""

    event_id: str
    event_type: str
    timestamp: str  # ISO 8601, event-time
    customer_id: str
    product_id: str
    order_id: str | None = None
    quantity: int | None = None
    unit_price: float | None = None
    transaction_value: float | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RetailEvent:
        known = {f.name for f in cls.__dataclass_fields__.values()}
        filtered = {k: v for k, v in data.items() if k in known}
        return cls(**filtered)


def validate_event(data: dict[str, Any]) -> list[str]:
    """Validate a raw event dict against the StreamPulse schema.

    Returns a list of human-readable error messages; an empty list means the
    event is structurally valid and safe to normalize and process.
    """
    errors: list[str] = []

    for field_name in COMMON_REQUIRED_FIELDS:
        if field_name not in data or data[field_name] in (None, ""):
            errors.append(f"missing required field: {field_name}")

    event_type = data.get("event_type")
    if event_type is not None and event_type not in EVENT_TYPES:
        errors.append(f"unknown event_type: {event_type!r}")

    if event_type in TYPE_REQUIRED_FIELDS:
        for field_name in TYPE_REQUIRED_FIELDS[event_type]:
            if field_name not in data or data[field_name] in (None, ""):
                errors.append(f"missing required field for {event_type}: {field_name}")

    timestamp = data.get("timestamp")
    if timestamp:
        try:
            parsed = timestamp.replace("Z", "+00:00") if isinstance(timestamp, str) else timestamp
            datetime.fromisoformat(parsed)
        except (ValueError, TypeError, AttributeError):
            errors.append(f"unparseable timestamp: {timestamp!r}")

    quantity = data.get("quantity")
    if quantity is not None:
        try:
            if int(quantity) <= 0:
                errors.append("quantity must be a positive integer")
        except (TypeError, ValueError):
            errors.append(f"quantity is not numeric: {quantity!r}")

    for money_field in ("unit_price", "transaction_value"):
        value = data.get(money_field)
        if value is not None:
            try:
                if float(value) < 0:
                    errors.append(f"{money_field} must be non-negative")
            except (TypeError, ValueError):
                errors.append(f"{money_field} is not numeric: {value!r}")

    return errors


def normalize_event(data: dict[str, Any]) -> dict[str, Any]:
    """Transform a validated raw event dict into its canonical form.

    - Converts the timestamp to UTC ISO-8601.
    - Coerces quantity to int and money fields to a 2-decimal float.
    - Derives transaction_value from quantity * unit_price when absent.

    Call this only on events that have already passed validate_event.
    """
    normalized = dict(data)

    timestamp = normalized.get("timestamp")
    if isinstance(timestamp, str):
        parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        normalized["timestamp"] = parsed.astimezone(UTC).isoformat()

    if normalized.get("quantity") is not None:
        normalized["quantity"] = int(normalized["quantity"])
    for money_field in ("unit_price", "transaction_value"):
        if normalized.get(money_field) is not None:
            normalized[money_field] = round(float(normalized[money_field]), 2)

    if (
        normalized.get("transaction_value") is None
        and normalized.get("quantity") is not None
        and normalized.get("unit_price") is not None
    ):
        normalized["transaction_value"] = round(
            normalized["quantity"] * normalized["unit_price"], 2
        )

    return normalized
