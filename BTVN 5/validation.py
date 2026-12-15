from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Dict
import jsonschema



class ValidationError(Exception):
    """Custom exception raised when an event violates schema or business logic."""

    def __init__(self, message: str, error_type: str = "VALIDATION_ERROR"):
        super().__init__(message)
        self.error_type = error_type


_SCHEMA_CACHE: Dict[str, Dict[str, Any]] = {}


def load_schema(schema_name: str) -> Dict[str, Any]:
    """Loads and caches a JSON schema from the contracts directory."""
    if schema_name not in _SCHEMA_CACHE:
        current_dir = Path(__file__).resolve().parent
        repo_root = current_dir.parent.parent
        schema_path = repo_root / "contracts" / schema_name

        if not schema_path.exists():
            raise FileNotFoundError(f"Schema not found at {schema_path}")

        with open(schema_path, "r", encoding="utf-8") as f:
            _SCHEMA_CACHE[schema_name] = json.load(f)

    return _SCHEMA_CACHE[schema_name]


def validate_order_created(event: Dict[str, Any]) -> None:
    """Validates an OrderCreated event against both JSON Schema and business invariants.

    Business Invariants:
    1. Boolean values must not be accepted for integer fields.
    2. total_amount must exactly equal sum(item['quantity'] * item['unit_price']).
    3. event_time must be a valid ISO-8601 UTC timestamp.
    """
    # TODO: Học viên hoàn thiện 2 tầng validation:
    # 1. Dùng jsonschema.validate() với schema 'order_created.schema.json'
    # 2. Kiểm tra Business Invariant: total_amount == sum(quantity * unit_price)
    # 3. Kiểm tra không chấp nhận kiểu boolean trong các trường số
    # 4. Kiểm tra timestamp UTC
    # 1. Load JSON Schema
    schema_path = (
        Path(__file__).resolve().parents[2] / "contracts" / "order_created.schema.json"
    )

    with open(schema_path, "r", encoding="utf-8") as f:
        schema = json.load(f)

    # 2. Reject boolean values in numeric fields
    numeric_fields = ["total_amount"]

    for field in numeric_fields:
        if isinstance(event.get(field), bool):
            raise ValidationError(f"{field} must not be boolean", error_type="INVARIANT_VIOLATION")


    for item in event.get("items", []):
        for field in ["quantity", "unit_price"]:
            if isinstance(item.get(field), bool):
                raise ValidationError(
                    f"items.{field} must not be boolean",
                    error_type="INVARIANT_VIOLATION"
                )

    # 3. JSON Schema validation
    jsonschema.validate(instance=event, schema=schema)

    # 4. Business invariant: total_amount
    expected_total = sum(
        item["quantity"] * item["unit_price"]
        for item in event["items"]
    )

    if event["total_amount"] != expected_total:
        raise ValidationError(
        f"Business invariant failed: total_amount mismatch: "
        f"expected {expected_total}, got {event['total_amount']}",
        error_type="INVARIANT_VIOLATION"
    )

    # 5. Validate ISO-8601 UTC timestamp
    event_time = event["event_time"]

    try:
        parsed_time = datetime.fromisoformat(
            event_time.replace("Z", "+00:00")
        )
    except (ValueError, AttributeError):
        raise ValidationError("event_time must be valid ISO-8601 UTC", error_type="INVARIANT_VIOLATION")

    if parsed_time.tzinfo is None or parsed_time.utcoffset() != timezone.utc.utcoffset(parsed_time):
        raise ValidationError("event_time must be UTC", error_type="INVARIANT_VIOLATION")


def validate_product_viewed(event: Dict[str, Any]) -> None:
    """Validates ProductViewed event against JSON Schema and UTC timestamp rule."""

    schema = load_schema("product_viewed.schema.json")

    # 1. Validate JSON Schema
    try:
        jsonschema.validate(instance=event, schema=schema)
    except jsonschema.ValidationError as exc:
        raise ValidationError(
            f"ProductViewed schema validation failed: {exc.message}",
            error_type="SCHEMA_VIOLATION"
        ) from exc

    # 2. Validate UTC timestamp
    event_time = event.get("event_time")

    try:
        parsed_time = datetime.fromisoformat(
            event_time.replace("Z", "+00:00")
        )
    except (ValueError, AttributeError):
        raise ValidationError(
            "event_time must be valid ISO-8601 UTC",
            error_type="INVARIANT_VIOLATION"
        )

    if (
        parsed_time.tzinfo is None
        or parsed_time.utcoffset() != timezone.utc.utcoffset(parsed_time)
    ):
        raise ValidationError(
            "event_time must be UTC",
            error_type="INVARIANT_VIOLATION"
        )
