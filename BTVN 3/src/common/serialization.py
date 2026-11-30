import json
from typing import Any, Dict


def serialize_event(event_data: Dict[str, Any]) -> bytes:
    """Serialize dictionary event to UTF-8 encoded JSON bytes.

    Ensures Vietnamese / Unicode characters are preserved correctly without ascii escaping.
    """
    # TODO: Học viên hoàn thiện logic hàm này theo hướng dẫn trong Lab Handout
    # Gợi ý: dùng json.dumps với ensure_ascii=False và encode sang 'utf-8'

    return json.dumps(event_data, ensure_ascii=False, allow_nan=False).encode('utf-8')


def deserialize_event(raw_bytes: bytes) -> Dict[str, Any]:
    """Deserialize raw bytes into a Python dictionary.

    Raises:
        ValueError: If input is not valid UTF-8 or not valid JSON object.
    """
    # TODO: Học viên hoàn thiện logic giải mã bytes sang dictionary
    # Kiểm tra kiểu dữ liệu, giải mã UTF-8 và parse JSON
    # 1. Validate input type
    if not isinstance(raw_bytes, bytes):
        raise TypeError("Input must be bytes")

    # 2. Decode UTF-8
    try:
        json_string = raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("Invalid UTF-8 encoding")

    # 3. Parse JSON
    try:
        event_data = json.loads(json_string)
    except (json.JSONDecodeError, ValueError):
        raise ValueError("Invalid JSON format")

    # 4. Validate dictionary
    if not isinstance(event_data, dict):
        raise ValueError("JSON must be an object")

    return event_data
