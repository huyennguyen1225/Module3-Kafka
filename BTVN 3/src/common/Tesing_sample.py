from datetime import datetime, timezone

def window_start_utc(value: str) -> str:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("event_time requires timezone")
    dt = dt.astimezone(timezone.utc)
    return dt.replace(second=0, microsecond=0).isoformat()

a = window_start_utc("2026-11-02T10:56:05+08:00")    
print(a)