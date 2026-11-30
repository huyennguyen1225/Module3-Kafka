from datetime import datetime, timezone
from typing import Optional


def build_s3_key(
    topic: str,
    partition: int,
    offset: int,
    event_time: Optional[str] = None,
) -> str:
    """Builds deterministic S3 object key according to data contract:

    raw/topic=<topic>/dt=<UTC-event-date>/partition=<partition>/offset=<zero-padded-offset>.json
    If event_time is missing or invalid, stores under unknown/ prefix.
    """
    # TODO: Học viên hoàn thiện logic tạo key S3 xác định theo quy ước:
    # 1. offset zero-padded 20 chữ số (f"{offset:020d}")
    # 2. Parse event_time sang UTC date (YYYY-MM-DD)
    # 3. Trả về đúng đường dẫn phân cấp raw/topic=.../dt=.../partition=.../offset=...
    if event_time is None or event_time.strip() == "":
        return (
            f"raw/topic={topic}/unknown/"
            f"partition={partition}/offset={offset:020d}.json"
        )
    try:
            event_dt = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
            event_dt = event_dt.astimezone(timezone.utc)    
            event_date = event_dt.strftime("%Y-%m-%d")

    except ValueError:
        return (
            f"raw/invalid/topic={topic}/"
            f"partition={partition}/offset={offset:020d}.json"
        )
    

    return (
        f"raw/topic={topic}/dt={event_date}/"
        f"partition={partition}/offset={offset:020d}.json"
    )
