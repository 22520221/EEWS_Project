
import json

from datetime import datetime, timezone, timedelta


def negative_cache_path(xml_path):
    return xml_path.with_suffix(".no_data.json")


def save_negative_cache(
    xml_path,
    event_id,
    provider,
    reason,
    ttl_seconds,
):
    if ttl_seconds <= 0:
        raise ValueError(
            "Negative cache TTL must be positive"
        )

    path = negative_cache_path(xml_path)

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    now = datetime.now(timezone.utc)

    expires_at = now + timedelta(
        seconds=ttl_seconds
    )

    record = {
        "schema_version": "1.0",
        "status": "NO_DATA",
        "event_id": event_id,
        "provider": provider,
        "query_key": xml_path.stem,
        "reason": str(reason),
        "created_at": now.isoformat(),
        "expires_at": expires_at.isoformat(),
        "ttl_seconds": ttl_seconds,
    }

    temp_path = path.with_suffix(".json.tmp")

    try:
        with temp_path.open(
            "w",
            encoding="utf-8",
        ) as f:
            json.dump(
                record,
                f,
                indent=2,
                ensure_ascii=False,
            )

        temp_path.replace(path)

    finally:
        temp_path.unlink(missing_ok=True)

    return path


def read_negative_cache(
    xml_path,
    event_id,
    provider,
    ttl_seconds=None,
):
    path = negative_cache_path(xml_path)

    if not path.is_file():
        return None

    try:
        with path.open(
            "r",
            encoding="utf-8",
        ) as f:
            record = json.load(f)

        if record["schema_version"] != "1.0":
            return None

        if record["status"] != "NO_DATA":
            return None

        if record["event_id"] != event_id:
            return None

        if record["provider"] != provider:
            return None

        if record["query_key"] != xml_path.stem:
            return None

        created_at = datetime.fromisoformat(
            record["created_at"]
        )

        expires_at = datetime.fromisoformat(
            record["expires_at"]
        )

        if (
            created_at.tzinfo is None
            or expires_at.tzinfo is None
        ):
            return None

        now = datetime.now(timezone.utc)

        if created_at > now:
            return None

        if expires_at <= created_at:
            return None

        if ttl_seconds is not None:
            expires_at = min(
                expires_at,
                created_at + timedelta(
                    seconds=ttl_seconds
                ),
            )

        if now >= expires_at:
            return None

        return record

    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
    ):
        return None


def clear_negative_cache(xml_path):
    path = negative_cache_path(xml_path)

    path.unlink(missing_ok=True)
