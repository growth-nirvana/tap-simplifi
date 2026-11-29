"""Records as the schemas declare them.

Simpli.fi answers with nested objects and lists in many fields (actions, resources, bid_type,
frequency_capping, week_dayparting...). They are kept as compact JSON text, the form the
earlier Growth Nirvana function wrote them in, so tables built on them keep working.
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime
from typing import Any

_US_DATE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})$")


def compact(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def to_date(value: Any) -> str | None:
    """YYYY-MM-DD from 2024-01-31, 2024-01-31T..., 01/31/2024 or a date; None if unreadable."""
    if value in (None, ""):
        return None
    if isinstance(value, (date, datetime)):
        return value.strftime("%Y-%m-%d")
    text = str(value).strip()
    m = _US_DATE.match(text)
    if m:
        return f"{int(m.group(3)):04d}-{int(m.group(1)):02d}-{int(m.group(2)):02d}"
    if re.match(r"^\d{4}-\d{2}-\d{2}", text):
        return text[:10]
    return None


def _kind(prop: dict[str, Any]) -> str:
    types = prop.get("type") or []
    types = [types] if isinstance(types, str) else list(types)
    for t in ("integer", "number", "boolean"):
        if t in types:
            return t
    fmt = prop.get("format")
    if fmt in ("date", "date-time"):
        return fmt
    return "string"


def coerce(value: Any, prop: dict[str, Any]) -> Any:
    """One value as its schema property says; unreadable numbers become None."""
    if value is None:
        return None
    kind = _kind(prop)
    try:
        if kind == "integer":
            if isinstance(value, bool):
                return int(value)
            if value == "":
                return None
            return int(float(value))
        if kind == "number":
            if value == "":
                return None
            return float(value)
    except (TypeError, ValueError):
        return None
    if kind == "boolean":
        if isinstance(value, str):
            return value.strip().lower() in ("true", "1", "yes", "t")
        return bool(value)
    if kind == "date":
        return to_date(value)
    if kind == "date-time":
        return value if isinstance(value, str) and value else None
    if isinstance(value, (dict, list)):
        return compact(value)
    return value if isinstance(value, str) else str(value)


def shape(record: dict[str, Any], properties: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """The record's declared properties only, each coerced; missing ones are None."""
    return {name: coerce(record.get(name), prop) for name, prop in properties.items()}
