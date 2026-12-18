"""Canonical JSON and hashing for step inputs/outputs.

Matches the TypeScript SDK's ``canonicalize`` / ``sha256`` so Python and
Node produce identical step input hashes and integrity hashes.
"""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any

from .errors import NonSerializableError


def canonicalize(value: Any) -> str:
    """Serialize ``value`` to canonical JSON.

    Rules:
    - object keys are sorted
    - ``None`` fields are dropped (like JS ``undefined``)
    - NaN/Infinity/Date/etc. are rejected
    - sparse sequences are rejected
    - cycles are rejected; shared references are duplicated
    """
    return _encode(value, "$")


def _encode(value: Any, path: str) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            raise NonSerializableError(path, "not finite")
        return json.dumps(value, allow_nan=False)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, (list, tuple)):
        return _encode_list(list(value), path)
    if isinstance(value, dict):
        return _encode_dict(value, path)
    raise NonSerializableError(path, f"unsupported type {type(value).__name__}")


def _encode_list(items: list[Any], path: str) -> str:
    parts = []
    for i, item in enumerate(items):
        parts.append(_encode(item, f"{path}[{i}]"))
    return "[" + ",".join(parts) + "]"


def _encode_dict(obj: dict[Any, Any], path: str) -> str:
    items = []
    for key in sorted(obj.keys(), key=str):
        if not isinstance(key, str):
            raise NonSerializableError(f"{path}[{key!r}]", "object keys must be strings")
        value = obj[key]
        if value is None:
            continue  # drop None fields (like JS undefined)
        items.append(f"{json.dumps(key, ensure_ascii=False)}:{_encode(value, f'{path}.{key}')}")
    return "{" + ",".join(items) + "}"


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()
