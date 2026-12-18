"""Canonical JSON and hashing for step inputs and outputs.

Byte-identical to the TypeScript SDK's ``canonicalize`` (``JSON.stringify`` with sorted keys),
so Python and Node compute the same input hashes, output hashes and idempotency keys, and can
share one state database. Python has no ``undefined``: ``None`` is always ``null``.
"""

from __future__ import annotations

import hashlib
import math
from decimal import Decimal
from typing import Any

from .errors import NonSerializableError

#: Largest integer a JavaScript number holds exactly. Larger ones would hash differently in Node.
MAX_SAFE_INTEGER = 2**53 - 1

_ESCAPES = {
    '"': '\\"',
    "\\": "\\\\",
    "\b": "\\b",
    "\f": "\\f",
    "\n": "\\n",
    "\r": "\\r",
    "\t": "\\t",
}


def canonicalize(value: Any) -> str:
    """Serialize ``value`` to canonical JSON: keys sorted, as ``JSON.stringify`` writes values.

    Accepts dicts with string keys, lists and tuples, str, int (within ±2**53-1), finite float,
    bool and None. Anything else, and cycles, raise ``NonSerializableError``.
    """
    return _encode(value, "$", set())


def _encode(value: Any, path: str, stack: set[int]) -> str:
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, int):
        if abs(value) > MAX_SAFE_INTEGER:
            raise NonSerializableError(path, "integer outside ±(2**53-1); use a string")
        return str(int(value))
    if isinstance(value, float):
        return _number(value, path)
    if isinstance(value, str):
        return _string(value)
    if isinstance(value, (list, tuple, dict)):
        if id(value) in stack:
            raise NonSerializableError(path, "circular reference")
        stack.add(id(value))
        try:
            if isinstance(value, dict):
                return _object(value, path, stack)
            return (
                "[" + ",".join(_encode(v, f"{path}[{i}]", stack) for i, v in enumerate(value)) + "]"
            )
        finally:
            stack.discard(id(value))
    raise NonSerializableError(path, f"{type(value).__name__} is not plain JSON")


def _object(obj: dict[Any, Any], path: str, stack: set[int]) -> str:
    for k in obj:
        if not isinstance(k, str):
            raise NonSerializableError(f"{path}[{k!r}]", "object keys must be strings")
    # JavaScript sorts strings by UTF-16 code units, not by code points.
    keys = sorted(obj, key=lambda k: k.encode("utf-16-be", "surrogatepass"))
    return (
        "{" + ",".join(f"{_string(k)}:{_encode(obj[k], f'{path}.{k}', stack)}" for k in keys) + "}"
    )


def _string(s: str) -> str:
    out = ['"']
    for ch in s:
        o = ord(ch)
        if ch in _ESCAPES:
            out.append(_ESCAPES[ch])
        elif o < 0x20 or 0xD800 <= o <= 0xDFFF:
            # Control characters and lone surrogates, escaped as JSON.stringify does.
            out.append(f"\\u{o:04x}")
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


def _number(f: float, path: str) -> str:
    """Format like JavaScript's Number#toString: shortest round-trip digits, JS exponent rules."""
    if math.isnan(f) or math.isinf(f):
        raise NonSerializableError(path, f"{f} is not finite")
    if f == 0:
        return "0"  # also -0.0, as JSON.stringify(-0)
    sign = "-" if f < 0 else ""
    # repr() gives the shortest digits that round-trip, as JavaScript does.
    t = Decimal(repr(abs(f))).normalize().as_tuple()
    digits = "".join(map(str, t.digits))
    k = len(digits)
    n = k + int(t.exponent)  # value = 0.<digits> * 10**n
    if k <= n <= 21:
        body = digits + "0" * (n - k)
    elif 0 < n <= 21:
        body = digits[:n] + "." + digits[n:]
    elif -6 < n <= 0:
        body = "0." + "0" * -n + digits
    else:
        e = n - 1
        body = (
            digits[0]
            + ("." + digits[1:] if k > 1 else "")
            + ("e+" if e > 0 else "e-")
            + str(abs(e))
        )
    return sign + body


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", "surrogatepass")).hexdigest()
