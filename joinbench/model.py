"""Common input types and stable encodings at the command boundary."""
import hashlib
import json
import re


class Refused(Exception):
    """A deterministic business refusal. Its command and reason can be replayed."""

    def __init__(self, reason, detail=""):
        super().__init__(detail or reason)
        self.reason = reason
        self.detail = detail


def reject_unless(condition, reason, detail=""):
    if not condition:
        raise Refused(reason, detail)


def fields(data, *keys):
    reject_unless(isinstance(data, dict) and set(data) == set(keys),
                  "invalid_fields", ", ".join(keys))


def identifier(value):
    reject_unless(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,64}", value),
                  "invalid_identifier")
    return value


def number(value, minimum=0, maximum=10**12):
    reject_unless(type(value) is int and minimum <= value <= maximum, "invalid_integer",
                  f"expected integer in [{minimum}, {maximum}]")
    return value


def choice(value, *options):
    reject_unless(value in options, "invalid_choice", ", ".join(options))
    return value


def row(db, sql, args=(), missing="unknown_object"):
    result = db.execute(sql, args).fetchone()
    reject_unless(result is not None, missing)
    return result


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False)


def digest(obj):
    return hashlib.sha256(encode(obj).encode("utf-8")).hexdigest()


def decode(text):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError(f"duplicate JSON key: {key}")
            result[key] = value
        return result

    def constant(value):
        raise ValueError(f"invalid JSON constant: {value}")

    return json.loads(text, object_pairs_hook=pairs, parse_constant=constant)
