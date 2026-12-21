"""PAV-53 clock shared by candidate Gateway and Mem0 backend."""
from __future__ import annotations

import hashlib
import time
import uuid

DISCORD_EPOCH_MS = 1_420_070_400_000
REPLAY_WINDOW_MS = 86_400_000
FUTURE_SKEW_MS = 60_000
GC_GRACE_MS = REPLAY_WINDOW_MS


def discord_event_millis(value: str | None) -> int | None:
    if type(value) is not str or not 17 <= len(value) <= 20 or not value.isascii() or not value.isdecimal():
        return None
    snowflake = int(value)
    if str(snowflake) != value or not 0 < snowflake < (1 << 64):
        return None
    return (snowflake >> 22) + DISCORD_EPOCH_MS


def operation_uuid(issued_ms: int, key: str) -> str:
    if type(issued_ms) is not int or not DISCORD_EPOCH_MS <= issued_ms < (1 << 48):
        raise ValueError('Invalid operation clock anchor')
    low = int.from_bytes(hashlib.sha256(key.encode('utf-8')).digest()[:10], 'big')
    low &= ~((0xF << 76) | (0b11 << 62))
    return str(uuid.UUID(int=(issued_ms << 80) | low | (8 << 76) | (0b10 << 62)))


def operation_expiry_ms(operation_id: str) -> int | None:
    value = uuid.UUID(operation_id)
    return (value.int >> 80) + REPLAY_WINDOW_MS if value.version == 8 else None


def inside_replay_window(issued_ms: int, now_ms: int | None = None) -> bool:
    now = time.time_ns() // 1_000_000 if now_ms is None else now_ms
    return issued_ms - FUTURE_SKEW_MS <= now < issued_ms + REPLAY_WINDOW_MS


def require_replay_window(operation_id: str) -> None:
    expires_ms = operation_expiry_ms(operation_id)
    if expires_ms is not None and not inside_replay_window(expires_ms - REPLAY_WINDOW_MS):
        raise PermissionError('Operation is outside its trusted replay window')
