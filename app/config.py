"""运行配置，全部可通过环境变量覆盖。"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    value = int(raw)
    if value <= 0:
        raise ValueError(f"{name} 必须是正整数，实际为 {value}")
    return value


@dataclass(frozen=True)
class Settings:
    cards: int
    partitions_per_card: int
    db_path: str
    event_history: int

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            cards=_int_env("MIG_CARDS", 2),
            partitions_per_card=_int_env("MIG_PARTITIONS_PER_CARD", 3),
            db_path=os.environ.get("MIG_DB_PATH", "/data/mig_scheduler.db"),
            event_history=_int_env("MIG_EVENT_HISTORY", 500),
        )
