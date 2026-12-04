"""SQLite 持久层：只持久化分配记录，探测结论是内存态。

分区与 Pod 的活跃分配唯一性由部分唯一索引在数据库层兜底。
"""

from __future__ import annotations

import aiosqlite

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS schema_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS allocations (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    card_id      INTEGER NOT NULL,
    partition_id INTEGER NOT NULL,
    partition_ref TEXT NOT NULL,
    pod_uid      TEXT NOT NULL,
    allocated_at TEXT NOT NULL,
    released_at  TEXT
);

-- 同一张卡的同一分区最多只有一条未释放的分配
CREATE UNIQUE INDEX IF NOT EXISTS ux_active_partition
    ON allocations(card_id, partition_id)
    WHERE released_at IS NULL;

-- 同一个 Pod 最多持有一个未释放的分区
CREATE UNIQUE INDEX IF NOT EXISTS ux_active_pod
    ON allocations(pod_uid)
    WHERE released_at IS NULL;

CREATE INDEX IF NOT EXISTS ix_allocations_pod
    ON allocations(pod_uid);
"""


class Database:
    def __init__(self, path: str) -> None:
        self.path = path
        self._db: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        # check_same_thread=False 以便在事件循环线程内共享连接
        self._db = await aiosqlite.connect(self.path, check_same_thread=False)
        self._db.row_factory = aiosqlite.Row
        await self._db.execute("PRAGMA journal_mode=WAL;")
        await self._db.execute("PRAGMA foreign_keys=ON;")
        await self._db.executescript(SCHEMA_SQL)
        await self._db.commit()

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("数据库尚未连接")
        return self._db

    async def insert_allocation(
        self,
        *,
        card_id: int,
        partition_id: int,
        partition_ref: str,
        pod_uid: str,
        allocated_at: str,
    ) -> None:
        await self.conn.execute(
            """
            INSERT INTO allocations
                (card_id, partition_id, partition_ref, pod_uid, allocated_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (card_id, partition_id, partition_ref, pod_uid, allocated_at),
        )
        await self.conn.commit()

    async def mark_released(self, pod_uid: str, released_at: str) -> int:
        cur = await self.conn.execute(
            """
            UPDATE allocations
               SET released_at = ?
             WHERE pod_uid = ? AND released_at IS NULL
            """,
            (released_at, pod_uid),
        )
        await self.conn.commit()
        return cur.rowcount

    async def load_active_allocations(self) -> list[dict]:
        async with self.conn.execute(
            """
            SELECT card_id, partition_id, partition_ref, pod_uid, allocated_at
              FROM allocations
             WHERE released_at IS NULL
             ORDER BY card_id, partition_id
            """
        ) as cur:
            rows = await cur.fetchall()
        return [dict(row) for row in rows]

    async def list_allocations(self, active_only: bool) -> list[dict]:
        sql = (
            "SELECT card_id, partition_id, partition_ref, pod_uid, "
            "allocated_at, released_at FROM allocations"
        )
        if active_only:
            sql += " WHERE released_at IS NULL"
        sql += " ORDER BY id DESC"
        async with self.conn.execute(sql) as cur:
            rows = await cur.fetchall()
        return [dict(row) for row in rows]

    async def clear_allocation_history(self) -> None:
        """演练重置：清空全部分配记录。"""
        await self.conn.execute("DELETE FROM allocations;")
        await self.conn.commit()
