"""SQLite 持久层：持久化分配记录与 GPU 故障告警名单。

分区与 Pod 的活跃分配唯一性由部分唯一索引在数据库层兜底。

告警相关三张表的边界
--------------------
- ``gpu_alerts``：告警记录，一个告警号一条（业务主键 ``alert_no`` 唯一）。
- ``alert_snapshots``：名单快照。一张卡的“活跃分配归属集合”不变时，
  不同告警号的连报告警共享同一条快照（fingerprint 去重），名单只存一份。
- ``alert_snapshot_items``：快照条目，自包含冻结字段（Pod UID、卡号、分区号、
  入账时间以及当时的 ``allocations.id``）。**不对外键引用 allocations**，
  因为演练重置会清空 allocations，而告警名单按需求在重置后仍可回查。

告警登记（告警头 + 快照 + 条目）在单个 ``BEGIN IMMEDIATE`` 事务内完成，
任一步失败整体回滚，不留半张单；快照读取与写入处于同一已提交状态。
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncIterator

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

-- 告警名单快照：fingerprint 由该卡冻结时刻的活跃分配台账行 id 集合决定，
-- 分配/释放/重派都会改变集合（同一 Pod 重新领到原分区是新的台账行）。
CREATE TABLE IF NOT EXISTS alert_snapshots (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    card_id     INTEGER NOT NULL,
    fingerprint TEXT NOT NULL UNIQUE,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS alert_snapshot_items (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    snapshot_id   INTEGER NOT NULL
                  REFERENCES alert_snapshots(id) ON DELETE CASCADE,
    allocation_id INTEGER,
    card_id       INTEGER NOT NULL,
    partition_id  INTEGER NOT NULL,
    partition_ref TEXT NOT NULL,
    pod_uid       TEXT NOT NULL,
    allocated_at  TEXT NOT NULL,
    position      INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_alert_items_snapshot
    ON alert_snapshot_items(snapshot_id);

-- 告警记录：告警号全局唯一；同号同卡重报幂等，同号换卡由服务层拒绝。
CREATE TABLE IF NOT EXISTS gpu_alerts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_no    TEXT NOT NULL UNIQUE,
    card_id     INTEGER NOT NULL,
    snapshot_id INTEGER NOT NULL
                REFERENCES alert_snapshots(id),
    created_at  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_gpu_alerts_card
    ON gpu_alerts(card_id);

CREATE INDEX IF NOT EXISTS ix_gpu_alerts_snapshot
    ON gpu_alerts(snapshot_id);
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

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[aiosqlite.Connection]:
        """显式 ``BEGIN IMMEDIATE`` 事务：写锁先行，读快照与后续写入原子提交。

        成功退出时 COMMIT；抛异常时 ROLLBACK，保证不留半张单。
        """
        conn = self.conn
        await conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            await conn.execute("ROLLBACK")
            raise
        else:
            await conn.execute("COMMIT")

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
        """演练重置：清空全部分配记录。

        注意：告警记录与名单快照（gpu_alerts / alert_snapshots*）按需求保留，
        重置后仍可按告警号回查。
        """
        await self.conn.execute("DELETE FROM allocations;")
        await self.conn.commit()

    # ------------------------------------------------------------------ #
    # GPU 故障告警：登记 / 快照 / 回查
    # ------------------------------------------------------------------ #
    async def get_alert(self, alert_no: str) -> dict | None:
        async with self.conn.execute(
            """
            SELECT id, alert_no, card_id, snapshot_id, created_at
              FROM gpu_alerts
             WHERE alert_no = ?
            """,
            (alert_no,),
        ) as cur:
            row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def count_alerts(self) -> int:
        async with self.conn.execute("SELECT COUNT(*) AS n FROM gpu_alerts") as cur:
            row = await cur.fetchone()
        return int(row["n"])

    async def count_alerts_for_snapshot(self, snapshot_id: int) -> int:
        async with self.conn.execute(
            "SELECT COUNT(*) AS n FROM gpu_alerts WHERE snapshot_id = ?",
            (snapshot_id,),
        ) as cur:
            row = await cur.fetchone()
        return int(row["n"])

    async def list_alerts(self) -> list[dict]:
        async with self.conn.execute(
            """
            SELECT a.id, a.alert_no, a.card_id, a.snapshot_id, a.created_at,
                   (SELECT COUNT(*) FROM alert_snapshot_items i
                     WHERE i.snapshot_id = a.snapshot_id) AS roster_count,
                   (SELECT COUNT(*) FROM gpu_alerts g
                     WHERE g.snapshot_id = a.snapshot_id) AS snapshot_ref_count
              FROM gpu_alerts a
             ORDER BY a.id DESC
            """
        ) as cur:
            rows = await cur.fetchall()
        return [dict(row) for row in rows]

    async def list_snapshot_items(self, snapshot_id: int) -> list[dict]:
        async with self.conn.execute(
            """
            SELECT id, snapshot_id, allocation_id, card_id, partition_id,
                   partition_ref, pod_uid, allocated_at, position
              FROM alert_snapshot_items
             WHERE snapshot_id = ?
             ORDER BY position, id
            """,
            (snapshot_id,),
        ) as cur:
            rows = await cur.fetchall()
        return [dict(row) for row in rows]

    async def get_allocation_by_id(self, allocation_id: int) -> dict | None:
        """按台账行 id 点查冻结的那条分配（回查标注原分配是否结束）。"""
        async with self.conn.execute(
            """
            SELECT id, card_id, partition_id, partition_ref, pod_uid,
                   allocated_at, released_at
              FROM allocations
             WHERE id = ?
            """,
            (allocation_id,),
        ) as cur:
            row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def get_active_allocation_on_partition(
        self, card_id: int, partition_id: int
    ) -> dict | None:
        """按 (卡, 分区) 点查当前活跃分配（部分唯一索引保证至多一条）。

        仅用于标注快照条目对应分区的当前归属；不扫描告警之后的调度历史。
        """
        async with self.conn.execute(
            """
            SELECT id, card_id, partition_id, partition_ref, pod_uid, allocated_at
              FROM allocations
             WHERE card_id = ? AND partition_id = ? AND released_at IS NULL
            """,
            (card_id, partition_id),
        ) as cur:
            row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def register_alert_atomic(
        self, *, alert_no: str, card_id: int, now: str
    ) -> dict:
        """在单个事务内完成告警登记与名单冻结/共享。

        返回 ``outcome``：
        - ``replayed``：告警号已存在且同卡，原样返回首次登记的告警与快照；
        - ``created``：新告警记录已写入；``snapshot_reused`` 表示是否复用了
          同归属的已有快照（连报告警名单只存一份）。

        事务内先 ``BEGIN IMMEDIATE`` 取写锁，再读取该卡活跃分配，因此整份
        名单来自同一个已提交状态；任何失败都会回滚，不留半张单。
        """
        async with self.transaction() as conn:
            existing = await (
                await conn.execute(
                    """
                    SELECT id, alert_no, card_id, snapshot_id, created_at
                      FROM gpu_alerts
                     WHERE alert_no = ?
                    """,
                    (alert_no,),
                )
            ).fetchone()
            if existing is not None:
                return {"outcome": "replayed", "alert": dict(existing)}

            # 冻结点：该卡当前全部活跃分配（同一事务快照），按分区稳定排序。
            active_cur = await conn.execute(
                """
                SELECT id, card_id, partition_id, partition_ref, pod_uid, allocated_at
                  FROM allocations
                 WHERE card_id = ? AND released_at IS NULL
                 ORDER BY partition_id, id
                """,
                (card_id,),
            )
            active_rows = [dict(r) for r in await active_cur.fetchall()]

            # 归属身份由活跃分配台账行 id 集合决定；重派产生新行 -> 新指纹。
            fingerprint = f"card={card_id}|" + ",".join(
                str(row["id"]) for row in active_rows
            )

            snap_row = await (
                await conn.execute(
                    "SELECT id FROM alert_snapshots WHERE fingerprint = ?",
                    (fingerprint,),
                )
            ).fetchone()

            if snap_row is not None:
                snapshot_id = int(snap_row["id"])
                snapshot_reused = True
            else:
                snap_cur = await conn.execute(
                    """
                    INSERT INTO alert_snapshots (card_id, fingerprint, created_at)
                    VALUES (?, ?, ?)
                    """,
                    (card_id, fingerprint, now),
                )
                snapshot_id = int(snap_cur.lastrowid)
                snapshot_reused = False
                for position, row in enumerate(active_rows):
                    await conn.execute(
                        """
                        INSERT INTO alert_snapshot_items
                            (snapshot_id, allocation_id, card_id, partition_id,
                             partition_ref, pod_uid, allocated_at, position)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            snapshot_id,
                            row["id"],
                            row["card_id"],
                            row["partition_id"],
                            row["partition_ref"],
                            row["pod_uid"],
                            row["allocated_at"],
                            position,
                        ),
                    )

            await conn.execute(
                """
                INSERT INTO gpu_alerts (alert_no, card_id, snapshot_id, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (alert_no, card_id, snapshot_id, now),
            )

            return {
                "outcome": "created",
                "alert": {
                    "alert_no": alert_no,
                    "card_id": card_id,
                    "snapshot_id": snapshot_id,
                    "created_at": now,
                },
                "snapshot_reused": snapshot_reused,
                "roster_size": len(active_rows),
            }
