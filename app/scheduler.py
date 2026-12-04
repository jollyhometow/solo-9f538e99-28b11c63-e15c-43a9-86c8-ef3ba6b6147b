"""MIG 分区调度核心。

设计要点
--------
1. 探测状态机只存内存（unknown/probing/free/busy/failed），分配记录持久化到 SQLite；
   设备插件重启后从 SQLite 找回活跃分配，未分配分区回到 unknown，需重新探测。
2. 每次（重新）探测都会让分区 ``generation`` 加一；延迟回报的探测任务落地前先比对
   代号，代号过期或分区已被分配的迟到结果直接丢弃，绝不盖掉较新的结论或已成功的分配。
3. 所有状态变更由单把 asyncio 锁串行化，探测回调与分配请求之间不存在竞态。
4. 只有 free（已确认空闲且无分配）的分区可以派出；allocated/busy/probing/failed/
   unknown 一律拒绝，原因分别回报。
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone

from .database import Database
from .models import ProbeMode, ProbeState, RejectReason, REJECT_MESSAGES


class ResourceNotFound(Exception):
    """卡号 / 分区 / Pod 分配不存在。"""


class PartitionAllocatedError(Exception):
    """对已分配分区发起探测时抛出。"""


@dataclass
class PartitionRuntime:
    card_id: int
    partition_id: int
    state: ProbeState = ProbeState.UNKNOWN
    generation: int = 0
    allocated_to: str | None = None
    allocated_at: str | None = None
    probed_at: str | None = None

    @property
    def ref(self) -> str:
        return f"gpu{self.card_id}-mig{self.partition_id}"


_STATUS_DETAIL = {
    ProbeState.UNKNOWN: "尚未探测，空闲状态未知",
    ProbeState.PROBING: "探测中，结论尚未确认",
    ProbeState.BUSY: "探测到存活进程，分区仍被占用",
    ProbeState.FAILED: "探测失败，空闲状态未确认",
}


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Scheduler:
    def __init__(
        self,
        db: Database,
        *,
        cards: int,
        partitions_per_card: int,
        event_history: int,
    ) -> None:
        self._db = db
        self._cards = cards
        self._partitions_per_card = partitions_per_card
        self._partitions: dict[tuple[int, int], PartitionRuntime] = {}
        self._pod_to_ref: dict[str, tuple[int, int]] = {}
        self._lock = asyncio.Lock()
        self._tasks: set[asyncio.Task] = set()
        self._events: deque[dict] = deque(maxlen=event_history)
        self._event_seq = 0

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #
    async def start(self) -> None:
        await self._db.connect()
        self._partitions = {
            (c, p): PartitionRuntime(card_id=c, partition_id=p)
            for c in range(self._cards)
            for p in range(self._partitions_per_card)
        }
        # 重启恢复：从 SQLite 找回未释放的分配记录
        rows = await self._db.load_active_allocations()
        orphans = []
        for row in rows:
            key = (row["card_id"], row["partition_id"])
            rt = self._partitions.get(key)
            if rt is None:
                orphans.append(row["partition_ref"])
                continue
            rt.allocated_to = row["pod_uid"]
            rt.allocated_at = row["allocated_at"]
            self._pod_to_ref[row["pod_uid"]] = key
        if orphans:
            raise RuntimeError(
                "SQLite 中存在当前拓扑无法识别的活跃分配，请调整卡/分区配置或清理数据库："
                + ", ".join(orphans)
            )
        self._emit(
            "scheduler_started",
            detail=(
                f"启动完成：{self._cards} 张卡 x {self._partitions_per_card} 个分区，"
                f"从 SQLite 恢复 {len(rows)} 条活跃分配"
            ),
        )

    async def shutdown(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        self._tasks.clear()
        await self._db.close()

    async def reset(self) -> None:
        """演练重置：取消在途探测、清空分配历史、全部分区回到 unknown。"""
        async with self._lock:
            for task in list(self._tasks):
                task.cancel()
            self._tasks.clear()
            await self._db.clear_allocation_history()
            self._partitions = {
                (c, p): PartitionRuntime(card_id=c, partition_id=p)
                for c in range(self._cards)
                for p in range(self._partitions_per_card)
            }
            self._pod_to_ref.clear()
            self._events.clear()
            self._event_seq = 0
            self._emit(
                "reset",
                detail="演练环境已重置，分配历史已清空，全部分区回到 unknown",
            )

    # ------------------------------------------------------------------ #
    # 事件
    # ------------------------------------------------------------------ #
    def _emit(
        self,
        etype: str,
        *,
        card_id: int | None = None,
        partition_id: int | None = None,
        pod_uid: str | None = None,
        generation: int | None = None,
        detail: str | None = None,
    ) -> None:
        self._event_seq += 1
        ref = None
        if card_id is not None and partition_id is not None:
            ref = f"gpu{card_id}-mig{partition_id}"
        self._events.append(
            {
                "seq": self._event_seq,
                "ts": _utcnow_iso(),
                "type": etype,
                "card_id": card_id,
                "partition_id": partition_id,
                "partition_ref": ref,
                "pod_uid": pod_uid,
                "generation": generation,
                "detail": detail,
            }
        )

    def list_events(self, limit: int) -> list[dict]:
        items = list(self._events)
        return items[-limit:] if limit > 0 else items

    # ------------------------------------------------------------------ #
    # 校验与视图
    # ------------------------------------------------------------------ #
    def _require_card(self, card_id: int) -> None:
        if not 0 <= card_id < self._cards:
            raise ResourceNotFound(f"卡号 {card_id} 不存在，当前共有 {self._cards} 张卡")

    def _require_partition(self, card_id: int, partition_id: int) -> PartitionRuntime:
        self._require_card(card_id)
        rt = self._partitions.get((card_id, partition_id))
        if rt is None:
            raise ResourceNotFound(
                f"卡 {card_id} 上没有分区 {partition_id}，"
                f"每张卡有 {self._partitions_per_card} 个分区"
            )
        return rt

    @staticmethod
    def _public_status(rt: PartitionRuntime) -> str:
        if rt.allocated_to is not None:
            return "allocated"
        return rt.state.value

    @staticmethod
    def _detail(rt: PartitionRuntime) -> str:
        if rt.allocated_to is not None:
            return f"已分配给 Pod {rt.allocated_to}"
        if rt.state == ProbeState.FREE:
            return "已确认空闲，可分配"
        if rt.state == ProbeState.PROBING:
            return f"探测中，结论尚未确认（generation={rt.generation}）"
        return _STATUS_DETAIL[rt.state]

    def _partition_view(self, rt: PartitionRuntime) -> dict:
        return {
            "card_id": rt.card_id,
            "partition_id": rt.partition_id,
            "partition_ref": rt.ref,
            "status": self._public_status(rt),
            "probe_state": rt.state,
            "generation": rt.generation,
            "allocated_to": rt.allocated_to,
            "detail": self._detail(rt),
            "probed_at": rt.probed_at,
        }

    async def list_cards(self) -> list[dict]:
        async with self._lock:
            return [
                {
                    "card_id": card_id,
                    "partition_count": self._partitions_per_card,
                    "partitions": [
                        self._partition_view(self._partitions[(card_id, p)])
                        for p in range(self._partitions_per_card)
                    ],
                }
                for card_id in range(self._cards)
            ]

    # ------------------------------------------------------------------ #
    # 探测（可指定分区，可模拟无进程 / 有进程 / 失败 / 延迟回报）
    # ------------------------------------------------------------------ #
    async def request_probe(
        self,
        card_id: int,
        partition_ids: list[int] | None,
        mode: ProbeMode,
        delay_seconds: float,
    ) -> list[dict]:
        async with self._lock:
            self._require_card(card_id)
            targets = partition_ids
            if targets is None:
                targets = list(range(self._partitions_per_card))
            accepted: list[dict] = []
            scheduled: list[tuple[PartitionRuntime, int]] = []
            seen: set[int] = set()
            for pid in targets:
                if pid in seen:
                    continue
                seen.add(pid)
                rt = self._require_partition(card_id, pid)
                if rt.allocated_to is not None:
                    # 已有分配的分区不允许重新探测，避免探测结论干扰在跑的 Pod
                    raise PartitionAllocatedError(
                        f"{rt.ref} 已分配给 Pod {rt.allocated_to}，不能对其发起探测"
                    )
                rt.generation += 1
                rt.state = ProbeState.PROBING
                rt.probed_at = None
                gen = rt.generation
                scheduled.append((rt, gen))
                self._emit(
                    "probe_scheduled",
                    card_id=card_id,
                    partition_id=pid,
                    generation=gen,
                    detail=(
                        f"探测已受理（mode={mode.value}，延迟 {delay_seconds}s）"
                    ),
                )
                accepted.append(
                    {
                        "partition_ref": rt.ref,
                        "card_id": card_id,
                        "partition_id": pid,
                        "mode": mode,
                        "delay_seconds": delay_seconds,
                        "generation": gen,
                        "state": ProbeState.PROBING,
                    }
                )

        # 锁外创建延迟回报任务
        for rt, gen in scheduled:
            task = asyncio.create_task(
                self._run_probe(
                    rt.card_id, rt.partition_id, gen, mode, delay_seconds
                )
            )
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        return accepted

    async def _run_probe(
        self,
        card_id: int,
        partition_id: int,
        generation: int,
        mode: ProbeMode,
        delay_seconds: float,
    ) -> None:
        if delay_seconds > 0:
            await asyncio.sleep(delay_seconds)
        async with self._lock:
            rt = self._partitions.get((card_id, partition_id))
            # 守卫 1：重新探测后代号已前进，迟到结果作废
            if rt is None or rt.generation != generation:
                self._emit(
                    "probe_stale",
                    card_id=card_id,
                    partition_id=partition_id,
                    generation=generation,
                    detail=(
                        "迟到的探测结果已丢弃：存在代号更新的探测结论"
                        if rt is not None
                        else "迟到的探测结果已丢弃：分区已不存在"
                    ),
                )
                return
            # 守卫 2：分区已被成功分配，迟到结果不能改写分配
            if rt.allocated_to is not None:
                self._emit(
                    "probe_stale",
                    card_id=card_id,
                    partition_id=partition_id,
                    generation=generation,
                    detail="迟到的探测结果已丢弃：分区已成功分配给 Pod",
                )
                return

            now = _utcnow_iso()
            rt.probed_at = now
            if mode == ProbeMode.NO_PROCESS:
                rt.state = ProbeState.FREE
                etype, detail = "probe_free", "探测完成：无存活进程，分区确认空闲"
            elif mode == ProbeMode.HAS_PROCESS:
                rt.state = ProbeState.BUSY
                etype, detail = "probe_completed", "探测完成：发现存活进程，分区仍被占用"
            else:
                rt.state = ProbeState.FAILED
                etype, detail = "probe_failed", "探测失败：空闲状态未确认"
            self._emit(
                etype,
                card_id=card_id,
                partition_id=partition_id,
                generation=generation,
                detail=detail,
            )

    # ------------------------------------------------------------------ #
    # 分配 / 释放
    # ------------------------------------------------------------------ #
    @staticmethod
    def _reject_for_state(rt: PartitionRuntime) -> RejectReason:
        if rt.allocated_to is not None:
            return RejectReason.PARTITION_ALLOCATED
        return {
            ProbeState.BUSY: RejectReason.PARTITION_BUSY,
            ProbeState.PROBING: RejectReason.PARTITION_PROBING,
            ProbeState.FAILED: RejectReason.PARTITION_FAILED,
            ProbeState.UNKNOWN: RejectReason.PARTITION_UNKNOWN,
            ProbeState.FREE: RejectReason.PARTITION_ALLOCATED,  # 理论不可达
        }[rt.state]

    def _reject_body(self, reason: RejectReason, pod_uid: str) -> dict:
        return {
            "granted": False,
            "pod_uid": pod_uid,
            "reason": reason,
            "reason_message": REJECT_MESSAGES[reason],
        }

    async def allocate(self, pod_uid: str, card_id: int, partition_id: int) -> dict:
        async with self._lock:
            try:
                self._require_card(card_id)
                rt = self._require_partition(card_id, partition_id)
            except ResourceNotFound:
                if card_id < 0 or card_id >= self._cards:
                    reason = RejectReason.CARD_NOT_FOUND
                else:
                    reason = RejectReason.PARTITION_NOT_FOUND
                return self._reject_body(reason, pod_uid)

            # 同一 Pod 不能重复申请
            if pod_uid in self._pod_to_ref:
                return self._reject_body(
                    RejectReason.POD_ALREADY_ALLOCATED, pod_uid
                )

            # 只有 free 才能派出
            if rt.allocated_to is not None or rt.state != ProbeState.FREE:
                return self._reject_body(self._reject_for_state(rt), pod_uid)

            now = _utcnow_iso()
            try:
                await self._db.insert_allocation(
                    card_id=card_id,
                    partition_id=partition_id,
                    partition_ref=rt.ref,
                    pod_uid=pod_uid,
                    allocated_at=now,
                )
            except Exception as exc:  # 唯一索引兜底
                await self._db.conn.rollback()
                reason = (
                    RejectReason.POD_ALREADY_ALLOCATED
                    if "ux_active_pod" in str(exc)
                    else RejectReason.PARTITION_ALLOCATED
                )
                return self._reject_body(reason, pod_uid)

            rt.allocated_to = pod_uid
            rt.allocated_at = now
            self._pod_to_ref[pod_uid] = (card_id, partition_id)
            self._emit(
                "allocated",
                card_id=card_id,
                partition_id=partition_id,
                pod_uid=pod_uid,
                generation=rt.generation,
                detail=f"分区已分配给 Pod {pod_uid}",
            )
            return {
                "granted": True,
                "pod_uid": pod_uid,
                "card_id": card_id,
                "partition_id": partition_id,
                "partition_ref": rt.ref,
                "allocated_at": now,
                "reason": None,
                "reason_message": None,
            }

    async def release(self, pod_uid: str) -> dict:
        async with self._lock:
            key = self._pod_to_ref.pop(pod_uid, None)
            if key is None:
                raise ResourceNotFound(f"Pod {pod_uid} 没有活跃分配，无法释放")
            now = _utcnow_iso()
            await self._db.mark_released(pod_uid, now)
            rt = self._partitions[key]
            rt.allocated_to = None
            rt.allocated_at = None
            # 释放后空闲结论作废，需要重新探测确认；同时作废旧代号的在途结果
            rt.state = ProbeState.UNKNOWN
            rt.probed_at = None
            rt.generation += 1
            self._emit(
                "released",
                card_id=rt.card_id,
                partition_id=rt.partition_id,
                pod_uid=pod_uid,
                generation=rt.generation,
                detail="Pod 已释放分区，空闲结论作废，需重新探测确认",
            )
            return {
                "released": True,
                "pod_uid": pod_uid,
                "partition_ref": rt.ref,
                "released_at": now,
            }

    # ------------------------------------------------------------------ #
    # 分配查询
    # ------------------------------------------------------------------ #
    async def get_active_allocation(self, pod_uid: str) -> dict | None:
        async with self._lock:
            key = self._pod_to_ref.get(pod_uid)
            if key is None:
                return None
            rt = self._partitions[key]
            return {
                "card_id": rt.card_id,
                "partition_id": rt.partition_id,
                "partition_ref": rt.ref,
                "pod_uid": pod_uid,
                "allocated_at": rt.allocated_at or _utcnow_iso(),
            }

    async def list_allocations(self, active_only: bool) -> list[dict]:
        return await self._db.list_allocations(active_only)
