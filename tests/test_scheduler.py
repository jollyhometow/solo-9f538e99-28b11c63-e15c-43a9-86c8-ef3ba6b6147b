"""调度器核心行为测试：状态机、拒绝原因、跨卡独立性、迟到探测、重启恢复。"""

from __future__ import annotations

import asyncio

import pytest

from app.database import Database
from app.models import ProbeMode, ProbeState, RejectReason
from app.scheduler import PartitionAllocatedError, ResourceNotFound, Scheduler


def _key(card: int, part: int) -> tuple[int, int]:
    return card, part


async def _probe_and_wait(scheduler, card, pids, mode, delay=0.0):
    await scheduler.request_probe(card, pids, mode, delay)
    # 让零延迟 / 已到期的探测任务跑完
    await asyncio.sleep(0.05)


async def _partition(scheduler, card, part):
    cards = await scheduler.list_cards()
    return cards[card]["partitions"][part]


# --------------------------------------------------------------------- #
# 1. 未确认空闲 / 有进程 / 探测失败 / 探测中 / 已分配 一律拒绝
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_unknown_partition_cannot_be_allocated(started_scheduler):
    res = await started_scheduler.allocate("pod-1", 0, 0)
    assert res["granted"] is False
    assert res["reason"] == RejectReason.PARTITION_UNKNOWN


@pytest.mark.asyncio
async def test_busy_partition_cannot_be_allocated(started_scheduler):
    await _probe_and_wait(started_scheduler, 0, [0], ProbeMode.HAS_PROCESS)
    info = await _partition(started_scheduler, 0, 0)
    assert info["status"] == "busy"

    res = await started_scheduler.allocate("pod-1", 0, 0)
    assert res["granted"] is False
    assert res["reason"] == RejectReason.PARTITION_BUSY


@pytest.mark.asyncio
async def test_failed_probe_partition_cannot_be_allocated(started_scheduler):
    await _probe_and_wait(started_scheduler, 0, [1], ProbeMode.FAIL)
    res = await started_scheduler.allocate("pod-1", 0, 1)
    assert res["granted"] is False
    assert res["reason"] == RejectReason.PARTITION_FAILED


@pytest.mark.asyncio
async def test_probing_partition_cannot_be_allocated(started_scheduler):
    # 长延迟，分区停留在 probing
    await started_scheduler.request_probe(0, [2], ProbeMode.NO_PROCESS, 30.0)
    info = await _partition(started_scheduler, 0, 2)
    assert info["status"] == "probing"

    res = await started_scheduler.allocate("pod-1", 0, 2)
    assert res["granted"] is False
    assert res["reason"] == RejectReason.PARTITION_PROBING


@pytest.mark.asyncio
async def test_free_partition_can_be_allocated_and_then_locked(started_scheduler):
    await _probe_and_wait(started_scheduler, 0, [0], ProbeMode.NO_PROCESS)
    ok = await started_scheduler.allocate("pod-a", 0, 0)
    assert ok["granted"] is True
    assert ok["partition_ref"] == "gpu0-mig0"

    again = await started_scheduler.allocate("pod-b", 0, 0)
    assert again["granted"] is False
    assert again["reason"] == RejectReason.PARTITION_ALLOCATED

    info = await _partition(started_scheduler, 0, 0)
    assert info["status"] == "allocated"
    assert info["allocated_to"] == "pod-a"

    # 已分配分区拒绝重新探测
    with pytest.raises(PartitionAllocatedError):
        await started_scheduler.request_probe(0, [0], ProbeMode.NO_PROCESS, 0.0)


@pytest.mark.asyncio
async def test_one_pod_cannot_hold_two_partitions(started_scheduler):
    await _probe_and_wait(started_scheduler, 0, [0], ProbeMode.NO_PROCESS)
    await _probe_and_wait(started_scheduler, 1, [0], ProbeMode.NO_PROCESS)

    ok = await started_scheduler.allocate("pod-x", 0, 0)
    assert ok["granted"] is True

    dup = await started_scheduler.allocate("pod-x", 1, 0)
    assert dup["granted"] is False
    assert dup["reason"] == RejectReason.POD_ALREADY_ALLOCATED


# --------------------------------------------------------------------- #
# 2. 跨卡独立性：核对一张卡不影响另一张卡已确认空闲的分区接单
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_cross_card_independent_allocation(started_scheduler):
    # 卡 0：全部探测为有进程
    await _probe_and_wait(started_scheduler, 0, None, ProbeMode.HAS_PROCESS)
    # 卡 1：一个分区确认空闲
    await _probe_and_wait(started_scheduler, 1, [1], ProbeMode.NO_PROCESS)

    # 卡 0 的繁忙分区被拒
    rejected = await started_scheduler.allocate("pod-1", 0, 0)
    assert rejected["granted"] is False
    assert rejected["reason"] == RejectReason.PARTITION_BUSY

    # 卡 1 的空闲分区照常接单
    granted = await started_scheduler.allocate("pod-1", 1, 1)
    assert granted["granted"] is True
    assert granted["partition_ref"] == "gpu1-mig1"

    # 卡 1 后续探测（核对）不影响卡 0；卡 1 其他未探测分区仍不可派
    rejected_unknown = await started_scheduler.allocate("pod-2", 1, 0)
    assert rejected_unknown["granted"] is False
    assert rejected_unknown["reason"] == RejectReason.PARTITION_UNKNOWN


# --------------------------------------------------------------------- #
# 3. 可重新核对；迟到结果不能盖掉较新结论，也不能盖掉已成功的分配
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_reprobe_supersedes_late_result(started_scheduler):
    s = started_scheduler
    # 第一次：延迟 0.3s 的“无进程”探测
    await s.request_probe(0, [0], ProbeMode.NO_PROCESS, 0.3)
    rt = s._partitions[_key(0, 0)]
    first_gen = rt.generation
    assert rt.state == ProbeState.PROBING

    # 重新核对：立即的“有进程”探测，代号前进
    await _probe_and_wait(s, 0, [0], ProbeMode.HAS_PROCESS, 0.0)
    assert rt.state == ProbeState.BUSY
    assert rt.generation == first_gen + 1

    # 等第一次的迟到结果落地
    await asyncio.sleep(0.4)
    assert rt.state == ProbeState.BUSY, "迟到结果不得盖掉较新的结论"

    events = s.list_events(20)
    stale = [e for e in events if e["type"] == "probe_stale"]
    assert stale and "迟到" in stale[-1]["detail"]


@pytest.mark.asyncio
async def test_late_probe_cannot_overwrite_allocation(started_scheduler):
    s = started_scheduler
    # 长延迟探测挂起
    await s.request_probe(0, [1], ProbeMode.NO_PROCESS, 0.35)
    rt = s._partitions[_key(0, 1)]
    gen = rt.generation

    # 重新核对并立即确认空闲，然后马上分配
    await _probe_and_wait(s, 0, [1], ProbeMode.NO_PROCESS, 0.0)
    granted = await s.allocate("pod-late", 0, 1)
    assert granted["granted"] is True

    await asyncio.sleep(0.45)
    info = await _partition(s, 0, 1)
    assert info["status"] == "allocated"
    assert info["allocated_to"] == "pod-late"
    assert rt.generation >= gen


@pytest.mark.asyncio
async def test_probe_generation_guard_directly(started_scheduler):
    """直接驱动 _run_probe，验证代号守卫与已分配守卫两条分支。"""
    s = started_scheduler
    await s.request_probe(1, [2], ProbeMode.NO_PROCESS, 0.0)
    await asyncio.sleep(0.05)
    rt = s._partitions[_key(1, 2)]
    old_gen = rt.generation

    # 代号过期 -> 丢弃，状态保持 free
    await s._run_probe(1, 2, old_gen - 1, ProbeMode.HAS_PROCESS, 0.0)
    assert rt.state == ProbeState.FREE

    # 已分配 -> 迟到结果丢弃
    await s.allocate("pod-g", 1, 2)
    await s._run_probe(1, 2, rt.generation, ProbeMode.HAS_PROCESS, 0.0)
    assert rt.allocated_to == "pod-g"


# --------------------------------------------------------------------- #
# 4. 释放后需重新探测
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_release_invalidates_free_conclusion(started_scheduler):
    s = started_scheduler
    await _probe_and_wait(s, 0, [0], ProbeMode.NO_PROCESS)
    await s.allocate("pod-r", 0, 0)
    out = await s.release("pod-r")
    assert out["released"] is True

    info = await _partition(s, 0, 0)
    assert info["status"] == "unknown"

    rejected = await s.allocate("pod-r2", 0, 0)
    assert rejected["reason"] == RejectReason.PARTITION_UNKNOWN

    with pytest.raises(ResourceNotFound):
        await s.release("pod-r")


# --------------------------------------------------------------------- #
# 5. 设备插件重启：从 SQLite 找回分配，未分配分区回到 unknown
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_restart_recovers_allocations_from_sqlite(settings):
    db = Database(settings.db_path)
    s1 = Scheduler(
        db,
        cards=settings.cards,
        partitions_per_card=settings.partitions_per_card,
        event_history=settings.event_history,
    )
    await s1.start()
    await _probe_and_wait(s1, 0, [0], ProbeMode.NO_PROCESS)
    await _probe_and_wait(s1, 1, [2], ProbeMode.NO_PROCESS)
    await s1.allocate("pod-restart-1", 0, 0)
    await s1.allocate("pod-restart-2", 1, 2)
    # 释放一个，制造历史记录
    await s1.release("pod-restart-2")
    await s1.shutdown()

    # 新实例 = 设备插件重启：内存态探测结论全部丢失，只剩 SQLite
    db2 = Database(settings.db_path)
    s2 = Scheduler(
        db2,
        cards=settings.cards,
        partitions_per_card=settings.partitions_per_card,
        event_history=settings.event_history,
    )
    await s2.start()

    cards = await s2.list_cards()
    assert cards[0]["partitions"][0]["status"] == "allocated"
    assert cards[0]["partitions"][0]["allocated_to"] == "pod-restart-1"
    # 未分配分区（含曾释放的）回到 unknown，必须重新探测
    assert cards[1]["partitions"][2]["status"] == "unknown"
    assert cards[0]["partitions"][1]["status"] == "unknown"

    # 找回的分配继续生效，同一 Pod 不能重复申请
    dup = await s2.allocate("pod-restart-1", 0, 1)
    assert dup["reason"] == RejectReason.POD_ALREADY_ALLOCATED

    # 已找回的分区不能再次派出
    blocked = await s2.allocate("pod-new", 0, 0)
    assert blocked["reason"] == RejectReason.PARTITION_ALLOCATED

    # 历史记录仍可查（含已释放）
    history = await s2.list_allocations(active_only=False)
    assert len(history) == 2
    active = await s2.list_allocations(active_only=True)
    assert len(active) == 1
    await s2.shutdown()


# --------------------------------------------------------------------- #
# 6. 不存在的资源
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_missing_card_and_partition(started_scheduler):
    res = await started_scheduler.allocate("pod-z", 9, 0)
    assert res["granted"] is False
    assert res["reason"] == RejectReason.CARD_NOT_FOUND

    res = await started_scheduler.allocate("pod-z", 0, 99)
    assert res["granted"] is False
    assert res["reason"] == RejectReason.PARTITION_NOT_FOUND

    with pytest.raises(ResourceNotFound):
        await started_scheduler.request_probe(9, None, ProbeMode.FAIL, 0.0)
