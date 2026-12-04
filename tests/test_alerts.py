"""GPU 故障告警登记 / 名单快照 / 按号回查测试。

覆盖需求要点：
- 登记时事务性冻结该卡活跃分配名单（Pod UID + MIG 分区号）；
- 回查只取自冻结快照，不扫描告警之后的调度历史；
- 标出哪些原分配已结束；同一 Pod 重新领到原分区算新分配；
- 重置 / 重启后仍可查；
- 原号同卡重报沿用原名单；同号换卡 409；
- 不同告警号同归属连报只新增告警记录、名单快照只存一份；
- 写入失败整体回滚，不留半张单；
- 登记与调度交错时名单一致、无死锁。
"""

from __future__ import annotations

import asyncio
import os
import tempfile

import aiosqlite
import pytest
from httpx import ASGITransport, AsyncClient

from app.config import Settings
from app.main import build_app
from app.models import ProbeMode


async def _settle() -> None:
    """让出事件循环，使 delay=0 的探测回调完成落地。"""
    await asyncio.sleep(0.05)


@pytest.fixture()
def api_settings():
    with tempfile.TemporaryDirectory() as tmp:
        yield Settings(
            cards=2,
            partitions_per_card=3,
            db_path=os.path.join(tmp, "alert_api.db"),
            event_history=200,
        )


async def _alloc(client, pod: str, card: int, part: int) -> dict:
    """探测为无进程并分配成功，返回分配响应。"""
    r = await client.post(
        f"/cards/{card}/partitions/{part}/probe",
        json={"mode": "no_process"},
    )
    assert r.status_code == 202
    await _settle()
    r = await client.post(
        "/allocations",
        json={"pod_uid": pod, "card_id": card, "partition_id": part},
    )
    body = r.json()
    assert body["granted"] is True, body
    return body


async def _probe_wait(scheduler, card: int, part: int, mode: ProbeMode) -> None:
    await scheduler.request_probe(card, [part], mode, 0.0)
    await asyncio.sleep(0.05)


# --------------------------------------------------------------------- #
# 1. 登记即冻结：名单内容、字段、卡号范围
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_register_alert_freezes_active_roster(api_client):
    await _alloc(api_client, "pod-a", 0, 0)
    await _alloc(api_client, "pod-b", 0, 1)
    await _alloc(api_client, "pod-c", 1, 0)

    r = await api_client.post("/alerts", json={"alert_no": "ALM-001", "card_id": 0})
    assert r.status_code == 200, r.text
    body = r.json()

    assert body["alert_no"] == "ALM-001"
    assert body["alert_id"] == "ALM-001"  # 兼容别名
    assert body["card_id"] == 0
    assert body["created"] is True
    assert body["replayed"] is False
    assert body["snapshot_reused"] is False
    assert isinstance(body["snapshot_id"], int)

    assert body["roster_count"] == 2
    assert body["active_count"] == 2
    assert body["ended_count"] == 0
    roster = body["roster"]
    # 别名指向同一份名单数据
    assert body["items"] == roster
    assert body["allocations"] == roster

    assert [(i["partition_id"], i["pod_uid"]) for i in roster] == [
        (0, "pod-a"),
        (1, "pod-b"),
    ]
    first = roster[0]
    assert first["partition_ref"] == "gpu0-mig0"
    assert first["allocation_id"] is not None
    assert first["allocated_at"]
    assert first["status"] == "active"
    assert first["state"] == "active"
    assert first["still_occupying"] is True
    assert first["is_active"] is True
    assert first["ended"] is False
    assert first["ended_at"] is None
    assert first["same_pod_reassigned"] is False
    assert first["pod"] == "pod-a"  # 兼容别名
    assert first["mig_partition_id"] == 0  # 兼容别名
    assert first["current_allocation"] is not None
    assert first["current_allocation"]["allocation_id"] == first["allocation_id"]

    # 只冻结指定卡：卡 1 的 pod-c 不在卡 0 名单里
    r = await api_client.post("/alerts", json={"alert_no": "ALM-C1", "card_id": 1})
    c1 = r.json()
    assert c1["roster_count"] == 1
    assert c1["roster"][0]["pod_uid"] == "pod-c"
    assert c1["roster"][0]["partition_id"] == 0

    # 事件流留有登记记录（告警号走独立字段）
    events = (await api_client.get("/events?limit=50")).json()
    assert any(
        e["type"] == "alert_registered" and e.get("alert_no") == "ALM-001" for e in events
    )


@pytest.mark.asyncio
async def test_empty_card_roster_allowed(api_client):
    r = await api_client.post("/alerts", json={"alert_no": "ALM-EMPTY", "card_id": 1})
    assert r.status_code == 200
    body = r.json()
    assert body["roster"] == []
    assert body["roster_count"] == 0
    assert body["active_count"] == 0 and body["ended_count"] == 0


# --------------------------------------------------------------------- #
# 2. 回查不扫描告警之后的调度历史；原分配结束要标注
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_lookup_uses_frozen_roster_not_later_history(api_client):
    await _alloc(api_client, "pod-a", 0, 0)
    r = await api_client.post("/alerts", json={"alert_no": "ALM-FREEZE", "card_id": 0})
    snap_id = r.json()["snapshot_id"]
    frozen_alloc_id = r.json()["roster"][0]["allocation_id"]

    # 告警之后：原 Pod 释放，同分区换了新 Pod；另一个分区新增分配
    r = await api_client.delete("/allocations/pod-a")
    assert r.status_code == 200
    await _alloc(api_client, "pod-new", 0, 0)
    await _alloc(api_client, "pod-late", 0, 2)

    r = await api_client.get("/alerts/ALM-FREEZE")
    assert r.status_code == 200
    body = r.json()
    assert body["snapshot_id"] == snap_id
    # 名单仍是登记时的一条，告警之后新增的 pod-new / pod-late 不得进入名单
    assert body["roster_count"] == 1
    item = body["roster"][0]
    assert item["pod_uid"] == "pod-a"
    assert item["partition_id"] == 0
    assert item["allocation_id"] == frozen_alloc_id
    assert item["status"] == "ended"
    assert item["still_occupying"] is False
    assert item["ended"] is True
    assert item["end_reason"] == "released"
    assert item["ended_at"]
    # 该分区当前确实有新占用者（点查），但与原 Pod 不同
    assert item["current_allocation"]["pod_uid"] == "pod-new"
    assert item["current_allocation"]["allocation_id"] != frozen_alloc_id
    assert item["same_pod_reassigned"] is False
    assert body["active_count"] == 0
    assert body["ended_count"] == 1


# --------------------------------------------------------------------- #
# 3. 同一 Pod 重新领到原分区 = 新分配：旧条目 ended + 新快照
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_same_pod_reacquiring_same_partition_is_new_allocation(api_client):
    await _alloc(api_client, "pod-rex", 0, 0)
    r = await api_client.post("/alerts", json={"alert_no": "ALM-REX", "card_id": 0})
    first = r.json()
    old_snap = first["snapshot_id"]
    old_alloc_id = first["roster"][0]["allocation_id"]

    # 释放 -> 重新探测 -> 同一 Pod 重新领到同一分区
    assert (await api_client.delete("/allocations/pod-rex")).status_code == 200
    await _alloc(api_client, "pod-rex", 0, 0)

    r = await api_client.get("/alerts/ALM-REX")
    item = r.json()["roster"][0]
    assert item["status"] == "ended", "冻结的原分配必须仍是 ended，不能被新分配盖成 active"
    assert item["end_reason"] == "released"
    assert item["same_pod_reassigned"] is True
    assert item["current_allocation"] is not None
    assert item["current_allocation"]["pod_uid"] == "pod-rex"
    assert item["current_allocation"]["allocation_id"] != old_alloc_id

    # 重派后的当前归属再登记新告警：指纹不同 -> 新快照，名单指向新分配行
    r = await api_client.post("/alerts", json={"alert_no": "ALM-REX-2", "card_id": 0})
    second = r.json()
    assert second["created"] is True
    assert second["snapshot_id"] != old_snap
    assert second["roster"][0]["allocation_id"] == item["current_allocation"]["allocation_id"]
    assert second["roster"][0]["status"] == "active"

    # 原号重报仍沿用第一次的原名单（旧分配身份）
    r = await api_client.post("/alerts", json={"alert_no": "ALM-REX", "card_id": 0})
    replay = r.json()
    assert replay["replayed"] is True
    assert replay["created"] is False
    assert replay["snapshot_id"] == old_snap
    assert replay["roster"][0]["allocation_id"] == old_alloc_id


# --------------------------------------------------------------------- #
# 4. 原号同卡重报幂等沿用原名单；同号换卡拒绝
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_same_alert_no_same_card_replay_is_idempotent(api_client):
    await _alloc(api_client, "pod-a", 0, 0)
    r = await api_client.post("/alerts", json={"alert_no": "ALM-DUP", "card_id": 0})
    first = r.json()
    first_identity = [
        (i["pod_uid"], i["card_id"], i["partition_id"], i["allocation_id"])
        for i in first["roster"]
    ]

    # 期间状态变化：释放原分配
    await api_client.delete("/allocations/pod-a")

    r = await api_client.post("/alerts", json={"alert_no": "ALM-DUP", "card_id": 0})
    assert r.status_code == 200
    replay = r.json()
    assert replay["replayed"] is True
    assert replay["created"] is False
    assert replay["snapshot_reused"] is True
    assert replay["snapshot_id"] == first["snapshot_id"]
    # 沿用原名单：冻结的身份（含 allocation 行 id）与首次登记完全一致
    replay_identity = [
        (i["pod_uid"], i["card_id"], i["partition_id"], i["allocation_id"])
        for i in replay["roster"]
    ]
    assert replay_identity == first_identity
    # 但回查标注已随台账现状变为 ended
    assert replay["roster"][0]["status"] == "ended"

    # 告警列表里只有一条告警记录
    r = await api_client.get("/alerts")
    alerts = r.json()
    assert len(alerts) == 1
    assert alerts[0]["alert_no"] == "ALM-DUP"


@pytest.mark.asyncio
async def test_same_alert_no_different_card_rejected(api_client):
    await _alloc(api_client, "pod-c0", 0, 0)
    await _alloc(api_client, "pod-c1", 1, 0)

    r = await api_client.post("/alerts", json={"alert_no": "ALM-CARD", "card_id": 0})
    assert r.status_code == 200

    # 标准路径换卡 -> 409
    r = await api_client.post("/alerts", json={"alert_no": "ALM-CARD", "card_id": 1})
    assert r.status_code == 409
    assert "ALM-CARD" in r.json()["detail"]
    assert "0" in r.json()["detail"] and "1" in r.json()["detail"]

    # 兼容别名路径换卡同样拒绝
    r = await api_client.post("/gpu-alerts", json={"alert_id": "ALM-CARD", "card_id": 1})
    assert r.status_code == 409

    # 原登记不受影响，仍是卡 0 的名单
    r = await api_client.get("/alerts/ALM-CARD")
    body = r.json()
    assert body["card_id"] == 0
    assert body["roster"][0]["pod_uid"] == "pod-c0"


# --------------------------------------------------------------------- #
# 5. 同归属连报告警：只增告警记录，名单快照只存一份
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_repeated_alerts_same_ownership_share_one_snapshot(api_client, tmp_db_path):
    await _alloc(api_client, "pod-a", 0, 0)
    await _alloc(api_client, "pod-b", 0, 1)

    r1 = await api_client.post("/alerts", json={"alert_no": "ALM-A", "card_id": 0})
    a = r1.json()
    assert a["snapshot_reused"] is False
    snap = a["snapshot_id"]

    r2 = await api_client.post("/alerts", json={"alert_no": "ALM-B", "card_id": 0})
    b = r2.json()
    assert b["created"] is True
    assert b["snapshot_reused"] is True
    assert b["snapshot_id"] == snap
    assert b["snapshot_shared"] is True

    # 别名路径 + alert_id 别名
    r3 = await api_client.post("/gpu-alerts", json={"alert_id": "ALM-C", "card_id": 0})
    c = r3.json()
    assert r3.status_code == 200
    assert c["alert_no"] == "ALM-C"
    assert c["snapshot_id"] == snap

    # 三张告警记录，一个快照，快照条目只有 2 行（名单只存一份）
    async with aiosqlite.connect(tmp_db_path) as db:
        n_alerts = (await (await db.execute("SELECT COUNT(*) FROM gpu_alerts")).fetchone())[0]
        n_snaps = (await (await db.execute("SELECT COUNT(*) FROM alert_snapshots")).fetchone())[0]
        n_items = (
            await (await db.execute("SELECT COUNT(*) FROM alert_snapshot_items")).fetchone()
        )[0]
        n_snap_refs = (
            await (
                await db.execute(
                    "SELECT COUNT(*) FROM gpu_alerts WHERE snapshot_id=?", (snap,)
                )
            ).fetchone()
        )[0]
    assert n_alerts == 3
    assert n_snaps == 1
    assert n_items == 2
    assert n_snap_refs == 3

    # 归属变化（释放一条）后再报 -> 新快照；旧快照名单保持不动
    await api_client.delete("/allocations/pod-a")
    r4 = await api_client.post("/alerts", json={"alert_no": "ALM-D", "card_id": 0})
    d = r4.json()
    assert d["snapshot_reused"] is False
    assert d["snapshot_id"] != snap
    assert d["roster_count"] == 1 and d["roster"][0]["pod_uid"] == "pod-b"

    async with aiosqlite.connect(tmp_db_path) as db:
        n_snaps = (await (await db.execute("SELECT COUNT(*) FROM alert_snapshots")).fetchone())[0]
        old_items = (
            await (
                await db.execute(
                    "SELECT COUNT(*) FROM alert_snapshot_items WHERE snapshot_id=?", (snap,)
                )
            ).fetchone()
        )[0]
    assert n_snaps == 2
    assert old_items == 2


# --------------------------------------------------------------------- #
# 6. 重置后仍可查：告警与名单保留，原分配统一标注 ended
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_alert_still_queryable_after_reset(api_client):
    await _alloc(api_client, "pod-a", 0, 0)
    await _alloc(api_client, "pod-b", 0, 1)
    r = await api_client.post("/alerts", json={"alert_no": "ALM-RESET", "card_id": 0})
    snap = r.json()["snapshot_id"]

    r = await api_client.post("/admin/reset")
    assert r.status_code == 200

    # 重置后按号回查仍 200，名单原样
    r = await api_client.get("/alerts/ALM-RESET")
    assert r.status_code == 200
    body = r.json()
    assert body["snapshot_id"] == snap
    assert [(i["pod_uid"], i["partition_id"]) for i in body["roster"]] == [
        ("pod-a", 0),
        ("pod-b", 1),
    ]
    assert all(i["status"] == "ended" for i in body["roster"])
    assert all(i["end_reason"] == "ledger_cleared" for i in body["roster"])
    assert all(i["current_allocation"] is None for i in body["roster"])
    assert body["ended_count"] == 2 and body["active_count"] == 0

    # 告警列表仍在
    r = await api_client.get("/alerts")
    assert [a["alert_no"] for a in r.json()] == ["ALM-RESET"]

    # 重置后新登记（空卡）正常，且与旧快照指纹不同
    r = await api_client.post("/alerts", json={"alert_no": "ALM-AFTER-RESET", "card_id": 0})
    assert r.status_code == 200
    assert r.json()["snapshot_id"] != snap


# --------------------------------------------------------------------- #
# 7. 重启（新 app 复用同一 SQLite 卷文件）后仍可查，活跃状态恢复正确
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_alert_queryable_after_restart(api_settings):
    async def _start(settings):
        app = build_app(settings)
        transport = ASGITransport(app=app)
        ctx = app.router.lifespan_context(app)
        await ctx.__aenter__()
        client = AsyncClient(transport=transport, base_url="http://test")
        await client.__aenter__()
        return app, ctx, client

    app1, ctx1, ac1 = await _start(api_settings)
    try:
        await _alloc(ac1, "pod-restart-alert", 0, 0)
        r = await ac1.post("/alerts", json={"alert_no": "ALM-RESTART", "card_id": 0})
        assert r.status_code == 200
        frozen_id = r.json()["roster"][0]["allocation_id"]
    finally:
        await ac1.aclose()
        await ctx1.__aexit__(None, None, None)

    # 全新实例 = 容器重启 / 设备插件重启，数据库文件（卷）保留
    app2, ctx2, ac2 = await _start(api_settings)
    try:
        r = await ac2.get("/alerts/ALM-RESTART")
        assert r.status_code == 200
        body = r.json()
        assert body["roster_count"] == 1
        item = body["roster"][0]
        assert item["pod_uid"] == "pod-restart-alert"
        assert item["partition_id"] == 0
        assert item["allocation_id"] == frozen_id
        # 分配记录从 SQLite 恢复 -> 原分配仍 active，仍占原分区
        assert item["status"] == "active"
        assert item["still_occupying"] is True
        assert item["current_allocation"]["allocation_id"] == frozen_id

        # 重启后释放，回查标注 ended
        r = await ac2.delete("/allocations/pod-restart-alert")
        assert r.status_code == 200
        r = await ac2.get("/alerts/ALM-RESTART")
        item = r.json()["roster"][0]
        assert item["status"] == "ended"
        assert item["end_reason"] == "released"
    finally:
        await ac2.aclose()
        await ctx2.__aexit__(None, None, None)


# --------------------------------------------------------------------- #
# 8. 参数 / 路由兼容
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_alert_validation_and_alias_routes(api_client):
    # 卡号越界 -> 404
    r = await api_client.post("/alerts", json={"alert_no": "X", "card_id": 9})
    assert r.status_code == 404

    # 缺卡号 -> 422
    r = await api_client.post("/alerts", json={"alert_no": "X"})
    assert r.status_code == 422

    # 缺告警号 -> 422
    r = await api_client.post("/alerts", json={"card_id": 0})
    assert r.status_code == 422

    # 未知告警号回查 -> 404
    assert (await api_client.get("/alerts/NO-SUCH")).status_code == 404

    # 告警号字段别名
    r = await api_client.post("/alerts", json={"alert": "ALIAS-0", "card_id": 0})
    assert r.status_code == 200
    assert r.json()["alert_no"] == "ALIAS-0"

    r = await api_client.post("/alerts", json={"alert_id": "ALIAS-1", "card_id": 0})
    assert r.status_code == 200
    assert r.json()["alert_no"] == "ALIAS-1"

    r = await api_client.post("/alerts", json={"alarm_no": "ALIAS-2", "card_id": 0})
    assert r.json()["alert_no"] == "ALIAS-2"

    # 卡号在路径上的入口
    r = await api_client.post("/cards/0/alerts", json={"alert_no": "PATH-1"})
    assert r.status_code == 200
    assert r.json()["card_id"] == 0

    # 路径卡号与体卡号不一致 -> 409
    r = await api_client.post(
        "/cards/0/alerts", json={"alert_no": "PATH-2", "card_id": 1}
    )
    assert r.status_code == 409

    # 别名 GET 路径
    r = await api_client.get("/gpu-alerts/ALIAS-1")
    assert r.status_code == 200
    assert r.json()["alert_no"] == "ALIAS-1"


# --------------------------------------------------------------------- #
# 9. 写入失败不留半张单（注入快照条目插入失败）
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_failed_registration_leaves_no_half_ticket(started_scheduler, monkeypatch):
    s = started_scheduler
    await _probe_wait(s, 0, 0, ProbeMode.NO_PROCESS)
    granted = await s.allocate("pod-bomb", 0, 0)
    assert granted["granted"] is True

    db = s._db
    real_execute = db._db.execute

    async def failing_execute(sql, *args, **kwargs):
        if "INSERT INTO alert_snapshot_items" in sql:
            raise RuntimeError("injected failure while writing roster items")
        return await real_execute(sql, *args, **kwargs)

    monkeypatch.setattr(db._db, "execute", failing_execute)

    with pytest.raises(RuntimeError, match="injected failure"):
        await s.register_alert("ALM-BOMB", 0)

    # 事务已回滚：告警头 / 快照 / 条目都不得残留
    async with aiosqlite.connect(db.path) as chk:
        n_alert = (
            await (
                await chk.execute(
                    "SELECT COUNT(*) FROM gpu_alerts WHERE alert_no=?", ("ALM-BOMB",)
                )
            ).fetchone()
        )[0]
        n_snap = (await (await chk.execute("SELECT COUNT(*) FROM alert_snapshots")).fetchone())[0]
        n_items = (
            await (await chk.execute("SELECT COUNT(*) FROM alert_snapshot_items")).fetchone()
        )[0]
    assert n_alert == 0
    assert n_snap == 0
    assert n_items == 0

    # 锁与连接仍可用：去掉故障后正常登记成功
    monkeypatch.undo()
    view = await s.register_alert("ALM-OK", 0)
    assert view["created"] is True
    assert view["roster_count"] == 1
    assert view["roster"][0]["pod_uid"] == "pod-bomb"


# --------------------------------------------------------------------- #
# 10. 登记与分配 / 释放并发交错：无死锁，每份名单完整且身份一致
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_concurrent_registration_interleaved_with_scheduling(started_scheduler):
    s = started_scheduler
    # 两张卡全部分区确认空闲
    for card in range(2):
        for part in range(3):
            await _probe_wait(s, card, part, ProbeMode.NO_PROCESS)

    async def churn(worker: int) -> None:
        # 每个 worker 在固定分区上做 分配->释放 循环；唯一约束会让部分分配被拒，
        # 这正是真实交错场景。
        for i in range(5):
            pod = f"churn-{worker}-{i}"
            res = await s.allocate(pod, worker % 2, i % 3)
            if res["granted"]:
                await s.release(pod)
            await asyncio.sleep(0)

    async def register_one(idx: int) -> dict:
        return await s.register_alert(f"ALM-CONC-{idx:03d}", idx % 2)

    churn_tasks = [asyncio.create_task(churn(w)) for w in range(4)]
    alert_tasks = [asyncio.create_task(register_one(i)) for i in range(16)]
    views = await asyncio.gather(*alert_tasks)
    await asyncio.gather(*churn_tasks)

    assert len(views) == 16
    alerts = await s.list_alerts()
    assert len(alerts) == 16

    for view in views:
        assert view["roster_count"] == len(view["roster"])
        for item in view["roster"]:
            # 冻结身份字段必须与台账行完全一致（整份名单来自同一提交状态）
            alloc = await s._db.get_allocation_by_id(item["allocation_id"])
            assert alloc is not None
            assert alloc["pod_uid"] == item["pod_uid"]
            assert alloc["card_id"] == item["card_id"]
            assert alloc["partition_id"] == item["partition_id"]
            assert alloc["allocated_at"] == item["allocated_at"]
            assert item["status"] in ("active", "ended")


# --------------------------------------------------------------------- #
# 11. 调度器层：换卡冲突与不存在卡号
# --------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_scheduler_alert_conflict_and_missing_card(started_scheduler):
    s = started_scheduler
    await _probe_wait(s, 0, 0, ProbeMode.NO_PROCESS)
    await s.allocate("pod-x", 0, 0)

    view = await s.register_alert("ALM-S", 0)
    assert view["created"] is True

    from app.scheduler import AlertCardConflict, ResourceNotFound

    with pytest.raises(AlertCardConflict):
        await s.register_alert("ALM-S", 1)

    with pytest.raises(ResourceNotFound):
        await s.register_alert("ALM-BAD-CARD", 9)

    assert await s.get_alert("ALM-S") is not None
    assert await s.get_alert("MISSING") is None
