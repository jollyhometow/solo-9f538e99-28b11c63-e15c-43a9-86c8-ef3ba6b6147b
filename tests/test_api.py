"""API 端到端测试：通过 ASGI 传输层打真实路由，含延迟探测与重启恢复。"""

from __future__ import annotations

import asyncio
import os
import tempfile

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import Settings
from app.main import build_app


@pytest.fixture()
def api_settings():
    with tempfile.TemporaryDirectory() as tmp:
        yield Settings(
            cards=2,
            partitions_per_card=3,
            db_path=os.path.join(tmp, "api_mig.db"),
            event_history=200,
        )


@pytest.fixture()
async def client(api_settings):
    app = build_app(api_settings)
    transport = ASGITransport(app=app)
    async with LifespanManager(app):
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac


class LifespanManager:
    """极简 lifespan 管理器（避免引入 asgi-lifespan 依赖）。"""

    def __init__(self, app):
        self.app = app
        self.ctx = app.router.lifespan_context(app)

    async def __aenter__(self):
        await self.ctx.__aenter__()

    async def __aexit__(self, *exc):
        await self.ctx.__aexit__(*exc)


async def _settle() -> None:
    """让出事件循环，使 delay=0 的探测回调完成落地。"""
    await asyncio.sleep(0.05)


@pytest.mark.asyncio
async def test_health_and_partitions(client):
    r = await client.get("/healthz")
    assert r.status_code == 200

    r = await client.get("/partitions")
    assert r.status_code == 200
    cards = r.json()
    assert len(cards) == 2
    assert all(len(c["partitions"]) == 3 for c in cards)
    assert cards[0]["partitions"][0]["status"] == "unknown"


@pytest.mark.asyncio
async def test_full_allocate_flow_with_all_reject_reasons(client):
    # 未探测直接申请 -> 拒绝
    r = await client.post(
        "/allocations",
        json={"pod_uid": "p1", "card_id": 0, "partition_id": 0},
    )
    assert r.status_code == 200
    body = r.json()
    assert body["granted"] is False
    assert body["reason"] == "partition_unknown"
    assert body["reason_message"]

    # 探测到进程 -> 繁忙拒绝
    r = await client.post(
        "/cards/0/probe",
        json={"mode": "has_process", "delay_seconds": 0},
    )
    assert r.status_code == 202
    assert len(r.json()["accepted"]) == 3
    await _settle()
    r = await client.post(
        "/allocations",
        json={"pod_uid": "p1", "card_id": 0, "partition_id": 0},
    )
    assert r.json()["reason"] == "partition_busy"

    # 探测失败 -> failed 拒绝
    r = await client.post(
        "/cards/0/partitions/1/probe",
        json={"mode": "fail"},
    )
    assert r.status_code == 202
    await _settle()
    r = await client.post(
        "/allocations",
        json={"pod_uid": "p1", "card_id": 0, "partition_id": 1},
    )
    assert r.json()["reason"] == "partition_failed"

    # 重新核对为无进程 -> free -> 分配成功，返回分区号
    r = await client.post(
        "/cards/0/partitions/1/probe",
        json={"mode": "no_process"},
    )
    gen_after_reprobe = r.json()["accepted"][0]["generation"]
    assert gen_after_reprobe == 3
    await _settle()
    r = await client.post(
        "/allocations",
        json={"pod_uid": "p1", "card_id": 0, "partition_id": 1},
    )
    body = r.json()
    assert body["granted"] is True
    assert body["partition_id"] == 1
    assert body["partition_ref"] == "gpu0-mig1"
    assert body["allocated_at"]

    # 重复申请同分区 / 同 Pod 再申请 -> 拒绝
    r = await client.post(
        "/allocations",
        json={"pod_uid": "p2", "card_id": 0, "partition_id": 1},
    )
    assert r.json()["reason"] == "partition_allocated"
    r = await client.post(
        "/allocations",
        json={"pod_uid": "p1", "card_id": 1, "partition_id": 0},
    )
    assert r.json()["reason"] == "pod_already_allocated"

    # 对已分配分区探测 -> 409
    r = await client.post(
        "/cards/0/partitions/1/probe",
        json={"mode": "no_process"},
    )
    assert r.status_code == 409

    # 资源不存在
    r = await client.post(
        "/allocations",
        json={"pod_uid": "p3", "card_id": 9, "partition_id": 0},
    )
    assert r.json()["reason"] == "card_not_found"
    r = await client.post(
        "/allocations",
        json={"pod_uid": "p3", "card_id": 0, "partition_id": 99},
    )
    assert r.json()["reason"] == "partition_not_found"

    # 查询分配
    r = await client.get("/allocations/p1")
    assert r.status_code == 200
    assert r.json()["pod_uid"] == "p1"
    r = await client.get("/allocations?active_only=true")
    assert len(r.json()) == 1

    # 释放后回到 unknown，需重新探测
    r = await client.delete("/allocations/p1")
    assert r.status_code == 200
    assert r.json()["partition_ref"] == "gpu0-mig1"
    r = await client.get("/partitions")
    assert r.json()[0]["partitions"][1]["status"] == "unknown"
    r = await client.delete("/allocations/p1")
    assert r.status_code == 404


@pytest.mark.asyncio
async def test_cross_card_accept_while_other_card_under_probe(client):
    # 卡 0 整卡延迟探测中
    r = await client.post(
        "/cards/0/probe",
        json={"mode": "no_process", "delay_seconds": 30},
    )
    assert r.status_code == 202
    # 卡 1 指定分区确认空闲并接单
    r = await client.post(
        "/cards/1/partitions/2/probe",
        json={"mode": "no_process"},
    )
    assert r.status_code == 202
    await _settle()
    r = await client.post(
        "/allocations",
        json={"pod_uid": "cross-1", "card_id": 1, "partition_id": 2},
    )
    assert r.json()["granted"] is True

    # 卡 0 仍在探测，不能派
    r = await client.post(
        "/allocations",
        json={"pod_uid": "cross-2", "card_id": 0, "partition_id": 0},
    )
    assert r.json()["reason"] == "partition_probing"


@pytest.mark.asyncio
async def test_late_probe_does_not_overwrite_newer_conclusion(client):
    # 旧探测：延迟 0.3s 的 fail
    r = await client.post(
        "/cards/0/partitions/0/probe",
        json={"mode": "fail", "delay_seconds": 0.3},
    )
    old_gen = r.json()["accepted"][0]["generation"]

    # 新探测：立即 no_process
    r = await client.post(
        "/cards/0/partitions/0/probe",
        json={"mode": "no_process", "delay_seconds": 0},
    )
    new_gen = r.json()["accepted"][0]["generation"]
    assert new_gen == old_gen + 1

    await asyncio.sleep(0.45)
    r = await client.get("/partitions")
    part = r.json()[0]["partitions"][0]
    assert part["status"] == "free", "迟到的 fail 结果不能盖掉较新的 free 结论"

    r = await client.get("/events?limit=50")
    types = [e["type"] for e in r.json()]
    assert "probe_stale" in types


@pytest.mark.asyncio
async def test_restart_recovery_over_http(api_settings):
    # 第一个实例：确认空闲并分配
    app1 = build_app(api_settings)
    transport1 = ASGITransport(app=app1)
    async with LifespanManager(app1):
        async with AsyncClient(transport=transport1, base_url="http://test") as ac:
            r = await ac.post(
                "/cards/1/partitions/0/probe",
                json={"mode": "no_process"},
            )
            assert r.status_code == 202
            await _settle()
            r = await ac.post(
                "/allocations",
                json={"pod_uid": "restart-pod", "card_id": 1, "partition_id": 0},
            )
            assert r.json()["granted"] is True

    # 重启：全新 app 实例复用同一个 SQLite 文件
    app2 = build_app(api_settings)
    transport2 = ASGITransport(app=app2)
    async with LifespanManager(app2):
        async with AsyncClient(transport=transport2, base_url="http://test") as ac:
            r = await ac.get("/partitions")
            cards = r.json()
            assert cards[1]["partitions"][0]["status"] == "allocated"
            assert cards[1]["partitions"][0]["allocated_to"] == "restart-pod"
            # 其它分区内存态丢失 -> unknown
            assert cards[0]["partitions"][0]["status"] == "unknown"

            # 找回的分配不能再派
            r = await ac.post(
                "/allocations",
                json={"pod_uid": "other", "card_id": 1, "partition_id": 0},
            )
            assert r.json()["reason"] == "partition_allocated"

            # 释放后重新探测可再分配
            r = await ac.delete("/allocations/restart-pod")
            assert r.status_code == 200
            r = await ac.post(
                "/cards/1/partitions/0/probe",
                json={"mode": "no_process"},
            )
            assert r.status_code == 202
            await _settle()
            r = await ac.post(
                "/allocations",
                json={"pod_uid": "new-pod", "card_id": 1, "partition_id": 0},
            )
            assert r.json()["granted"] is True


@pytest.mark.asyncio
async def test_admin_reset(client):
    await client.post(
        "/cards/0/partitions/0/probe",
        json={"mode": "no_process"},
    )
    await _settle()
    r = await client.post("/admin/reset")
    assert r.status_code == 200
    r = await client.get("/partitions")
    assert all(
        p["status"] == "unknown"
        for c in r.json()
        for p in c["partitions"]
    )
