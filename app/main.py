"""FastAPI 入口：双 GPU MIG 分区调度演练。

交互式文档：启动后访问 ``/docs``。
"""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Query, status

from .config import Settings
from .database import Database
from .models import (
    AllocationRecord,
    AllocationResponse,
    AllocateRequest,
    CardInfo,
    EventRecord,
    ProbeAccepted,
    ProbeRequest,
    ReleaseRequest,
    ReleaseResponse,
    ResetResponse,
)
from .scheduler import PartitionAllocatedError, ResourceNotFound, Scheduler


def build_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    db = Database(settings.db_path)
    scheduler = Scheduler(
        db,
        cards=settings.cards,
        partitions_per_card=settings.partitions_per_card,
        event_history=settings.event_history,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await scheduler.start()
        try:
            yield
        finally:
            await scheduler.shutdown()

    app = FastAPI(
        title="双 GPU MIG 分区调度演练",
        version="1.0.0",
        description=(
            "模拟 GPU 设备插件重启后的 MIG 分区回收与再分配。\n\n"
            "- 分配记录持久化在 SQLite，重启后自动找回；探测结论为内存态。\n"
            "- 可按分区发起探测，模拟无进程 / 有进程 / 探测失败 / 延迟回报。\n"
            "- 已分配、仍有进程、探测中、探测失败、未确认空闲的分区一律拒绝派出。\n"
            "- 迟到探测结果按代号（generation）丢弃，不盖写新结论或已成功的分配。"
        ),
        lifespan=lifespan,
    )

    def get_scheduler() -> Scheduler:
        return scheduler

    @app.get("/", include_in_schema=False)
    async def root() -> dict:
        return {
            "service": "mig-scheduler-demo",
            "docs": "/docs",
            "cards": settings.cards,
            "partitions_per_card": settings.partitions_per_card,
        }

    @app.get("/healthz", tags=["系统"], summary="健康检查")
    async def healthz() -> dict:
        return {"status": "ok"}

    @app.get(
        "/partitions",
        tags=["分区状态"],
        response_model=list[CardInfo],
        summary="查询各分区可分配状态",
    )
    async def list_partitions(s: Scheduler = Depends(get_scheduler)):
        """返回每张卡上每个分区的状态：allocated/free/probing/busy/failed/unknown。"""
        return await s.list_cards()

    @app.post(
        "/cards/{card_id}/probe",
        tags=["探测"],
        response_model=ProbeAccepted,
        status_code=status.HTTP_202_ACCEPTED,
        summary="对一张卡的指定分区（或整卡）发起探测",
    )
    async def probe_card(
        card_id: int,
        body: ProbeRequest,
        s: Scheduler = Depends(get_scheduler),
    ):
        """
        - partition_ids 留空 = 整卡所有分区；也可只探测指定分区。
        - delay_seconds > 0 时模拟迟到回报，先返回 generation，结果稍后落地。
        - 对已分配分区发起探测会被拒绝（409）。
        """
        try:
            accepted = await s.request_probe(
                card_id, body.partition_ids, body.mode, body.delay_seconds
            )
        except ResourceNotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except PartitionAllocatedError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"accepted": accepted}

    @app.post(
        "/cards/{card_id}/partitions/{partition_id}/probe",
        tags=["探测"],
        response_model=ProbeAccepted,
        status_code=status.HTTP_202_ACCEPTED,
        summary="对单个分区发起探测",
    )
    async def probe_partition(
        card_id: int,
        partition_id: int,
        body: ProbeRequest,
        s: Scheduler = Depends(get_scheduler),
    ):
        """单分区便捷入口；请求体中的 partition_ids 会被忽略。"""
        try:
            accepted = await s.request_probe(
                card_id, [partition_id], body.mode, body.delay_seconds
            )
        except ResourceNotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except PartitionAllocatedError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"accepted": accepted}

    @app.post(
        "/allocations",
        tags=["分配"],
        response_model=AllocationResponse,
        summary="按 Pod UID + 卡号 + 分区号申请分区",
    )
    async def allocate(
        body: AllocateRequest,
        s: Scheduler = Depends(get_scheduler),
    ):
        """成功返回分区号；被拒绝时 granted=false 并带 reason 拒绝原因码。"""
        return await s.allocate(body.pod_uid, body.card_id, body.partition_id)

    @app.delete(
        "/allocations/{pod_uid}",
        tags=["分配"],
        response_model=ReleaseResponse,
        summary="按 Pod UID 释放分区",
    )
    async def release(
        pod_uid: str,
        s: Scheduler = Depends(get_scheduler),
    ):
        """释放后分区回到 unknown，需重新探测确认空闲才能再分配。"""
        try:
            return await s.release(pod_uid)
        except ResourceNotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get(
        "/allocations",
        tags=["分配"],
        response_model=list[dict],
        summary="查询分配记录（默认只看活跃分配）",
    )
    async def list_allocations(
        active_only: bool = Query(default=True, description="true=仅活跃，false=含历史"),
        s: Scheduler = Depends(get_scheduler),
    ):
        return await s.list_allocations(active_only)

    @app.get(
        "/allocations/{pod_uid}",
        tags=["分配"],
        response_model=AllocationRecord,
        summary="查询某个 Pod 的活跃分配",
    )
    async def get_allocation(
        pod_uid: str,
        s: Scheduler = Depends(get_scheduler),
    ):
        record = await s.get_active_allocation(pod_uid)
        if record is None:
            raise HTTPException(status_code=404, detail=f"Pod {pod_uid} 没有活跃分配")
        return record

    @app.get(
        "/events",
        tags=["事件"],
        response_model=list[EventRecord],
        summary="查看演练事件流（探测受理/结论/丢弃、分配、释放等）",
    )
    async def list_events(
        limit: int = Query(default=100, ge=1, le=1000),
        s: Scheduler = Depends(get_scheduler),
    ):
        return s.list_events(limit)

    @app.post(
        "/admin/reset",
        tags=["管理"],
        response_model=ResetResponse,
        summary="重置演练环境（清空分配历史，取消在途探测）",
    )
    async def reset(s: Scheduler = Depends(get_scheduler)):
        await s.reset()
        return {
            "reset": True,
            "cards": settings.cards,
            "partitions_per_card": settings.partitions_per_card,
        }

    return app


app = build_app()
