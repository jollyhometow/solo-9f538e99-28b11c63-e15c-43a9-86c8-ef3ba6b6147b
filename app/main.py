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
    AlertRegisterRequest,
    CardInfo,
    EventRecord,
    ProbeAccepted,
    ProbeRequest,
    ReleaseRequest,
    ReleaseResponse,
    ResetResponse,
)
from .scheduler import (
    AlertCardConflict,
    PartitionAllocatedError,
    ResourceNotFound,
    Scheduler,
)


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
        version="1.1.0",
        description=(
            "模拟 GPU 设备插件重启后的 MIG 分区回收与再分配，以及 GPU 故障时的"
            "告警名单冻结与回查。\n\n"
            "- 分配记录持久化在 SQLite，重启后自动找回；探测结论为内存态。\n"
            "- 可按分区发起探测，模拟无进程 / 有进程 / 探测失败 / 延迟回报。\n"
            "- 已分配、仍有进程、探测中、探测失败、未确认空闲的分区一律拒绝派出。\n"
            "- 迟到探测结果按代号（generation）丢弃，不盖写新结论或已成功的分配。\n"
            "- `POST /alerts` 填告警号 + 卡号登记故障，事务内冻结该卡当时的活跃分配"
            "名单（Pod UID + MIG 分区号）；`GET /alerts/{alert_no}` 按号回查并标注"
            "哪些原分配已结束、同一 Pod 重领原分区算新分配；同号同卡重报沿用原名单、"
            "同号换卡拒绝、同归属连报共享一份名单；重置或重启后仍可查。"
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

    # ------------------------------------------------------------------ #
    # GPU 故障告警：登记（告警号 + 卡号）-> 冻结该卡活跃分配名单 -> 按号回查
    # ------------------------------------------------------------------ #
    def _alert_http_error(exc: Exception) -> HTTPException:
        if isinstance(exc, AlertCardConflict):
            return HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        if isinstance(exc, ResourceNotFound):
            return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        if isinstance(exc, ValueError):
            return HTTPException(status_code=422, detail=str(exc))
        return HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc))

    @app.post(
        "/alerts",
        tags=["GPU 告警"],
        summary="登记 GPU 故障告警：填告警号和卡号，冻结该卡当前活跃分配名单",
        responses={
            200: {"description": "登记成功（或原号同卡重报幂等返回原名单）"},
            404: {"description": "卡号不存在"},
            409: {"description": "同一告警号已登记到另一张卡（换卡拒绝）"},
            422: {"description": "告警号 / 卡号缺失或非法"},
        },
    )
    async def register_alert(
        body: AlertRegisterRequest,
        s: Scheduler = Depends(get_scheduler),
    ):
        """
        值班员在 GPU 报故障时登记告警，服务端在**同一个已提交状态**上固定该卡
        当时的活跃分配名单（Pod UID + MIG 分区号），整份名单一次性落库。

        - 同一告警号 + 同一卡号重复上报：幂等，沿用首次登记的原名单（`replayed=true`）。
        - 同一告警号换卡号：409 拒绝，原登记不变。
        - 不同告警号但该卡归属（活跃分配台账行集合）未变：只新增告警记录，
          名单快照共享同一份（`snapshot_reused=true`、`snapshot_shared=true`）。
        - 登记与分配 / 释放 / 重置串行化，快照取自同一事务；写入失败整体回滚。
        """
        if body.card_id is None:
            raise HTTPException(
                status_code=422,
                detail="card_id 不能为空",
            )
        try:
            return await s.register_alert(body.alert_no or "", body.card_id)
        except (AlertCardConflict, ResourceNotFound, ValueError) as exc:
            raise _alert_http_error(exc) from exc

    @app.get(
        "/alerts",
        tags=["GPU 告警"],
        summary="列出全部故障告警及其冻结名单回查视图",
    )
    async def list_alerts(
        s: Scheduler = Depends(get_scheduler),
    ):
        return await s.list_alerts()

    @app.get(
        "/alerts/{alert_no}",
        tags=["GPU 告警"],
        summary="按告警号回查：标出哪些原分配已结束、哪些仍占原分区",
        responses={404: {"description": "告警号不存在"}},
    )
    async def get_alert(
        alert_no: str,
        s: Scheduler = Depends(get_scheduler),
    ):
        """
        名单内容永远来自登记时冻结的快照，**不扫描告警之后的调度历史**。
        每条原分配按其冻结的台账行 id 标注：

        - `status=active` / `still_occupying=true`：原分配仍未释放，Pod 仍占原分区；
        - `status=ended`：原分配已结束（`end_reason=released` 为释放，
          `ledger_cleared` 为演练重置清空台账）；
        - 同一 Pod 释放后重新领到同一分区算**新分配**：旧条目仍为 `ended`，
          若当前分区活跃分配仍是同一 Pod，则 `same_pod_reassigned=true`，
          并在 `current_allocation` 给出新分配身份。

        告警与名单持久化在 SQLite 卷中，服务重启或 `POST /admin/reset` 后仍可查。
        """
        view = await s.get_alert(alert_no)
        if view is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"告警号 {alert_no} 不存在",
            )
        return view

    @app.post(
        "/cards/{card_id}/alerts",
        tags=["GPU 告警"],
        summary="登记故障告警的卡号路径兼容入口（卡号取自路径）",
        responses={
            200: {"description": "登记成功或原号同卡重报"},
            404: {"description": "卡号不存在"},
            409: {"description": "告警号已登记到其他卡，或路径卡号与请求体不一致"},
        },
    )
    async def register_alert_on_card_path(
        card_id: int,
        body: AlertRegisterRequest,
        s: Scheduler = Depends(get_scheduler),
    ):
        """卡号在路径上的等价入口；请求体里若带 card_id 必须与路径一致。"""
        if body.card_id is not None and body.card_id != card_id:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"路径卡号 {card_id} 与请求体卡号 {body.card_id} 不一致",
            )
        try:
            return await s.register_alert(body.alert_no or "", card_id)
        except (AlertCardConflict, ResourceNotFound, ValueError) as exc:
            raise _alert_http_error(exc) from exc

    # 资源命名兼容别名：/gpu-alerts 与 /alerts 指向同一组处理函数。
    for alias_path in ("/gpu-alerts",):
        app.add_api_route(
            alias_path,
            register_alert,
            methods=["POST"],
            tags=["GPU 告警"],
            summary="登记 GPU 故障告警（/alerts 的兼容别名）",
        )
        app.add_api_route(
            alias_path,
            list_alerts,
            methods=["GET"],
            tags=["GPU 告警"],
            summary="列出全部故障告警（/alerts 的兼容别名）",
        )
        app.add_api_route(
            f"{alias_path}/{{alert_no}}",
            get_alert,
            methods=["GET"],
            tags=["GPU 告警"],
            summary="按告警号回查（/alerts/{alert_no} 的兼容别名）",
        )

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
