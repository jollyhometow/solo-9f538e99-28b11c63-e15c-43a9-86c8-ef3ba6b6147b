"""API 数据模型与枚举。"""

from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, Field, model_validator


class ProbeMode(str, Enum):
    """探测模拟模式。"""

    NO_PROCESS = "no_process"      # 探测成功且无进程 -> 确认空闲
    HAS_PROCESS = "has_process"    # 探测到存活进程 -> 仍被占用
    FAIL = "fail"                  # 探测失败 -> 空闲未确认


class ProbeState(str, Enum):
    """分区探测状态机（仅存内存，重启后回到 UNKNOWN）。"""

    UNKNOWN = "unknown"
    PROBING = "probing"
    FREE = "free"
    BUSY = "busy"
    FAILED = "failed"


class RejectReason(str, Enum):
    """分配拒绝原因码。"""

    CARD_NOT_FOUND = "card_not_found"
    PARTITION_NOT_FOUND = "partition_not_found"
    PARTITION_ALLOCATED = "partition_allocated"
    PARTITION_BUSY = "partition_busy"
    PARTITION_PROBING = "partition_probing"
    PARTITION_FAILED = "partition_failed"
    PARTITION_UNKNOWN = "partition_unknown"
    POD_ALREADY_ALLOCATED = "pod_already_allocated"


REJECT_MESSAGES: dict[RejectReason, str] = {
    RejectReason.CARD_NOT_FOUND: "卡号不存在",
    RejectReason.PARTITION_NOT_FOUND: "分区号不存在",
    RejectReason.PARTITION_ALLOCATED: "分区已有分配，不能重复派出",
    RejectReason.PARTITION_BUSY: "分区上仍有进程占用，不能派出",
    RejectReason.PARTITION_PROBING: "分区正在探测中，结论尚未确认",
    RejectReason.PARTITION_FAILED: "探测失败，空闲状态未确认，不能派出",
    RejectReason.PARTITION_UNKNOWN: "分区尚未确认空闲，先发起探测",
    RejectReason.POD_ALREADY_ALLOCATED: "该 Pod 已持有一个分区，不能重复申请",
}


class ProbeRequest(BaseModel):
    mode: ProbeMode = Field(
        ..., description="探测模拟模式：no_process / has_process / fail"
    )
    delay_seconds: float = Field(
        0.0, ge=0.0, le=3600.0, description="回报延迟秒数，模拟迟到的探测结果"
    )
    partition_ids: list[int] | None = Field(
        default=None,
        description="要探测的分区号列表；留空表示整卡所有分区",
    )


class AllocateRequest(BaseModel):
    pod_uid: str = Field(..., min_length=1, description="申请分区的 Pod UID")
    card_id: int = Field(..., ge=0, description="GPU 卡号，从 0 开始")
    partition_id: int = Field(..., ge=0, description="MIG 分区号，从 0 开始")


class ReleaseRequest(BaseModel):
    pod_uid: str = Field(..., min_length=1, description="要释放分区的 Pod UID")


class PartitionInfo(BaseModel):
    card_id: int
    partition_id: int
    partition_ref: str = Field(..., description="分区引用，例如 gpu0-mig1")
    status: str = Field(
        ..., description="可分配状态：allocated/free/probing/busy/failed/unknown"
    )
    probe_state: ProbeState
    generation: int = Field(..., description="探测代号，每次重新探测递增")
    allocated_to: str | None = Field(None, description="当前占用该分区的 Pod UID")
    detail: str
    probed_at: str | None = None


class CardInfo(BaseModel):
    card_id: int
    partition_count: int
    partitions: list[PartitionInfo]


class ProbeTarget(BaseModel):
    partition_ref: str
    card_id: int
    partition_id: int
    mode: ProbeMode
    delay_seconds: float
    generation: int
    state: ProbeState


class ProbeAccepted(BaseModel):
    accepted: list[ProbeTarget]


class AllocationResponse(BaseModel):
    granted: bool
    pod_uid: str
    card_id: int | None = None
    partition_id: int | None = None
    partition_ref: str | None = None
    allocated_at: str | None = None
    reason: RejectReason | None = None
    reason_message: str | None = None


class AllocationRecord(BaseModel):
    card_id: int
    partition_id: int
    partition_ref: str
    pod_uid: str
    allocated_at: str


class ReleaseResponse(BaseModel):
    released: bool
    pod_uid: str
    partition_ref: str | None = None
    released_at: str


class EventRecord(BaseModel):
    seq: int
    ts: str
    type: str
    card_id: int | None = None
    partition_id: int | None = None
    partition_ref: str | None = None
    pod_uid: str | None = None
    alert_no: str | None = Field(None, description="关联的 GPU 故障告警号（告警事件）")
    generation: int | None = None
    detail: str | None = None


class ResetResponse(BaseModel):
    reset: bool
    cards: int
    partitions_per_card: int


# --------------------------------------------------------------------------- #
# GPU 故障告警登记与名单回查
# --------------------------------------------------------------------------- #
class AlertItemStatus(str, Enum):
    """快照中某一条“原始分配”在回查时刻的归属状态。

    状态针对的是**登记时冻结的那条分配记录**（allocations.id），
    而不是 Pod + 分区的当前组合：同一 Pod 释放后重新领到原分区，
    会生成新的分配记录，原条目仍标记为 ended。
    """

    ACTIVE = "active"  # 冻结的那条分配仍未释放，Pod 仍占着原分区
    ENDED = "ended"    # 冻结的那条分配已结束（释放，或重置清空了台账）


class AlertRegisterRequest(BaseModel):
    """告警登记请求：告警号 + 卡号。

    告警号是业务主键：同一告警号重复登记到同一张卡时幂等沿用原名单；
    同一告警号登记到另一张卡会被拒绝（409）。

    为兼容不同调用方的字段命名，除标准的 ``alert_no`` 外还接受
    ``alert_id`` / ``alert_number`` / ``alarm_no`` / ``alarm_id`` 别名。
    """

    alert_no: str | None = Field(
        default=None, min_length=1, description="告警号（业务唯一键），例如 ALM-20261204-001"
    )
    card_id: int | None = Field(
        default=None, ge=0, description="故障 GPU 卡号，从 0 开始；POST /alerts 必填"
    )

    # 兼容别名（标准字段 alert_no 优先）
    alert: str | None = Field(default=None, min_length=1, exclude=True)
    alert_id: str | None = Field(default=None, min_length=1, exclude=True)
    alert_number: str | None = Field(default=None, min_length=1, exclude=True)
    alarm_no: str | None = Field(default=None, min_length=1, exclude=True)
    alarm_id: str | None = Field(default=None, min_length=1, exclude=True)

    @model_validator(mode="after")
    def _resolve_alert_no(self) -> "AlertRegisterRequest":
        raw = (
            self.alert_no
            or self.alert
            or self.alert_id
            or self.alert_number
            or self.alarm_no
            or self.alarm_id
        )
        if raw is None or not str(raw).strip():
            raise ValueError("告警号不能为空（alert_no）")
        self.alert_no = str(raw).strip()
        return self


class AlertCurrentAllocation(BaseModel):
    """回查时该快照条目对应分区上的当前活跃分配（按分区点查，不扫描历史）。"""

    allocation_id: int
    pod_uid: str
    card_id: int
    partition_id: int
    partition_ref: str
    allocated_at: str


class AlertRosterItem(BaseModel):
    """告警名单中的一条：登记瞬间该卡上的一条活跃分配（Pod UID + MIG 分区号）。"""

    pod_uid: str = Field(..., description="训练 Pod UID")
    card_id: int
    partition_id: int = Field(..., description="MIG 分区号，从 0 开始")
    partition_ref: str = Field(..., description="分区引用，例如 gpu0-mig1")
    allocation_id: int | None = Field(
        None, description="冻结时对应的 allocations 台账行 id（分配发生次序的唯一身份）"
    )
    allocated_at: str = Field(..., description="该条分配的入账时间（冻结值）")
    status: AlertItemStatus = Field(
        ..., description="原分配当前状态：active=仍占原分区；ended=原分配已结束"
    )
    ended_at: str | None = Field(None, description="原分配释放时间；重置清空台账时为空")
    end_reason: str | None = Field(
        None, description="结束原因：released=已释放；ledger_cleared=重置清空了分配台账"
    )
    still_occupying: bool = Field(..., description="原分配是否仍有效（等价于 status=active）")
    same_pod_reassigned: bool = Field(
        False,
        description="原分配结束后，同一 Pod 是否又作为一条新分配领到同一分区",
    )
    current_allocation: AlertCurrentAllocation | None = Field(
        None, description="该分区当前的活跃分配（点查）；无则为 null"
    )


class AlertDetail(BaseModel):
    """按告警号回查的完整结果：冻结名单 + 每条原分配的结束标注。"""

    alert_no: str
    card_id: int
    registered_at: str = Field(..., description="告警首次登记时间")
    snapshot_id: int = Field(..., description="名单快照 id；同归属的连报告警共享同一份")
    snapshot_shared: bool = Field(
        False, description="该名单快照是否被多条告警记录共享（卡归属未变时只存一份）"
    )
    roster: list[AlertRosterItem] = Field(
        ..., description="登记时刻冻结的活跃分配名单（不受之后调度变化影响）"
    )
    roster_count: int
    active_count: int = Field(..., description="原分配仍活跃（仍占原分区）的条数")
    ended_count: int = Field(..., description="原分配已结束的条数")

    # —— 登记响应附带的过程标记；GET 回查时为默认值 —— #
    created: bool = Field(False, description="本次 POST 是否新建了告警记录")
    replayed: bool = Field(
        False, description="是否为原号同卡重报（幂等返回首次登记的原名单）"
    )
    snapshot_reused: bool = Field(
        False, description="本次登记是否复用了已有名单快照（同归属连报 / 原号重报）"
    )

