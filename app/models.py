"""API 数据模型与枚举。"""

from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, Field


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
    generation: int | None = None
    detail: str | None = None


class ResetResponse(BaseModel):
    reset: bool
    cards: int
    partitions_per_card: int
