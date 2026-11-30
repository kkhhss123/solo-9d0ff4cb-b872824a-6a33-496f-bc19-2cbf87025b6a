"""Pydantic request/response models and address validation."""

from __future__ import annotations

from typing import Literal
from urllib.parse import urlsplit, urlunsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def normalize_address(value: str) -> str:
    """Normalize an endpoint address used as an HTTP base URL.

    The drill uses full base URLs as EndpointSlice "addresses" so that the
    forwarder can call the sample backends directly.  Normalizing here makes
    ``http://host:9000`` and ``http://host:9000/`` dedupe to one address.
    """

    address = value.strip()
    if not address:
        raise ValueError("address must not be empty")
    parts = urlsplit(address)
    if parts.scheme.lower() not in {"http", "https"}:
        raise ValueError("address must use http or https")
    if not parts.netloc:
        raise ValueError("address must include a host")
    if parts.query or parts.fragment:
        raise ValueError("address must not include a query or fragment")
    try:
        parts.port  # noqa: B018 - accessing validates the port
    except ValueError as exc:
        raise ValueError("address has an invalid port") from exc
    path = parts.path.rstrip("/")
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), path, "", ""))


class EndpointIn(BaseModel):
    address: str = Field(
        ...,
        description="后端基础 URL，例如 http://backend-a:9000（演练中用 URL 代替 IP）",
        examples=["http://backend-a:9000"],
    )
    ready: bool = Field(True, description="该分片是否把此地址标为就绪")
    pod_uid: str | None = Field(
        None,
        min_length=1,
        max_length=128,
        description="可选：该地址对应的 Pod UID（对照后端上报的 backend_id）",
        examples=["a"],
    )

    @field_validator("address")
    @classmethod
    def _check_address(cls, value: str) -> str:
        return normalize_address(value)

    @field_validator("pod_uid")
    @classmethod
    def _strip_pod_uid(cls, value: str | None) -> str | None:
        if value is None:
            return None
        uid = value.strip()
        if not uid:
            raise ValueError("pod_uid must not be empty when provided")
        return uid


class SliceIn(BaseModel):
    name: str = Field(..., min_length=1, max_length=253, description="EndpointSlice 名称")
    endpoints: list[EndpointIn] = Field(
        default_factory=list,
        description="分片内的地址；同一分片内地址不可重复",
    )

    @field_validator("name")
    @classmethod
    def _strip_name(cls, value: str) -> str:
        name = value.strip()
        if not name:
            raise ValueError("slice name must not be empty")
        return name

    @model_validator(mode="after")
    def _unique_addresses(self) -> SliceIn:
        addresses = [ep.address for ep in self.endpoints]
        if len(addresses) != len(set(addresses)):
            raise ValueError("a slice must not list the same address twice")
        return self


class SliceEventIn(BaseModel):
    """分片事件：``upsert`` 整体替换同名分片，``delete`` 删除分片。"""

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "kind": "upsert",
                    "slice_name": "demo-slice-a",
                    "endpoints": [
                        {"address": "http://backend-a:9000", "ready": True},
                        {"address": "http://backend-b:9000", "ready": True},
                    ],
                },
                {"kind": "delete", "slice_name": "demo-slice-b", "endpoints": []},
            ]
        }
    )

    kind: Literal["upsert", "delete"] = Field(..., description="upsert 或 delete")
    slice_name: str = Field(..., min_length=1, max_length=253, description="分片名称")
    endpoints: list[EndpointIn] = Field(
        default_factory=list,
        description="upsert 必填（可为空列表）；delete 必须为空",
    )

    @field_validator("slice_name")
    @classmethod
    def _strip_name(cls, value: str) -> str:
        name = value.strip()
        if not name:
            raise ValueError("slice name must not be empty")
        return name

    @field_validator("endpoints")
    @classmethod
    def _unique_addresses(cls, value: list[EndpointIn]) -> list[EndpointIn]:
        addresses = [ep.address for ep in value]
        if len(addresses) != len(set(addresses)):
            raise ValueError("a slice must not list the same address twice")
        return value

    @model_validator(mode="after")
    def _delete_has_no_endpoints(self) -> SliceEventIn:
        if self.kind == "delete" and self.endpoints:
            raise ValueError("delete events must not carry endpoints")
        return self


class EventsRequest(BaseModel):
    events: list[SliceEventIn] = Field(
        ..., min_length=1, max_length=1000, description="按顺序应用的事件批次"
    )

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "summary": "迁片：A 短暂同时出现在两片",
                    "value": {
                        "events": [
                            {
                                "kind": "upsert",
                                "slice_name": "demo-slice-a",
                                "endpoints": [
                                    {"address": "http://backend-a:9000", "ready": True},
                                    {"address": "http://backend-b:9000", "ready": True},
                                ],
                            },
                            {
                                "kind": "upsert",
                                "slice_name": "demo-slice-b",
                                "endpoints": [{"address": "http://backend-a:9000", "ready": True}],
                            },
                        ]
                    },
                },
                {
                    "summary": "删除一个分片",
                    "value": {"events": [{"kind": "delete", "slice_name": "demo-slice-b"}]},
                },
            ]
        }
    )


class StartSubscriptionResponse(BaseModel):
    session_id: str
    status: Literal["active"] = "active"
    generation: int


class EventsResponse(BaseModel):
    session_id: str
    applied: int
    generation: int
    ready_addresses: list[str]


class DisconnectResponse(BaseModel):
    session_id: str
    status: Literal["disconnected"] = "disconnected"
    generation: int


class ResyncStartRequest(BaseModel):
    total_batches: int = Field(
        ...,
        ge=1,
        le=100,
        description="将分几批提交全量清单；全部到齐前转发继续使用旧表",
    )
    note: str | None = Field(None, max_length=200, description="可选备注，仅用于状态展示")

    model_config = ConfigDict(
        json_schema_extra={"example": {"total_batches": 2, "note": "断线后全量重列"}}
    )


class ResyncStartResponse(BaseModel):
    resync_id: str
    total_batches: int
    received_batches: int
    generation: int


class BatchRequest(BaseModel):
    batch_index: int = Field(..., ge=0, description="本批次序号，0 起始，可乱序提交")
    slices: list[SliceIn] = Field(
        default_factory=list,
        max_length=1000,
        description="本批次携带的完整分片文档，可为空（空批次允许）",
    )

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "summary": "第 0 批",
                    "value": {
                        "batch_index": 0,
                        "slices": [
                            {
                                "name": "demo-slice-a",
                                "endpoints": [
                                    {"address": "http://backend-a:9000", "ready": True},
                                    {"address": "http://backend-b:9000", "ready": True},
                                ],
                            }
                        ],
                    },
                },
                {"summary": "空批次（收尾）", "value": {"batch_index": 1, "slices": []}},
            ]
        }
    )

    @model_validator(mode="after")
    def _unique_slice_names(self) -> BatchRequest:
        names = [sl.name for sl in self.slices]
        if len(names) != len(set(names)):
            raise ValueError("a batch must not contain duplicate slice names")
        return self


class BatchResponse(BaseModel):
    resync_id: str
    received_batches: int
    total_batches: int
    missing_batches: list[int]
    complete: bool
    generation: int
    ready_addresses: list[str]


class AbortResyncResponse(BaseModel):
    resync_id: str
    status: Literal["aborted"] = "aborted"
    generation: int


class EndpointView(BaseModel):
    address: str
    ready: bool
    pod_uid: str | None = None


class SliceView(BaseModel):
    name: str
    endpoints: list[EndpointView]


class SubscriptionView(BaseModel):
    session_id: str
    status: Literal["active", "disconnected"]
    started_at: str
    disconnected_at: str | None = None
    events_applied: int


class PendingResyncView(BaseModel):
    resync_id: str
    total_batches: int
    received_batches: list[int]
    missing_batches: list[int]
    staged_slices: int
    started_at: str
    note: str | None = None


class RecentEventView(BaseModel):
    seq: int
    at: str
    kind: str
    detail: str
    generation: int


class StatusResponse(BaseModel):
    generation: int
    ready_addresses: list[str]
    address_sources: dict[str, list[str]]
    slices: list[SliceView]
    active_subscription: SubscriptionView | None
    pending_resync: PendingResyncView | None
    counters: dict[str, int]
    selections: dict[str, int]
    round_robin_cursor: int
    recent_events: list[RecentEventView]


class ResetResponse(BaseModel):
    generation: int
    ready_addresses: list[str]


# --------------------------------------------------------------------- verify

VerifyOutcome = Literal[
    "match",
    "mismatch",
    "stale",
    "not_ready",
    "uid_missing",
    "uid_conflict",
    "probe_failed",
]

VerifyStaleReason = Literal["not_ready", "uid_missing", "uid_conflict", "uid_changed"]


class VerifyRegistrationView(BaseModel):
    """One ready slice's registered pod uid for the checked address."""

    slice: str
    pod_uid: str | None


class VerifyResponse(BaseModel):
    address: str
    outcome: VerifyOutcome = Field(
        ...,
        description=(
            "match=登记 UID 与后端 backend_id 一致；mismatch=不一致；"
            "stale=探测期间该地址一度失去核验资格或 UID 变过（即使已恢复）；"
            "not_ready=当前生效分片里没有该地址的就绪记录；"
            "uid_missing=有就绪分片没填 pod_uid；uid_conflict=各就绪分片填了不同 UID；"
            "probe_failed=对后端的 GET 探测失败"
        ),
    )
    expected_uid: str | None = Field(None, description="分片登记推导出的预期身份（探测前快照）")
    actual_uid: str | None = Field(None, description="样例后端回包里的 backend_id（探测成功时）")
    backend: str | None = Field(None, description="样例后端回包里的 backend 名称（探测成功时）")
    registrations: list[VerifyRegistrationView] = Field(
        default_factory=list,
        description="探测时各就绪分片对该地址的登记值（按分片名排序）",
    )
    probe_error: str | None = Field(None, description="探测失败原因（outcome=probe_failed 时）")
    probe_duration_ms: float | None = Field(None, description="探测耗时（毫秒）")
    stale_reason: VerifyStaleReason | None = Field(
        None, description="探测期间登记被破坏的方式（outcome=stale 或探测期间曾失格时）"
    )
    stale_detail: str | None = Field(None, description="失格发生的代际与细节")
    generation_start: int = Field(..., description="开始核验时的分片表代际")
    generation_end: int = Field(..., description="给出结论时的分片表代际")


class ResetRequest(BaseModel):
    slices: list[SliceIn] | None = Field(
        None,
        description="可选：重置后直接载入的分片集合；省略则清空为无就绪地址",
    )
