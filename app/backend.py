"""Two sample backends used as forwarding targets."""

from __future__ import annotations

import os
import socket
import time
import uuid

from fastapi import FastAPI, Query, Request

app = FastAPI(
    title="Sample backend",
    description=(
        "样例后端：/ 返回自身身份，供转发演练观察命中了哪一台。"
        "支持 BACKEND_DELAY_MS 环境变量和 ?delay_ms= 查询参数延迟回包，"
        "用于演示探测在途期间的分片更新。"
    ),
)

BACKEND_NAME = os.environ.get("BACKEND_NAME", socket.gethostname())
BACKEND_ID = os.environ.get("BACKEND_ID", BACKEND_NAME)
BACKEND_COLOR = os.environ.get("BACKEND_COLOR", "blue")
BACKEND_DELAY_MS = int(os.environ.get("BACKEND_DELAY_MS", "0"))


@app.get("/", summary="后端身份")
def identity(
    request: Request,
    delay_ms: int = Query(
        0,
        ge=0,
        le=60_000,
        description="回包前额外延迟（毫秒）；与环境变量 BACKEND_DELAY_MS 取较大者",
    ),
) -> dict:
    effective_delay_ms = max(BACKEND_DELAY_MS, delay_ms)
    if effective_delay_ms:
        time.sleep(effective_delay_ms / 1000)
    return {
        "backend": BACKEND_NAME,
        "backend_id": BACKEND_ID,
        "color": BACKEND_COLOR,
        "served_at": uuid.uuid4().hex,
        "delay_ms": effective_delay_ms,
        "client": request.client.host if request.client else None,
    }


@app.get("/healthz", summary="健康检查")
def healthz() -> dict:
    return {"status": "ok", "backend": BACKEND_NAME}
