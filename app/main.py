"""FastAPI 入口：迁移页 + API。"""
from __future__ import annotations

import threading
from pathlib import Path

import redis
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from .db import bench_client, init_clients, new_client, old_client, ping_safe
from .migration import MigrationConflict, MigrationEngine
from . import revocation
from .sessions import SessionInvalid, SessionService

STATIC_DIR = Path(__file__).parent / "static"

app = FastAPI(title="Redis 会话迁移台", docs_url=None, redoc_url=None, openapi_url=None)

engine: MigrationEngine
sessions: SessionService
# 串行化字节对比：run_benchmark 会 flushdb 独立对比库，不能两个测量交错。
_bench_lock = threading.Lock()


@app.on_event("startup")
def _startup() -> None:
    init_clients()
    global engine, sessions
    engine = MigrationEngine()
    sessions = SessionService(fallback_enabled=engine.fallback_enabled)


# ---------------- 页面 ----------------
@app.get("/", include_in_schema=False)
def index():
    return FileResponse(STATIC_DIR / "index.html")


# ---------------- 健康/状态 ----------------
@app.get("/api/health")
def health():
    return {
        "new_reachable": ping_safe(new_client()),
        "old_reachable": ping_safe(old_client()),
    }


# ---------------- 会话 ----------------
@app.get("/api/sessions")
def list_sessions():
    return {"sessions": sessions.list_sessions()}


@app.get("/api/sessions/{sid}")
def get_session(sid: str):
    view = sessions.lookup(sid)
    view["fallback_enabled"] = engine.fallback_enabled()
    return view


class RenewBody(BaseModel):
    extend_seconds: int = Field(default=1800, ge=1, le=30 * 24 * 3600)


@app.post("/api/sessions/{sid}/renew")
def renew_session(sid: str, body: RenewBody):
    try:
        return sessions.renew(sid, body.extend_seconds)
    except SessionInvalid as exc:
        raise HTTPException(status_code=409,
                            detail={"msg": "会话无效，不能续期", "view": exc.view})
    except redis.RedisError as exc:
        raise HTTPException(status_code=503, detail=f"redis: {exc!r}")


@app.post("/api/sessions/{sid}/revoke")
def revoke_session(sid: str):
    try:
        return sessions.revoke(sid)
    except SessionInvalid as exc:
        raise HTTPException(status_code=409,
                            detail={"msg": "会话无效，不能注销", "view": exc.view})
    except redis.RedisError as exc:
        raise HTTPException(status_code=503, detail=f"redis: {exc!r}")


# ---------------- 注销标记存储 / 字节对比 ----------------
@app.get("/api/revocation/stats")
def revocation_stats():
    try:
        return revocation.live_storage_stats(new_client())
    except redis.RedisError as exc:
        raise HTTPException(status_code=503, detail=f"redis: {exc!r}")


class BenchmarkBody(BaseModel):
    total: int = Field(default=240, ge=2, le=5000)
    permanent: int = Field(default=48, ge=0, le=5000)
    timed_ttl_seconds: int = Field(default=7200, ge=1, le=30 * 24 * 3600)


def _run_benchmark(total: int, permanent: int, ttl: int):
    if permanent > total:
        raise HTTPException(status_code=422,
                            detail="permanent 不能大于 total")
    try:
        with _bench_lock:
            return revocation.run_benchmark(
                bench_client(), total=total, permanent=permanent,
                timed_ttl_seconds=ttl)
    except redis.RedisError as exc:
        raise HTTPException(status_code=503, detail=f"redis: {exc!r}")


@app.get("/api/revocation/benchmark")
def revocation_benchmark_default():
    """便于直接用 GET 查看默认同批样本（240=192 限时+48 永久）的真实字节对比。"""
    return _run_benchmark(240, 48, 7200)


@app.post("/api/revocation/benchmark")
def revocation_benchmark(body: BenchmarkBody):
    return _run_benchmark(body.total, body.permanent, body.timed_ttl_seconds)


@app.delete("/api/revocation/benchmark")
def revocation_benchmark_cleanup():
    try:
        return revocation.cleanup_benchmark(bench_client())
    except redis.RedisError as exc:
        raise HTTPException(status_code=503, detail=f"redis: {exc!r}")


# ---------------- 迁移 ----------------
@app.get("/api/migration/status")
def migration_status():
    st = engine.status()
    st["new_reachable"] = ping_safe(new_client())
    st["old_reachable"] = ping_safe(old_client())
    return st


def _run(action):
    try:
        return action()
    except MigrationConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except redis.RedisError as exc:
        raise HTTPException(status_code=503, detail=f"redis: {exc!r}")


@app.post("/api/migration/start")
def migration_start():
    return _run(engine.start)


@app.post("/api/migration/pause")
def migration_pause():
    return _run(engine.pause)


@app.post("/api/migration/step/read")
def migration_step_read():
    return _run(engine.step_read)


@app.post("/api/migration/step/write")
def migration_step_write():
    return _run(engine.step_write)


@app.post("/api/migration/step/discard")
def migration_step_discard():
    return _run(engine.step_discard)


@app.post("/api/migration/reset")
def migration_reset():
    return _run(engine.reset)


@app.post("/api/migration/fallback/disable")
def migration_disable_fallback():
    return _run(engine.disable_fallback)
