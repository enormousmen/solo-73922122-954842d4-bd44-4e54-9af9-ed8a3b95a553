"""会话读写服务。

读路径（已登录用户沿用会话的关键）：
  1. 先查注销索引/新库 —— 命中注销记录即为准（新紧凑索引或旧 JSON 墓碑），
     绝不再回旧库；
  2. 新库有活动会话值也以新库为准；
  3. 新库没有且旧库回读开启时，才回旧库读（尚未搬入、未在新库改动的会话）。

写路径（续期/注销）：只写新库，旧库永远不被修改。
续期提交走原子 Lua，复查永久注销护栏，关闭“已读到旧值 → 期间被注销 →
旧写入覆盖墓碑/护栏”的竞态；限时标记即使已被 TTL 回收，rev:idx 护栏仍在。
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from typing import Callable

import redis

from . import config, revocation
from .db import new_client, old_client


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def _decode(raw):
    try:
        return json.loads(raw)
    except (ValueError, TypeError):
        return {"_raw": raw}


class SessionInvalid(Exception):
    """会话无效（不存在/已过期/已注销），不能续期或注销。"""

    def __init__(self, view: dict):
        super().__init__(view.get("reason") or "invalid")
        self.view = view


class SessionService:
    def __init__(self, fallback_enabled: Callable[[], bool]):
        self._fallback_enabled = fallback_enabled

    # ---------- 查询 ----------
    def lookup(self, sid: str) -> dict:
        key = config.SESSION_PREFIX + sid
        now = time.time()
        new = new_client()

        # 1) 注销记录优先：新紧凑索引（含已回收标记）或旧 JSON 墓碑
        rev = revocation.get_revocation(new, sid, key)
        if rev is not None:
            return self._revoked_view(sid, rev, now)

        # 2) 新库活动会话
        raw = new.get(key)
        if raw is not None:
            data = _decode(raw)
            if isinstance(data, dict) and data.get("revoked"):
                # 理论上 get_revocation 已覆盖，双保险
                return self._legacy_revoked_from_data(sid, data)
            return self._live_view(sid, "new", data, new.pttl(key), now)

        # 3) 回读旧库
        if self._fallback_enabled():
            try:
                old = old_client()
                raw = old.get(key)
            except redis.RedisError as exc:
                return self._view(sid, valid=False,
                                  reason=f"old-unavailable({exc.__class__.__name__})",
                                  source=None, data=None)
            if raw is not None:
                data = _decode(raw)
                if isinstance(data, dict) and data.get("revoked"):
                    return self._legacy_revoked_from_data(sid, data, source="old")
                return self._live_view(sid, "old", data, old.pttl(key), now)
        return self._view(sid, valid=False, reason="not-found", source=None, data=None)

    def _live_view(self, sid, source, data, pttl, now):
        if pttl == -2 or pttl == 0:  # 读到后刚好过期
            return self._view(sid, valid=False, reason="expired", source=source, data=data)
        if pttl == -1:  # 无过期时间
            return self._view(sid, valid=True, reason=None, source=source, data=data,
                              expires_at=None, ttl_seconds=None)
        return self._view(sid, valid=True, reason=None, source=source, data=data,
                          expires_at=_iso(now + pttl / 1000), ttl_seconds=pttl // 1000)

    @staticmethod
    def _view(sid, valid, reason, source, data, expires_at=None, ttl_seconds=None):
        return {"sid": sid, "valid": valid, "reason": reason, "source": source,
                "expires_at": expires_at, "ttl_seconds": ttl_seconds, "data": data}

    def _revoked_view(self, sid: str, rev: dict, now: float) -> dict:
        """统一的注销视图：顶层显式给出状态/账号/注销时刻。"""
        user = rev.get("user")
        revoked_at = rev.get("revoked_at")
        marker_expires_at = None
        ttl_seconds = None
        if rev.get("marker_pttl_ms"):
            marker_expires_at = _iso(now + rev["marker_pttl_ms"] / 1000)
            ttl_seconds = rev.get("marker_ttl_seconds")
        if rev["format"] == "legacy-json":
            data = rev.get("tombstone") or {"revoked": True}
        else:
            # 兼容旧页面/脚本从 data.user 取账号的习惯
            data = {"revoked": True, "user": user, "revoked_at": revoked_at,
                    "format": rev["format"]}
        view = self._view(sid, valid=False, reason="revoked", source="new", data=data,
                          expires_at=marker_expires_at, ttl_seconds=ttl_seconds)
        view.update({
            "revoked": True,
            "user": user,
            "revoked_at": revoked_at,
            "revoke_format": rev["format"],
            "durable_indexed": bool(rev.get("durable_indexed")),
            "marker_present": rev.get("marker_present"),
            "marker_permanent": rev.get("marker_permanent"),
            "marker_ttl_seconds": ttl_seconds,
            "marker_expires_at": marker_expires_at,
        })
        return view

    def _legacy_revoked_from_data(self, sid: str, data: dict,
                                 source: str = "new") -> dict:
        ts = data.get("revoked_at")
        view = self._view(sid, valid=False, reason="revoked",
                          source=source, data=data)
        view.update({
            "revoked": True,
            "user": data.get("user"),
            "revoked_at": ts if isinstance(ts, str) else None,
            "revoke_format": "legacy-json",
            "durable_indexed": False,
            "marker_present": None,
            "marker_permanent": None,
            "marker_expires_at": None,
        })
        return view

    # ---------- 续期：只写新库，到期时刻 = 原剩余 + 延长 ----------
    def renew(self, sid: str, extend_seconds: int) -> dict:
        cur = self.lookup(sid)
        if not cur["valid"]:
            raise SessionInvalid(cur)
        key = config.SESSION_PREFIX + sid
        src = new_client() if cur["source"] == "new" else old_client()
        pttl = src.pttl(key)
        if pttl == -2 or pttl == 0:  # 查询后刚好过期，不允许“复活”
            raise SessionInvalid(self._view(sid, valid=False, reason="expired",
                                            source=cur["source"], data=cur["data"]))
        data = dict(cur["data"]) if isinstance(cur["data"], dict) else {"_raw": cur["data"]}
        data["renewed_at"] = _iso(time.time())
        data["renew_count"] = int(data.get("renew_count", 0)) + 1
        payload = json.dumps(data, ensure_ascii=False)
        ttl_arg = str(pttl + extend_seconds * 1000) if pttl > 0 else "0"

        new = new_client()
        # 原子复查护栏后提交：若在 lookup 之后被注销，这里返回 REVOKED，绝不覆盖。
        rc = new.eval(revocation.RENEW_LUA, 2,
                      key, config.REVOKE_INDEX_KEY,
                      sid, payload, ttl_arg)
        if rc == "REVOKED":
            view = self.lookup(sid)
            raise SessionInvalid(view)
        return self.lookup(sid)

    # ---------- 注销：紧凑索引 + TTL 标记（旧 JSON 墓碑仍可查询） ----------
    def revoke(self, sid: str) -> dict:
        cur = self.lookup(sid)
        if not cur["valid"]:
            raise SessionInvalid(cur)
        key = config.SESSION_PREFIX + sid
        src = new_client() if cur["source"] == "new" else old_client()
        pttl = src.pttl(key)
        if pttl == -2 or pttl == 0:
            raise SessionInvalid(self._view(sid, valid=False, reason="expired",
                                            source=cur["source"], data=cur["data"]))
        user = cur.get("user")
        if user is None and isinstance(cur["data"], dict):
            user = cur["data"].get("user")
        ttl_ms = int(pttl) if pttl > 0 else None
        revocation.apply_revocation(new_client(), sid, user,
                                    revocation.now_ms(), ttl_ms)
        return self.lookup(sid)

    # ---------- 列表（网页用）：新库键 + 注销索引 + 旧库合并视图 ----------
    def list_sessions(self, limit: int = 200) -> list[dict]:
        sids: set[str] = set()
        new = new_client()
        for k in new.scan_iter(match=config.SESSION_PREFIX + "*", count=100):
            sids.add(k[len(config.SESSION_PREFIX):])
        # 紧凑注销记录把 session 键删掉了，必须从索引补回这些 sid
        try:
            sids.update(new.hkeys(config.REVOKE_INDEX_KEY))
        except redis.RedisError:
            pass
        if self._fallback_enabled():
            try:
                old = old_client()
                for k in old.scan_iter(match=config.SESSION_PREFIX + "*", count=100):
                    sids.add(k[len(config.SESSION_PREFIX):])
            except redis.RedisError:
                pass  # 旧库断开时只列新库/索引
        out = []
        for sid in sorted(sids)[:limit]:
            v = self.lookup(sid)
            user = v.get("user")
            if user is None and isinstance(v["data"], dict):
                user = v["data"].get("user")
            out.append({
                "sid": sid,
                "user": user,
                "valid": v["valid"],
                "reason": v["reason"],
                "source": v["source"],
                "revoked": bool(v.get("revoked")) or v["reason"] == "revoked",
                "revoked_at": v.get("revoked_at"),
                "revoke_format": v.get("revoke_format"),
                "marker_present": v.get("marker_present"),
                "expires_at": v["expires_at"],
            })
        return out
