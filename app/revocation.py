"""注销标记的紧凑存储、查询解读与防复活写脚本。

两种格式并存
============

旧格式（逐条 JSON，仍可查询）
    session:<sid> = '{"sid":...,"user":...,"revoked":true,"revoked_at":"..."}'
    限时会话带 PX，永久会话不带 TTL。它把账号/时刻/状态和整条会话键合在一起，
    每个键都要付一整套 SDS/robj/dictEntry 开销，JSON 字段名也重复占字节。

优化格式（紧凑标记 + 配套索引）
    rev:idx            HASH  field=<sid>
                             value="v1|<注销毫秒>|<账号>"
                       永久保留。既是查询账号/注销时刻的来源，也是防复活护栏：
                       续期/搬运的原子 Lua 写入前先 HEXISTS，标记被 TTL 回收后
                       护栏仍在，迟到的旧数据不可能把会话写回有效。
    rev:mark:<sid>     STRING "1"
                       限时会话 PX=注销前测得的剩余寿命，到期由 Redis 自动回收；
                       永久会话不设 TTL（PTTL=-1），标记长期有效。

字节对比（benchmark）写在新 Redis 的独立逻辑库，使用与线上同名的键结构，
通过 MEMORY USAGE ... SAMPLES 0 读取 Redis 自报的实际 RAM 字节，配套索引计入。
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from typing import Any

import redis

from . import config

ENCODING_VERSION = "v1"

# 续期提交：原子地复查注销护栏 / 旧 JSON 墓碑后再覆盖写。
# KEYS[1]=session 键, KEYS[2]=rev:idx
# ARGV[1]=sid, ARGV[2]=payload, ARGV[3]=ttl_ms（">0 限时；0 永久"）
# 返回 OK / REVOKED
RENEW_LUA = """
if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 1 then
  return 'REVOKED'
end
local cur = redis.call('GET', KEYS[1])
if cur and string.find(cur, '"revoked"%s*:%s*true') then
  return 'REVOKED'
end
local ttl = tonumber(ARGV[3])
if ttl and ttl > 0 then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ttl)
else
  redis.call('SET', KEYS[1], ARGV[2])
end
return 'OK'
"""

# 搬运提交：把“护栏检查 + NX 存在性检查 + 写入”合成原子操作，
# 杜绝“检查后、写入前”插入注销导致的复活。
# KEYS[1]=session 键, KEYS[2]=rev:idx
# ARGV[1]=sid, ARGV[2]=remaining_ms（'' 表示永久）, ARGV[3]=value
# 返回 MIGRATED / EXISTS / REVOKED
MIGRATE_LUA = """
if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 1 then
  return 'REVOKED'
end
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 'EXISTS'
end
local ttl = ARGV[2]
if ttl ~= nil and ttl ~= '' and tonumber(ttl) > 0 then
  redis.call('SET', KEYS[1], ARGV[3], 'PX', math.floor(tonumber(ttl)))
else
  redis.call('SET', KEYS[1], ARGV[3])
end
return 'MIGRATED'
"""


def iso_from_ms(ms: int | float) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat().replace(
        "+00:00", "Z")


def now_ms() -> int:
    return int(time.time() * 1000)


# ---------- 紧凑编解码 ----------
def encode_index_value(revoked_at_ms: int, user: str | None) -> str:
    # 账号里即使出现 '|'，解码时只切前两个分隔符，剩余整段仍是账号。
    return f"{ENCODING_VERSION}|{revoked_at_ms}|{user if user is not None else ''}"


def decode_index_value(raw: str) -> dict[str, Any]:
    parts = raw.split("|", 2)
    try:
        ts_ms = int(parts[1])
    except (IndexError, ValueError):
        ts_ms = 0
    user = parts[2] if len(parts) == 3 else ""
    return {"revoked_at_ms": ts_ms,
            "revoked_at": iso_from_ms(ts_ms) if ts_ms else None,
            "user": user or None}


def parse_legacy_tombstone(raw: Any) -> dict | None:
    """旧版逐条 JSON 墓碑；不是墓碑（普通会话/坏值）返回 None。"""
    if not isinstance(raw, str | bytes):
        return None
    try:
        data = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if isinstance(data, dict) and data.get("revoked") is True:
        return data
    return None


# ---------- 读取注销记录（新格式优先，旧 JSON 仍可查） ----------
def get_revocation(new: redis.Redis, sid: str, session_key: str) -> dict | None:
    idx_raw = new.hget(config.REVOKE_INDEX_KEY, sid)
    if idx_raw is not None:
        rec = decode_index_value(idx_raw)
        mark_key = config.REVOKE_MARK_PREFIX + sid
        pttl = int(new.pttl(mark_key))  # 1=存在但无 TTL；-2=已回收；>0=剩余毫秒
        rec.update({
            "format": "optimized-compact",
            "durable_indexed": True,
            "marker_key": mark_key,
            "marker_present": pttl != -2,
            "marker_permanent": pttl == -1,
            "marker_pttl_ms": pttl if pttl > 0 else None,
            "marker_ttl_seconds": (pttl + 999) // 1000 if pttl > 0 else None,
        })
        return rec
    raw = new.get(session_key)
    tomb = parse_legacy_tombstone(raw)
    if tomb is not None:
        ts = tomb.get("revoked_at")
        return {
            "format": "legacy-json",
            "durable_indexed": False,
            "marker_present": None,
            "marker_permanent": None,
            "marker_pttl_ms": None,
            "marker_ttl_seconds": None,
            "user": tomb.get("user"),
            "revoked_at": ts if isinstance(ts, str) else None,
            "revoked_at_ms": None,
            "tombstone": tomb,
        }
    return None


# ---------- 注销提交（索引 + 标记 + 删除活动会话键，一个 MULTI 事务） ----------
def apply_revocation(new: redis.Redis, sid: str, user: str | None,
                     revoked_at_ms: int, ttl_ms: int | None) -> None:
    session_key = config.SESSION_PREFIX + sid
    mark_key = config.REVOKE_MARK_PREFIX + sid
    pipe = new.pipeline(transaction=True)
    pipe.hset(config.REVOKE_INDEX_KEY, sid,
              encode_index_value(revoked_at_ms, user))
    if ttl_ms is not None and ttl_ms > 0:
        pipe.set(mark_key, config.REVOKE_MARK_VALUE, px=int(ttl_ms))
    else:
        # 永久会话：标记长期有效（显式 persist，避免重跑/复用键上残留 TTL）
        pipe.set(mark_key, config.REVOKE_MARK_VALUE)
        pipe.persist(mark_key)
    # 活动会话值不再保留：账号/时刻已进紧凑索引，省掉整条大 JSON。
    pipe.delete(session_key)
    pipe.execute()


# ---------- 实际字节统计 ----------
def memory_usage_exact(client: redis.Redis, key: str) -> int:
    """MEMORY USAGE key SAMPLES 0：嵌套结构遍历全部元素，不做采样估算。"""
    val = client.execute_command("MEMORY", "USAGE", key, "SAMPLES", "0")
    return int(val or 0)


def live_storage_stats(new: redis.Redis) -> dict:
    """db0 真实注销数据占用：优化标记 + 索引 + 遗留 JSON 墓碑。"""
    marker_keys: list[str] = list(new.scan_iter(
        match=config.REVOKE_MARK_PREFIX + "*", count=200))
    marker_bytes = 0
    timed = permanent = 0
    if marker_keys:
        pipe = new.pipeline(transaction=False)
        for k in marker_keys:
            pipe.execute_command("MEMORY", "USAGE", k)
            pipe.pttl(k)
        res = pipe.execute()
        for i, k in enumerate(marker_keys):
            marker_bytes += int(res[2 * i] or 0)
            pttl = int(res[2 * i + 1])
            if pttl == -1:
                permanent += 1
            elif pttl > 0:
                timed += 1
    index_fields = int(new.hlen(config.REVOKE_INDEX_KEY))
    index_bytes = (memory_usage_exact(new, config.REVOKE_INDEX_KEY)
                   if index_fields else 0)

    # 遗留 JSON 墓碑：扫 session:* 并识别 revoked:true
    legacy_keys = 0
    legacy_bytes = 0
    for k in new.scan_iter(match=config.SESSION_PREFIX + "*", count=200):
        raw = new.get(k)
        if parse_legacy_tombstone(raw) is not None:
            legacy_keys += 1
            legacy_bytes += memory_usage_exact(new, k)

    optimized_total = marker_bytes + index_bytes
    return {
        "optimized": {
            "index_key": config.REVOKE_INDEX_KEY,
            "index_fields": index_fields,
            "index_bytes": index_bytes,
            "marker_prefix": config.REVOKE_MARK_PREFIX,
            "marker_keys": len(marker_keys),
            "marker_bytes": marker_bytes,
            "timed_markers": timed,
            "permanent_markers": permanent,
            "total_bytes": optimized_total,
        },
        "legacy_json": {
            "tombstone_keys": legacy_keys,
            "bytes": legacy_bytes,
        },
    }


# ---------- 同批样本字节对比 ----------
def run_benchmark(client: redis.Redis, total: int = 240,
                  permanent: int = 48, timed_ttl_seconds: int = 7200) -> dict:
    """在独立逻辑库里用同一批 sid/账号/时刻写两种结构并量实际字节。"""
    total = max(2, min(int(total), 5000))
    permanent = max(0, min(int(permanent), total))
    timed_n = total - permanent
    revoked_iso = "2026-11-27T00:00:00.000Z"
    revoked_ms = 1795824000000
    ttl_ms = timed_ttl_seconds * 1000

    # 独立 db：直接清库，保证量到的都是本批键
    client.flushdb()

    old_keys: list[str] = []
    mark_keys: list[str] = []
    pipe = client.pipeline(transaction=False)
    for i in range(total):
        sid = f"b{i:05d}"
        user = f"bench-user-{i:05d}"
        is_timed = i < timed_n
        # —— 旧写法：逐条完整 JSON 墓碑占据 session 键 ——
        old_key = f"{config.SESSION_PREFIX}{sid}"
        tomb = {"sid": sid, "user": user, "revoked": True,
                "revoked_at": revoked_iso}
        payload = json.dumps(tomb, ensure_ascii=False)
        if is_timed:
            pipe.set(old_key, payload, px=ttl_ms)
        else:
            pipe.set(old_key, payload)
        old_keys.append(old_key)

        # —— 优化写法：紧凑索引字段 + 小标记键 ——
        pipe.hset(config.REVOKE_INDEX_KEY, sid,
                  encode_index_value(revoked_ms, user))
        mark_key = f"{config.REVOKE_MARK_PREFIX}{sid}"
        if is_timed:
            pipe.set(mark_key, config.REVOKE_MARK_VALUE, px=ttl_ms)
        else:
            pipe.set(mark_key, config.REVOKE_MARK_VALUE)
        mark_keys.append(mark_key)
    pipe.execute()

    # 旧 arm 字节
    old_bytes = 0
    p = client.pipeline(transaction=False)
    for k in old_keys:
        p.execute_command("MEMORY", "USAGE", k)
    for usage in p.execute():
        old_bytes += int(usage or 0)

    # 新 arm：标记键 + 配套索引（SAMPLES 0 精确遍历）
    marker_bytes = 0
    p = client.pipeline(transaction=False)
    for k in mark_keys:
        p.execute_command("MEMORY", "USAGE", k)
    for usage in p.execute():
        marker_bytes += int(usage or 0)
    index_bytes = memory_usage_exact(client, config.REVOKE_INDEX_KEY)
    new_bytes = marker_bytes + index_bytes

    old_value_len = len(json.dumps(
        {"sid": "b00000", "user": "bench-user-00000", "revoked": True,
         "revoked_at": revoked_iso}, ensure_ascii=False).encode())
    compact_len = len(encode_index_value(
        revoked_ms, "bench-user-00000").encode()) + len(config.REVOKE_MARK_VALUE)

    saved = old_bytes - new_bytes
    return {
        "db": config.BENCHMARK_REDIS_DB,
        "measured_with": "MEMORY USAGE <key> SAMPLES 0",
        "batch": {
            "total": total,
            "timed": timed_n,
            "permanent": permanent,
            "timed_ttl_seconds": timed_ttl_seconds,
        },
        "old_json": {
            "label": "原写法：逐条 JSON 墓碑（session:<sid>）",
            "keys": total,
            "sample_value_bytes": old_value_len,
            "marker_bytes": old_bytes,
            "index_bytes": 0,
            "total_bytes": old_bytes,
            "avg_bytes": round(old_bytes / total, 1),
        },
        "optimized": {
            "label": "优化写法：紧凑标记 rev:mark:<sid> + 配套索引 rev:idx",
            "marker_keys": total,
            "marker_bytes": marker_bytes,
            "index_key": config.REVOKE_INDEX_KEY,
            "index_fields": total,
            "index_bytes": index_bytes,
            "sample_payload_bytes": compact_len,
            "total_bytes": new_bytes,
            "avg_bytes": round(new_bytes / total, 1),
        },
        "saved_bytes": saved,
        "saved_pct": round(100.0 * saved / old_bytes, 1) if old_bytes else 0.0,
        "measured_at": iso_from_ms(now_ms()),
    }


def cleanup_benchmark(client: redis.Redis) -> dict:
    client.flushdb()
    return {"cleaned_db": config.BENCHMARK_REDIS_DB}
