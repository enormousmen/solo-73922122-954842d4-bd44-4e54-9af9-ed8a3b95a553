#!/usr/bin/env python3
"""注销标记紧凑化专项验证（关键操作试跑）。

覆盖：
  1. 字节对比 API：同一批限时+永久会话，旧 JSON vs 紧凑标记+配套索引，
     MEMORY USAGE 实际字节，优化方案必须更省且索引字节 > 0；
  2. 旧版 JSON 墓碑仍可查询（状态/账号/注销时刻）；
  3. 新格式单查显示 已注销/账号/注销时刻/标记 TTL；
  4. 限时标记到期被 Redis 自动回收后：查询仍注销（永久索引）、续期仍 409；
  5. 永久会话标记 PTTL=-1，长期有效；
  6. “已读到旧值 → 注销成功 → 迟到提交”竞态：标记已回收时，续期/搬运的
     原子 Lua 提交仍被永久护栏拒绝，不写回有效会话；
  7. 网页主流程：读一批暂停写入 → 注销持有批次中的一个 → 写批次/继续搬运，
     该会话保持注销、不被复活。

默认对接本地按 docker-compose 端口起的等价环境：
  HTTP  http://127.0.0.1:8000
  旧库  redis://127.0.0.1:6380/0 （用 default 可写账号造数；ACL app 账号仍只读）
  新库  redis://127.0.0.1:6381/0
可用环境变量 BASE / OLD_URL / NEW_URL 覆盖。
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import httpx
import redis

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from app import revocation  # noqa: E402

BASE = os.environ.get("BASE", "http://127.0.0.1:8000")
OLD_URL = os.environ.get("OLD_URL", "redis://127.0.0.1:6380/0")
NEW_URL = os.environ.get("NEW_URL", "redis://127.0.0.1:6381/0")

FAILURES: list[str] = []


def check(name, cond, detail=""):
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  -- {detail}" if detail else ""))
    if not cond:
        FAILURES.append(name)


def wait_marker_gone(r_new: redis.Redis, sid: str, timeout: float = 30.0):
    key = "rev:mark:" + sid
    deadline = time.time() + timeout
    while time.time() < deadline:
        if not r_new.exists(key):
            return True
        time.sleep(0.5)
    return False


def main():
    c = httpx.Client(base_url=BASE, timeout=15)
    old = redis.Redis.from_url(OLD_URL, decode_responses=True)
    new = redis.Redis.from_url(NEW_URL, decode_responses=True)
    created: list[str] = []

    def make_old_session(sid: str, ttl: int | None, user: str):
        import json
        payload = json.dumps({"sid": sid, "user": user, "note": "revocation-test"})
        if ttl:
            old.set(f"session:{sid}", payload, ex=ttl)
        else:
            old.set(f"session:{sid}", payload)
        created.append(sid)

    def cleanup_sid(sid: str):
        old.delete(f"session:{sid}")
        new.delete(f"session:{sid}", f"rev:mark:{sid}")
        new.hdel("rev:idx", sid)

    try:
        print("── 0. 连通性 / 回读必须开启 ──")
        h = c.get("/api/health").json()
        check("两库连通", h["new_reachable"] and h["old_reachable"], str(h))
        st = c.get("/api/migration/status").json()
        if not st.get("fallback_enabled", True):
            print("  !! 旧库回读已关闭；请在全新 compose 环境运行本脚本")
            sys.exit(2)

        print("── 1. 字节对比：同批 120（96 限时 + 24 永久） ──")
        r = c.post("/api/revocation/benchmark",
                   json={"total": 120, "permanent": 24})
        check("benchmark 200", r.status_code == 200, r.text[:200])
        bm = r.json()
        check("批次构成正确", bm["batch"]["timed"] == 96
              and bm["batch"]["permanent"] == 24, str(bm["batch"]))
        check("旧写法字节>0", bm["old_json"]["total_bytes"] > 0)
        check("配套索引字节>0", bm["optimized"]["index_bytes"] > 0,
              str(bm["optimized"]["index_bytes"]))
        check("优化写法更省", bm["optimized"]["total_bytes"]
              < bm["old_json"]["total_bytes"],
              f"{bm['old_json']['total_bytes']} -> {bm['optimized']['total_bytes']} "
              f"(-{bm['saved_pct']}%)")
        print(f"     旧 {bm['old_json']['total_bytes']} B；"
              f"新 {bm['optimized']['total_bytes']} B "
              f"(标记 {bm['optimized']['marker_bytes']} + "
              f"索引 {bm['optimized']['index_bytes']})；省 {bm['saved_pct']}%")
        stt = c.get("/api/revocation/stats").json()
        check("真实占用统计可读", "optimized" in stt and "legacy_json" in stt)
        check("清理 benchmark 200",
              c.delete("/api/revocation/benchmark").status_code == 200)

        print("── 2. 旧版 JSON 墓碑仍可查询 ──")
        legacy_sid = "rt-legacy-json"
        new.set(f"session:{legacy_sid}",
                '{"sid":"%s","user":"old-style-user","revoked":true,'
                '"revoked_at":"2026-11-20T08:00:00Z"}' % legacy_sid)
        v = c.get(f"/api/sessions/{legacy_sid}").json()
        check("旧墓碑判定 revoked", (not v["valid"]) and v["reason"] == "revoked")
        check("旧墓碑显示账号", v.get("user") == "old-style-user", str(v.get("user")))
        check("旧墓碑显示注销时刻", v.get("revoked_at") == "2026-11-20T08:00:00Z")
        check("标记格式=legacy-json", v.get("revoke_format") == "legacy-json",
              str(v.get("revoke_format")))
        new.delete(f"session:{legacy_sid}")

        print("── 3+4. 限时标记：字段完整、到期回收、永久索引仍拦截 ──")
        tsid = "rt-timed"
        make_old_session(tsid, ttl=10, user="timed-user")
        r = c.post(f"/api/sessions/{tsid}/revoke")
        check("注销 200", r.status_code == 200, r.text[:200])
        v = r.json()
        check("顶层 revoked=true", v.get("revoked") is True)
        check("显示账号", v.get("user") == "timed-user", str(v.get("user")))
        check("显示注销时刻", bool(v.get("revoked_at")), str(v.get("revoked_at")))
        check("格式 optimized-compact",
              v.get("revoke_format") == "optimized-compact")
        check("标记仍在且有 TTL",
              v.get("marker_present") is True and (v.get("marker_ttl_seconds") or 0) > 0,
              str(v.get("marker_ttl_seconds")))
        check("Redis 中标记 PTTL>0", 0 < new.pttl(f"rev:mark:{tsid}") <= 10000)
        check("等待限时标记自动回收", wait_marker_gone(new, tsid), "rev:mark 仍在？")
        check("标记键确已回收", not new.exists(f"rev:mark:{tsid}"))
        check("永久索引仍保留", new.hexists("rev:idx", tsid))
        v = c.get(f"/api/sessions/{tsid}").json()
        check("回收后查询仍为已注销",
              (not v["valid"]) and v["reason"] == "revoked" and v.get("revoked") is True)
        check("回收后账号仍显示", v.get("user") == "timed-user")
        check("回收后注销时刻仍显示", bool(v.get("revoked_at")))
        check("视图告知 marker_present=false", v.get("marker_present") is False)
        r = c.post(f"/api/sessions/{tsid}/renew", json={"extend_seconds": 1800})
        check("标记回收后续期仍 409", r.status_code == 409)
        v = c.get(f"/api/sessions/{tsid}").json()
        check("续期被拒后未复活", not v["valid"] and v["reason"] == "revoked")
        check("没有写出活动 session 键", not new.exists(f"session:{tsid}"))

        print("── 5. 永久会话标记长期有效 ──")
        psid = "rt-perm"
        make_old_session(psid, ttl=None, user="perm-user")
        r = c.post(f"/api/sessions/{psid}/revoke")
        check("永久会话注销 200", r.status_code == 200)
        v = r.json()
        check("视图 marker_permanent=true", v.get("marker_permanent") is True, str(v))
        check("Redis PTTL=-1", new.pttl(f"rev:mark:{psid}") == -1)
        time.sleep(1.2)
        check("稍候标记仍在", new.exists(f"rev:mark:{psid}") == 1)
        v = c.get(f"/api/sessions/{psid}").json()
        check("永久注销可查且带账号/时刻",
              not v["valid"] and v.get("user") == "perm-user" and v.get("revoked_at"))

        print("── 6. 竞态护栏：标记已回收，迟到的续期/搬运提交仍被拒 ──")
        fsid = "rt-fence"
        new.hset("rev:idx", fsid, revocation.encode_index_value(
            revocation.now_ms(), "fence-user"))
        new.delete(f"rev:mark:{fsid}")  # 限时标记已回收，只剩永久索引
        rc = new.eval(revocation.RENEW_LUA, 2,
                      f"session:{fsid}", "rev:idx",
                      fsid, '{"sid":"rt-fence","user":"stale"}', "1800000")
        check("RENEW_LUA 返回 REVOKED", rc == "REVOKED", str(rc))
        check("续期迟到写入未落键", not new.exists(f"session:{fsid}"))
        rc = new.eval(revocation.MIGRATE_LUA, 2,
                      f"session:{fsid}", "rev:idx",
                      fsid, "", '{"sid":"rt-fence"}')
        check("MIGRATE_LUA 返回 REVOKED", rc == "REVOKED", str(rc))
        check("搬运迟到写入未落键", not new.exists(f"session:{fsid}"))
        new.hdel("rev:idx", fsid)

        print("── 7. 网页主流程：暂停写入 → 注销持有批次中的一个 → 继续搬运 ──")
        hsid = "rt-held-demo"
        make_old_session(hsid, ttl=7200, user="held-user")
        # 让引擎回到 idle/paused 且游标从头，逐批直到目标进入持有批次
        c.post("/api/migration/reset")
        found = False
        for _ in range(60):
            r = c.post("/api/migration/step/read")
            st = r.json()
            held = st.get("held")
            if held is None:
                break
            if hsid in held["sids"]:
                found = True
                break
            c.post("/api/migration/step/write")
        check("目标会话进入持有批次", found)
        if found:
            r = c.post(f"/api/sessions/{hsid}/revoke")
            check("持有批次中注销成功", r.status_code == 200)
            st = c.get("/api/migration/status").json()
            check("held.revoked_sids 标出目标",
                  hsid in (st["held"] or {}).get("revoked_sids", []),
                  str((st.get("held") or {}).get("revoked_sids")))
            st = c.post("/api/migration/step/write").json()
            check("写入后护栏跳过计数>=1", st.get("revoked_skips", 0) >= 1,
                  str(st.get("revoked_skips")))
            check("新库未生成活动会话键", not new.exists(f"session:{hsid}"))
            check("索引护栏存在", new.hexists("rev:idx", hsid))
            # 继续自动搬运到完成
            c.post("/api/migration/start")
            deadline = time.time() + 60
            final = {}
            while time.time() < deadline:
                final = c.get("/api/migration/status").json()
                if final["status"] == "done":
                    break
                time.sleep(0.5)
            check("继续搬运后完成", final.get("status") == "done", final.get("status"))
            v = c.get(f"/api/sessions/{hsid}").json()
            check("搬运后该会话仍为已注销",
                  not v["valid"] and v["reason"] == "revoked")
            lst = c.get("/api/sessions").json()["sessions"]
            row = next((s for s in lst if s["sid"] == hsid), None)
            check("列表中标出已注销", bool(row and row["revoked"]), str(row))
    finally:
        print("── 清理本脚本造数 ──")
        for sid in created + ["rt-legacy-json", "rt-fence"]:
            cleanup_sid(sid)
        c.delete("/api/revocation/benchmark")

    print()
    if FAILURES:
        print(f"== {len(FAILURES)} 项失败: {FAILURES}")
        sys.exit(1)
    print("== 注销专项全部通过 ==")


if __name__ == "__main__":
    main()
