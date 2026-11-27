# Redis 会话迁移台

换 Redis 节点时让已登录用户沿用原会话：FastAPI 迁移页 + 两个 Redis（旧库只读回读、新库为准），支持分批搬运、暂停写入、暂停期间查询/续期/注销。注销标记采用「紧凑 TTL 标记 + 永久注销索引（护栏）」省字节存储，页面内置与旧版逐条 JSON 墓碑的**同批真实字节对比**（配套索引计入），旧格式仍可查询。

## 快速开始

```bash
docker compose up --build
# 打开 http://localhost:8000
```

compose 会启动 4 个服务：

| 服务 | 说明 |
|---|---|
| `redis-old` | 旧节点（宿主端口 6380）。挂载 `redis-old/users.acl`：应用账号 `app` 只有读权限，从服务端强制“搬运期间旧库只读” |
| `redis-new` | 新节点（宿主端口 6381） |
| `seed` | 一次性容器：向旧库预置 27 个样例会话（24 个 2 小时有效 + 1 个 45 秒短会话 `short-lived` + 2 个永久会话 `perm01/perm02`） |
| `web` | FastAPI 迁移页（端口 8000） |

跑端到端试跑脚本需要宿主机有 `httpx`：`pip install -r requirements-dev.txt`。

## 网页操作

1. **会话查询**：输入会话 ID（如 `s01`、`perm01`、`short-lived`）→ 摘要条与 JSON 显示有效/注销状态、账号、注销时刻、到期/标记回收时刻、来源（new/old）。搬运前未搬入的会话自动回旧库读取。
2. **分批搬运**：
   - `开始/继续自动搬运`：后台逐批 SCAN 旧库 → 写入新库；
   - `暂停`：当前批次处理完后停下；
   - `读取一批（暂停写入）` / `写入持有批次`：手动单步，精确复现“读到一批后暂停写入”；
   - 持有批次中已注销的 SID 会标成 ~~红色删除线 + 🛡已注销~~；
   - `重置搬运`：计数与游标清零，用于验证重试安全（**不会**清注销索引）。
3. **暂停期间**：查询、续期（默认 +1800s，可改）、注销均照常；只写新库。推荐验收路径：`读取一批` → 查询并`注销`该批中一个会话 → 看到持有批次把它标红 → `写入持有批次` / `开始继续` → 该会话始终“已注销”，计数区 `🛡 注销护栏跳过 +1`，日志有护栏记录。
4. **注销标记字节对比（面板③）**：点`生成同批样本并测量字节`（默认 240 = 192 限时 + 48 永久，数量可改），同一批 SID/账号/时刻分别按旧 JSON 写法与新紧凑写法真实写入新 Redis 的 **db1 独立对比库**，用 `MEMORY USAGE <key> SAMPLES 0` 读 Redis 实际 RAM 字节，显示标记键、配套索引、合计、每条平均与节省百分比；`清理对比样本` 清空 db1。下方还显示 db0 当前真实标记/索引/旧墓碑占用。
5. **关闭旧库回读**：搬运完成（状态 done）后才允许点击；关闭后 `docker stop redis-old`，查询、续期、注销仍全部正常。

## 注销标记的两种格式

**旧格式（仍可查询）**：每个注销会话在 `session:<sid>` 写一条完整 JSON 墓碑
`{"sid","user","revoked":true,"revoked_at"}`，限时带 PX、永久不带 TTL。

**优化格式（当前注销写入）**：

| 键 | 类型 | 内容 / TTL | 作用 |
|---|---|---|---|
| `rev:idx` | HASH | `field=<sid>`，`value="v1|<注销毫秒>|<账号>"`，**永久保留** | 配套索引 + 防复活护栏；查询账号/注销时刻的持久来源 |
| `rev:mark:<sid>` | STRING | 值 `"1"`；限时会话 `PX=注销前剩余寿命`，永久会话无 TTL | 存在性/TTL 标记：限时标记在原会话到期时刻由 Redis 自动回收，永久标记长期有效 |

注销提交用一个 `MULTI/EXEC` 事务完成 `HSET rev:idx` + `SET rev:mark`(+PX/PERSIST) + `DEL session:<sid>`（活动大 JSON 不保留，账号/时刻进紧凑索引）。

**为什么标记被回收后也不能复活**：永久的 `rev:idx` 护栏不设 TTL。续期提交（`RENEW_LUA`）与搬运写入（`MIGRATE_LUA`）都在 Redis 端原子完成 `HEXISTS rev:idx`（以及旧 JSON 墓碑特征/键存在性）检查后才允许 `SET`。因此“已经读到旧会话 → 期间注销成功 → 迟到的续期覆盖 / 批次写入”不可能把会话写回有效，**即使限时 `rev:mark` 已到期回收**。查询在标记回收后仍从 `rev:idx` 显示注销状态、账号、注销时刻，并给出 `marker_present:false`。

实测同批字节（Redis 7.2，`MEMORY USAGE … SAMPLES 0`，默认 240 样本=192 限时+48 永久）：

```
旧 JSON 逐条墓碑：40320 B（168 B/条）
优化写法合计    ：27704 B = 标记 15360 B + rev:idx 12344 B（115 B/条）
节省            ：12616 B，约 31.3%（规模不同在 ~20–40% 区间，索引已计入）
```

## 关键设计（不变式）

- **读路径**：注销索引/墓碑优先，其次新库活动值，未命中且回读开启时才回旧库 —— “尚未搬入且未在新库改动的会话从旧库读取”，“续期或注销后查询以新库为准”。
- **写路径**：续期/注销只写新库；旧库应用侧不写 + ACL 服务端强制只读。
- **搬运写入**：`MIGRATE_LUA` 原子执行「查 `rev:idx` 护栏 → 查键是否存在 → `SET … PX`」—— 已存在（续期新值/旧 JSON 墓碑/已搬过）或命中注销护栏一律跳过，**继续或重试搬运都不能把新库改回旧状态**。
- **过期不恢复**：批次读出时记录 PTTL 与 monotonic 时刻，写入时按已流逝时间扣减；暂停期间过期的会话直接丢弃，绝不写入（与护栏双保险）。
- **游标提交**：SCAN 游标在对应批次写入成功后才存入新库 `migration:state`，暂停/重启不丢会话（持有批次丢失会重扫）。

## API（页面按钮即调用这些接口）

```
GET    /api/sessions/{sid}                 查询有效/注销状态、账号、注销时刻、标记 TTL、来源
POST   /api/sessions/{sid}/renew           续期 {"extend_seconds": 1800}（原子护栏复查）
POST   /api/sessions/{sid}/revoke          注销（写紧凑索引 + TTL 标记）
GET    /api/sessions                       新库键 + rev:idx + 旧库合并列表（含 revoked/revoked_at）
GET    /api/revocation/stats               db0 真实标记/索引/旧墓碑字节与限时/永久计数
POST   /api/revocation/benchmark           同批两写法字节对比 {"total":240,"permanent":48}（写 db1）
DELETE /api/revocation/benchmark           清空对比库 db1
GET    /api/migration/status               状态/计数（含 revoked_skips/held.revoked_sids）/日志/连通性
POST   /api/migration/start | pause        自动搬运 / 暂停
POST   /api/migration/step/read|write|discard  单步读一批 / 写持有批次 / 丢弃
POST   /api/migration/reset                重置计数与游标（不动注销索引）
POST   /api/migration/fallback/disable     关闭旧库回读（仅 done 后可用）
```

## 试跑与验证

本沙箱**没有 Docker / 容器运行时，且禁止 user namespace**，因此无法在此真实执行 `docker compose up`。
为核对代码与关键操作，用同源 **Redis 7.2.7 源码编译的双实例**按 compose 等价拓扑实跑：
6380=旧（挂载同一 `redis-old/users.acl`，`app/apppass` 实测 `SET` → `NOPERM`）、6381=新，
用同一个 `seed/seed.sh` 造 27 个会话，以相同环境变量启动 uvicorn，全部通过网页所用 HTTP API 验证。

- `python3 scripts/integration_test.py before-kill`：**43 项 PASS / 0 FAIL**
  （已适配 SCAN 把 `short-lived` 排进第一批的顺序；计数随新增 2 个永久会话更新为
  `migrated=22 skipped=4 expired=1 revoked_skips=2`，重跑 `skipped=26`）。
- `docker stop` 等价物 `redis-cli -p 6380 SHUTDOWN` 后
  `python3 scripts/integration_test.py after-kill`：**11 项 PASS / 0 FAIL**。
- 新增 `python3 scripts/revocation_test.py`：**注销专项全部 PASS**，覆盖：
  字节对比 API（索引字节 >0、优化 < 旧）、旧 JSON 墓碑查询、注销摘要字段、
  限时标记 10s 后真实 TTL 回收而 `rev:idx` 仍在且查询/续期仍拒绝、
  永久标记 `PTTL=-1`、标记已回收时 `RENEW_LUA`/`MIGRATE_LUA` 仍返回 `REVOKED` 且不落键、
  以及“读取一批→注销持有批次中的 SID→held 标红→写入护栏跳过→继续搬运→列表仍标已注销”的完整网页流程。
- 用 jsdom 加载真实 `index.html` 对接运行中的 API 做 DOM 冒烟：徽章/列表/注销摘要/字节面板均正确渲染，无 JS 运行时错误；内联脚本通过 `node --check`。
- `docker-compose.yml` 通过 PyYAML 解析与服务/端口/环境变量核对；`seed.sh` 通过 `sh -n`；全部 Python 通过 `py_compile`。

## 待完成 / 已知限制

- [ ] **需要在有 Docker 的机器上执行一次 `docker compose up --build` 做最终复核**（本环境无 docker/podman、无 docker.sock、`unshare -Ur` 被禁，无法代跑）；应用镜像本身仅 `COPY app` + 安装 `requirements.txt`，新增模块都在 `app/` 内。
- [ ] 未做真实浏览器像素级点击测试（已用 jsdom 验证 DOM/JS 逻辑，并用 HTTP API 跑完全部关键路径）；建议人工按“网页操作 3/4”点一遍。
- [ ] `rev:idx` 为永久 HASH：注销 SID 会一直保留（这是“标记回收后仍防复活/可查账号时刻”的必要代价）。超大规模下可加分桶 HASH 或定期归档冷 SID；当前规模（数百~数千）实测仍比旧 JSON 省字节。
- [ ] 字节数来自 Redis `MEMORY USAGE`（Redis 自报的实际分配字节，`SAMPLES 0` 精确遍历嵌套结构）；其口径不含 expires 字典条目，两种写法 TTL 分布相同，对比公平。
- [ ] 持有批次在应用内存中：暂停期间若 web 进程重启，该批会随游标重扫（不丢会话），但“已读未写”状态不保留。
- [ ] 单进程单 worker：多副本部署时迁移引擎需要分布式锁。
- [ ] 旧库断开且回读仍开启时，未搬入会话查询返回 `old-unavailable` 视为无效（fail-closed）；如需 fail-open 可加配置。
- [ ] 样例会话为 JSON 字符串值；真实会话若含其他类型（hash 等）需扩展搬运编解码。
