"""运行配置（全部可用环境变量覆盖）。"""
import os

# 旧库：迁移期间只读。docker-compose 中通过 ACL 账号强制只读。
REDIS_OLD_URL = os.environ.get("REDIS_OLD_URL", "redis://127.0.0.1:6380/0")
# 新库：迁移目标，也是迁移状态（游标/计数/开关）的存放处。
REDIS_NEW_URL = os.environ.get("REDIS_NEW_URL", "redis://127.0.0.1:6381/0")

# 每批 SCAN 的 COUNT 提示（每批实际条数以 Redis 返回为准）
MIGRATION_BATCH_COUNT = int(os.environ.get("MIGRATION_BATCH_COUNT", "5"))
# 自动搬运时每批之间的间隔，便于在网页上观察/暂停
MIGRATION_BATCH_DELAY_MS = int(os.environ.get("MIGRATION_BATCH_DELAY_MS", "300"))

SESSION_PREFIX = "session:"
STATE_KEY = "migration:state"
LOG_KEY = "migration:log"

# ---- 紧凑注销标记（新写法） ----
# 永久注销索引/护栏：HASH field=sid, value="v1|<注销毫秒时间戳>|<账号>"。
# 不过期：即使限时标记到期被 Redis 回收，写路径仍凭它拒绝“复活”，查询仍能显示账号/注销时刻。
REVOKE_INDEX_KEY = os.environ.get("REVOKE_INDEX_KEY", "rev:idx")
# 限时/永久注销标记前缀：STRING。限时会话带 PX=注销前剩余寿命，到期由 Redis 自动回收；
# 永久会话不设 TTL。值固定为 MARK_VALUE（信息都在索引里，标记只承担 TTL/存在性）。
REVOKE_MARK_PREFIX = os.environ.get("REVOKE_MARK_PREFIX", "rev:mark:")
REVOKE_MARK_VALUE = "1"
# 字节对比样本写到新 Redis 的独立逻辑库，避免污染 db0 的真实会话/计数，
# 同时可以使用与线上完全同名的键结构，量到的字节数即生产结构的真实占用。
BENCHMARK_REDIS_DB = int(os.environ.get("REVOKE_BENCH_DB", "1"))
