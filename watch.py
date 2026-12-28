"""撤回前转发捕获：监听目标超级群，把管理员发的媒体原样转发进「收藏」。

设计见 docs/plans/撤回前转发捕获方案.md（v2）。本模块只负责
「判定 → 相册缓冲 → 转发 → 记账 → 对账」，下载/入库交给现有 tg_saver 增量扫描。

线程模型：
- TDLib 接收线程在 td_engine 里，通过 subscribe_updates() 把 update 投递到本模块的 loop；
- 本模块跑在自己的常驻 asyncio loop（watch_thread() 创建的专用线程）。
"""

from __future__ import annotations

import asyncio
import re
import sqlite3
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

import tg_saver as t
from td_engine import TdError, TdFloodWait, TdMessage, sender_user_id

# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #
DEFAULTS = {
    "enabled": False,
    "target_chat_id": 0,
    "target_title": "",            # 仅展示用：群名（保存配置时由 getChat 回填）
    "sender_allow": [],
    "sender_labels": {},           # 仅展示用：user_id → 显示名
    "media_kinds": ["video", "photo", "document", "audio", "voice", "animation"],
    "album_strategy": "slide",     # slide | eager
    "album_window_ms": 2000,
    "album_hard_cap_ms": 10000,
    "dry_run": True,
    "send_copy": False,
    "max_forwards_per_minute": 20,
    "forward_gap_ms": 1000,
    "retry_delays_s": [1, 2],
    "windows": ["19:30", "21:00", "23:00", "00:00", "01:00"],
    "reconcile_delay_min": 30,
}


class WatchConfigError(RuntimeError):
    """watch 配置不可用（缺 target_chat_id、群不存在、未登录等）。"""


def normalize_config(raw: dict | None) -> dict:
    """把 config.json 里的 watch 段补全为完整配置；非法值直接报错而不是静默降级。"""
    cfg = dict(DEFAULTS)
    cfg.update(raw or {})
    try:
        cfg["target_chat_id"] = int(cfg.get("target_chat_id") or 0)
    except (TypeError, ValueError):
        raise WatchConfigError("watch.target_chat_id 必须是整数")
    allow = cfg.get("sender_allow") or []
    if not isinstance(allow, list):
        raise WatchConfigError("watch.sender_allow 必须是数组")
    cfg["sender_allow"] = [int(x) for x in allow]
    # 下面两项只为页面展示，不影响判定；坏值按空处理，不值得让整个配置不可用
    cfg["target_title"] = str(cfg.get("target_title") or "").strip()
    labels = cfg.get("sender_labels") or {}
    cfg["sender_labels"] = ({str(k): str(v) for k, v in labels.items()}
                            if isinstance(labels, dict) else {})
    if cfg["album_strategy"] not in ("slide", "eager"):
        raise WatchConfigError("watch.album_strategy 只能是 slide 或 eager")
    return cfg


def require_enabled(cfg: dict) -> None:
    """跑监听前的前置校验：缺哪项就明确报哪项，不要等运行时静默漏抓。"""
    if not cfg.get("target_chat_id"):
        raise WatchConfigError("watch.target_chat_id 未配置")
    if not cfg.get("sender_allow"):
        raise WatchConfigError("watch.sender_allow 为空：必须显式指定允许的发送者")


# --------------------------------------------------------------------------- #
# 群组 / 管理员标识解析（Web 配置页与命令行手填共用同一套规则）
# --------------------------------------------------------------------------- #
_TME_C_RE = re.compile(r"t\.me/c/(\d+)", re.IGNORECASE)
_TME_RE = re.compile(r"t\.me/([A-Za-z0-9_]{3,32})", re.IGNORECASE)
_USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{3,32}$")
_INT_RE = re.compile(r"^-?\d+$")


def parse_chat_ref(raw) -> int | str:
    """把用户输入解析成 chat_id(int) 或 @username(str)。

    接受：`-1001234567890`、`@xxx`、`xxx`、`https://t.me/xxx/45`、`https://t.me/c/1234567890/45`。
    邀请链接（t.me/+xxxx、t.me/joinchat/xxx）无法通过 TDLib 反查，明确拒绝而不是猜。
    """
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    s = str(raw or "").strip()
    if not s:
        raise WatchConfigError("群组标识不能为空：请填 chat_id、@用户名 或 t.me 链接")
    if _INT_RE.match(s):
        return int(s)
    low = s.lower()
    m = _TME_C_RE.search(s)
    if m:
        # t.me/c/<内部 id> 对应超级群 chat_id = -100<内部 id>
        return int(f"-100{m.group(1)}")
    if "t.me/+" in low or "joinchat" in low:
        raise WatchConfigError("邀请链接无法反查群 ID，请改用群的 chat_id 或 @用户名")
    m = _TME_RE.search(s)
    if m:
        return "@" + m.group(1)
    if s.startswith("@"):
        name = s[1:]
        if not _USERNAME_RE.match(name):
            raise WatchConfigError(f"用户名不合法：{s}")
        return "@" + name
    if _USERNAME_RE.match(s):
        return "@" + s
    raise WatchConfigError(f"无法识别的群组标识：{s}")


def parse_user_ref(raw) -> int | str:
    """把用户输入解析成 user_id(int) 或 @username(str)。"""
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    s = str(raw or "").strip()
    if not s:
        raise WatchConfigError("管理员标识不能为空")
    if s.isdigit():
        return int(s)
    m = _TME_RE.search(s)
    if m:
        return "@" + m.group(1)
    if s.startswith("@"):
        name = s[1:]
        if not _USERNAME_RE.match(name):
            raise WatchConfigError(f"用户名不合法：{s}")
        return "@" + name
    if _USERNAME_RE.match(s):
        return "@" + s
    raise WatchConfigError(f"无法识别的管理员标识：{s}（user_id 或 @用户名）")


def split_refs(raw) -> list[str]:
    """把文本（逗号/分号/空白分隔）或数组统一拆成标识列表。"""
    if raw is None:
        return []
    if isinstance(raw, (list, tuple, set)):
        parts = [str(x) for x in raw]
    else:
        parts = re.split(r"[,，;；\s]+", str(raw))
    return [p for p in (x.strip() for x in parts) if p]



# --------------------------------------------------------------------------- #
# 台账（全局 watch.sqlite，与媒体库无关，不随库迁移）
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS watch_hits (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id       INTEGER NOT NULL,
    source_msg_id INTEGER NOT NULL,
    sender_id     INTEGER,
    kind          TEXT,
    file_size     INTEGER,
    album_id      INTEGER,
    status        TEXT NOT NULL,   -- pending/forwarded/dry_run/failed/missed
    reason        TEXT,
    file_name     TEXT,            -- 原始文件名（对账详情展示用）
    unique_id     TEXT,            -- Telegram file_unique_id（与库内判重对齐）
    created_at    TEXT,
    updated_at    TEXT,
    UNIQUE(chat_id, source_msg_id)
);
CREATE INDEX IF NOT EXISTS idx_watch_hits_created ON watch_hits(created_at);
CREATE TABLE IF NOT EXISTS watch_forwards (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    source_chat_id INTEGER NOT NULL,
    source_msg_id  INTEGER NOT NULL,
    saved_msg_id   INTEGER,
    album_id       INTEGER,
    batch_id       TEXT,
    status         TEXT NOT NULL,   -- forwarded/failed
    attempts       INTEGER DEFAULT 0,
    error          TEXT,
    created_at     TEXT,
    updated_at     TEXT,
    UNIQUE(source_chat_id, source_msg_id)
);
CREATE INDEX IF NOT EXISTS idx_watch_forwards_created ON watch_forwards(created_at);
CREATE TABLE IF NOT EXISTS watch_reconcile (
    key       TEXT PRIMARY KEY,     -- <date>@<HH:MM>
    checked_at TEXT,
    result    TEXT,
    duplicates INTEGER              -- 对账时刻（增量下载之前）的「库里已存在」快照
);
"""

STATUS_PENDING = "pending"
STATUS_FORWARDED = "forwarded"
STATUS_DRY_RUN = "dry_run"
STATUS_FAILED = "failed"
STATUS_MISSED = "missed"
BLOCK_SENDER = "blocked_sender"
BLOCK_KIND = "blocked_kind"
BLOCK_EMPTY = "blocked_empty"

# 拦截类记录不再入库；老台账里可能残留这些行，所有查询一律排除。
BLOCKED_PREFIX = "blocked_"
HIT_STATUSES = (STATUS_PENDING, STATUS_FORWARDED, STATUS_DRY_RUN)


class WatchLedger:
    """watch_hits / watch_forwards 两个账本表的读写（唯一约束承担 I2 去重）。"""

    def __init__(self, path: Path | str, clock=None) -> None:
        self.path = Path(path)
        # 时间戳来源可注入：生产用本机时间，测试用可控时钟。
        # 必须与 Watcher 的 wall_clock 同源，否则对账区间与记录时间会对不上。
        self.clock = clock or datetime.now
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # 台账会被监听线程（watch-loop）与命令/主线程共用，连接必须跨线程可用；
        # 所有读写都过 self._lock，串行化由锁保证（check_same_thread 只是 Python 的保险丝）。
        self.conn = sqlite3.connect(str(self.path), timeout=10, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        try:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
        except sqlite3.DatabaseError:
            pass
        self.conn.executescript(SCHEMA)
        self._migrate_columns()
        self.conn.commit()
        self._lock = threading.Lock()

    def _migrate_columns(self) -> None:
        """老台账补列：file_name / unique_id / duplicates（CREATE TABLE IF NOT EXISTS
        不会改已存在的表）。"""
        cols = {r[1] for r in self.conn.execute("PRAGMA table_info(watch_hits)")}
        for name in ("file_name", "unique_id"):
            if name not in cols:
                self.conn.execute(f"ALTER TABLE watch_hits ADD COLUMN {name} TEXT")
        rec_cols = {r[1] for r in self.conn.execute("PRAGMA table_info(watch_reconcile)")}
        if "duplicates" not in rec_cols:
            self.conn.execute("ALTER TABLE watch_reconcile ADD COLUMN duplicates INTEGER")

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def _iso_now(self) -> str:
        return self.clock().astimezone().isoformat(timespec="seconds")

    # -- hits ------------------------------------------------------------ #
    def record_hit(self, chat_id: int, msg_id: int, *, status: str,
                   sender_id: int | None = None, kind: str | None = None,
                   file_size: int | None = None, album_id: int | None = None,
                   reason: str | None = None, file_name: str | None = None,
                   unique_id: str | None = None) -> bool:
        """写一条命中；已存在同 (chat_id, msg_id) 时返回 False（重复投递，直接丢弃）。"""
        now = self._iso_now()
        with self._lock:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO watch_hits(chat_id, source_msg_id, sender_id, kind,"
                " file_size, album_id, status, reason, file_name, unique_id,"
                " created_at, updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (chat_id, msg_id, sender_id, kind, file_size, album_id or None,
                 status, reason, file_name, unique_id, now, now))
            self.conn.commit()
            return cur.rowcount > 0

    def set_hit_status(self, chat_id: int, msg_id: int, status: str,
                       reason: str | None = None) -> None:
        with self._lock:
            self.conn.execute(
                "UPDATE watch_hits SET status=?, reason=COALESCE(?, reason), updated_at=?"
                " WHERE chat_id=? AND source_msg_id=?",
                (status, reason, self._iso_now(), chat_id, msg_id))
            self.conn.commit()

    def pending_msg_ids(self, chat_id: int, msg_ids: list[int]) -> list[int]:
        """给定源消息里仍处于 pending 的那些（用于「已撤回但未转发成功」判定）。"""
        if not msg_ids:
            return []
        marks = ",".join("?" * len(msg_ids))
        with self._lock:
            rows = self.conn.execute(
                f"SELECT source_msg_id FROM watch_hits WHERE chat_id=? AND status=?"
                f" AND source_msg_id IN ({marks})",
                [chat_id, STATUS_PENDING, *msg_ids]).fetchall()
        return [r["source_msg_id"] for r in rows]

    # -- forwards -------------------------------------------------------- #
    def record_forward(self, chat_id: int, msg_id: int, *, album_id: int | None,
                       batch_id: str, status: str, saved_msg_id: int | None = None,
                       attempts: int = 0, error: str | None = None) -> bool:
        """写转发账本；同 (chat_id, msg_id) 已存在时返回 False（不再转发，I2）。"""
        now = self._iso_now()
        with self._lock:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO watch_forwards(source_chat_id, source_msg_id,"
                " saved_msg_id, album_id, batch_id, status, attempts, error,"
                " created_at, updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (chat_id, msg_id, saved_msg_id, album_id or None, batch_id,
                 status, attempts, error, now, now))
            self.conn.commit()
            return cur.rowcount > 0

    def already_forwarded(self, chat_id: int, msg_id: int) -> bool:
        with self._lock:
            row = self.conn.execute(
                "SELECT 1 FROM watch_forwards WHERE source_chat_id=? AND source_msg_id=?"
                " AND status=?", (chat_id, msg_id, STATUS_FORWARDED)).fetchone()
        return row is not None

    def forwarded_saved_ids(self) -> set[int]:
        """所有已成功转发进收藏的消息 id（saved_msg_id）。

        清理页用：这些是每日资源的唯一副本，默认必须排除在可删清单外。
        """
        with self._lock:
            rows = self.conn.execute(
                "SELECT saved_msg_id FROM watch_forwards"
                " WHERE status=? AND saved_msg_id IS NOT NULL",
                (STATUS_FORWARDED,)).fetchall()
        return {int(r["saved_msg_id"]) for r in rows}

    def count_hits(self, start: datetime, end: datetime,
                   statuses: tuple[str, ...] = ()) -> int:
        sql = ("SELECT COUNT(*) AS n FROM watch_hits WHERE created_at>=? AND created_at<?"
               " AND status NOT LIKE 'blocked%'")
        args: list = [start.isoformat(), end.isoformat()]
        if statuses:
            sql += f" AND status IN ({','.join('?' * len(statuses))})"
            args.extend(statuses)
        with self._lock:
            row = self.conn.execute(sql, args).fetchone()
        return int(row["n"] if row else 0)

    def hits_between(self, start: datetime, end: datetime,
                     statuses: tuple[str, ...] = ()) -> list[sqlite3.Row]:
        sql = ("SELECT * FROM watch_hits WHERE created_at>=? AND created_at<?"
               " AND status NOT LIKE 'blocked%'")
        args: list = [start.isoformat(), end.isoformat()]
        if statuses:
            sql += f" AND status IN ({','.join('?' * len(statuses))})"
            args.extend(statuses)
        sql += " ORDER BY created_at"
        with self._lock:
            return self.conn.execute(sql, args).fetchall()

    # -- 统计（Web 采集页用） -------------------------------------------- #
    def window_stats(self, start: datetime, end: datetime) -> dict:
        """某时间窗内的汇总计数：用于「当前窗口采集状态」卡片（不再统计拦截）。"""
        sql = ("SELECT status, COUNT(*) AS n, COALESCE(SUM(file_size),0) AS bytes"
               " FROM watch_hits WHERE created_at>=? AND created_at<?"
               " AND status NOT LIKE 'blocked%' GROUP BY status")
        with self._lock:
            rows = self.conn.execute(sql, (start.isoformat(), end.isoformat())).fetchall()
            fwd = self.conn.execute(
                "SELECT COUNT(*) AS n FROM watch_forwards WHERE created_at>=?"
                " AND created_at<? AND status=?", (start.isoformat(), end.isoformat(),
                                                   STATUS_FORWARDED)).fetchone()
        by_status = {r["status"]: int(r["n"]) for r in rows}
        ok = sum(by_status.get(s, 0) for s in HIT_STATUSES)
        return {
            "hits": ok,
            "bytes": sum(int(r["bytes"] or 0) for r in rows
                         if r["status"] in HIT_STATUSES),
            "forwarded": int(fwd["n"] if fwd else 0),
            "failed": by_status.get(STATUS_FAILED, 0),
            "missed": by_status.get(STATUS_MISSED, 0),
            "by_status": by_status,
        }

    def aggregate_days(self, start: datetime, end: datetime) -> list[dict]:
        """按天聚合（本地时区），供历史趋势表。"""
        # created_at 是带时区偏移的 ISO 串，前 10 位即本地日期
        sql = ("SELECT substr(created_at,1,10) AS day, status, COUNT(*) AS n,"
               " COALESCE(SUM(file_size),0) AS bytes FROM watch_hits"
               " WHERE created_at>=? AND created_at<? AND status NOT LIKE 'blocked%'"
               " GROUP BY day, status")
        with self._lock:
            rows = self.conn.execute(sql, (start.isoformat(), end.isoformat())).fetchall()
        days: dict[str, dict] = {}
        for r in rows:
            d = days.setdefault(r["day"], {"date": r["day"], "hits": 0, "bytes": 0,
                                           "failed": 0, "missed": 0})
            st, n = r["status"], int(r["n"])
            if st in HIT_STATUSES:
                d["hits"] += n
                d["bytes"] += int(r["bytes"] or 0)
            elif st == STATUS_FAILED:
                d["failed"] += n
            elif st == STATUS_MISSED:
                d["missed"] += n
        return [days[k] for k in sorted(days, reverse=True)]

    def recent_hits(self, limit: int = 200, date: str | None = None) -> list[dict]:
        """最近的命中明细（可选按日期过滤），供历史列表；拦截记录不再展示。"""
        sql = "SELECT * FROM watch_hits WHERE status NOT LIKE 'blocked%'"
        args: list = []
        if date:
            sql += " AND substr(created_at,1,10)=?"
            args.append(date)
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(int(limit))
        with self._lock:
            rows = self.conn.execute(sql, args).fetchall()
        return [dict(r) for r in rows]

    def reconcile_status(self) -> list[dict]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM watch_reconcile ORDER BY checked_at DESC LIMIT 50"
            ).fetchall()
        return [dict(r) for r in rows]

    def last_hit(self) -> dict | None:
        """最近一条命中记录（Web 页判断「监听是否有产出」用）；拦截不入账。"""
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM watch_hits WHERE status NOT LIKE 'blocked%'"
                " ORDER BY id DESC LIMIT 1").fetchone()
        return dict(row) if row else None

    def has_data(self) -> bool:
        with self._lock:
            row = self.conn.execute(
                "SELECT 1 FROM watch_hits WHERE status NOT LIKE 'blocked%' LIMIT 1"
            ).fetchone()
        return row is not None

    # -- reconcile ------------------------------------------------------- #
    def reconcile_done(self, key: str) -> bool:
        with self._lock:
            row = self.conn.execute(
                "SELECT 1 FROM watch_reconcile WHERE key=?", (key,)).fetchone()
        return row is not None

    def mark_reconcile(self, key: str, result: str,
                       duplicates: int | None = None) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO watch_reconcile(key, checked_at, result, duplicates)"
                " VALUES(?,?,?,?)", (key, self._iso_now(), result, duplicates))
            self.conn.commit()


def _iso_now() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


# --------------------------------------------------------------------------- #
# 闸门判定
# --------------------------------------------------------------------------- #
@dataclass
class Decision:
    ok: bool
    reason: str = ""
    kind: str | None = None
    size: int | None = None
    album_id: int | None = None
    sender_id: int | None = None
    file_name: str | None = None
    unique_id: str | None = None


def decide(m: dict, cfg: dict) -> Decision:
    """闸门 ②③④：发送者白名单、内容类型、媒体存在性（闸门① chat_id 由调用方先判）。

    全部在本地内存完成，不产生任何网络请求。
    """
    uid = sender_user_id(m)
    if uid is None or uid not in cfg["sender_allow"]:
        return Decision(False, BLOCK_SENDER, sender_id=uid)
    msg = TdMessage(m)
    kind, _mime, _ext = t.classify(msg)
    if kind not in cfg["media_kinds"]:
        return Decision(False, BLOCK_KIND, kind=kind, sender_id=uid)
    size = msg.file.size if msg.file else None
    if not msg.file_id or not size:
        return Decision(False, BLOCK_EMPTY, kind=kind, size=size, sender_id=uid)
    album = int(m.get("media_album_id") or 0)
    name = msg.file.name if msg.file and msg.file.name else None
    return Decision(True, kind=kind, size=size, album_id=album or None,
                    sender_id=uid, file_name=name, unique_id=msg.unique_id)


# --------------------------------------------------------------------------- #
# 相册缓冲（slide：滑动窗口 + 硬上限；eager：逐条直发）
# --------------------------------------------------------------------------- #
@dataclass
class Batch:
    album_id: int | None
    items: list[dict] = field(default_factory=list)  # [{msg_id,size,kind}]

    @property
    def msg_ids(self) -> list[int]:
        return sorted(int(i["msg_id"]) for i in self.items)


class AlbumBuffer:
    """把同一 media_album_id 的消息攒成一批；纯内存、无 asyncio，便于离线单测。

    计时全部用调用方传入的毫秒时间戳，测试可完全控制时钟。
    """

    def __init__(self, strategy: str = "slide", window_ms: int = 2000,
                 hard_cap_ms: int = 10000) -> None:
        self.strategy = strategy
        self.window_ms = int(window_ms)
        self.hard_cap_ms = int(hard_cap_ms)
        self._groups: dict[int, dict] = {}  # album_id -> {items, first_ms, last_ms}

    def add(self, item: dict, now_ms: float) -> list[Batch]:
        """加入一条；返回「现在就该转发」的批次（eager / 非相册 / 命中硬上限时非空）。"""
        album = int(item.get("album_id") or 0)
        if self.strategy == "eager" or not album:
            return [Batch(album or None, [item])]
        g = self._groups.get(album)
        if g is None:
            g = {"items": [], "first_ms": now_ms, "last_ms": now_ms}
            self._groups[album] = g
        g["items"].append(item)
        g["last_ms"] = now_ms
        if now_ms - g["first_ms"] >= self.hard_cap_ms:
            return [self._pop(album)]
        return []

    def pop_due(self, now_ms: float) -> list[Batch]:
        """返回所有到期的批次：组尾静默满窗口，或自首条起满硬上限。"""
        out: list[Batch] = []
        for album, g in list(self._groups.items()):
            if (now_ms - g["last_ms"] >= self.window_ms
                    or now_ms - g["first_ms"] >= self.hard_cap_ms):
                out.append(self._pop(album))
        return out

    def pop_all(self) -> list[Batch]:
        out = [self._pop(a) for a in list(self._groups)]
        return out

    def pending_albums(self) -> int:
        return len(self._groups)

    def remove_msg(self, msg_id: int) -> bool:
        """从缓冲中摘掉一条（源消息被撤回时用，避免撤回后还去转发）。"""
        for album, g in self._groups.items():
            kept = [i for i in g["items"] if int(i["msg_id"]) != int(msg_id)]
            if len(kept) != len(g["items"]):
                if kept:
                    g["items"] = kept
                else:
                    self._groups.pop(album, None)
                return True
        return False

    def _pop(self, album: int) -> Batch:
        g = self._groups.pop(album)
        return Batch(album, list(g["items"]))


# --------------------------------------------------------------------------- #
# 转发限速与重试
# --------------------------------------------------------------------------- #
class ForwardGate:
    """两次 forward 之间留间隔、每分钟不超过 N 次；封住「脉冲式连发」的限流风险。"""

    def __init__(self, gap_ms: int = 1000, max_per_min: int = 20,
                 clock_ms=None, sleeper=None) -> None:
        self.gap_ms = int(gap_ms)
        self.max_per_min = int(max_per_min or 20)
        self._clock_ms = clock_ms or (lambda: asyncio.get_running_loop().time() * 1000)
        self._sleep = sleeper or asyncio.sleep
        self._last_ms: float | None = None
        self._stamps: list[float] = []

    async def acquire(self) -> None:
        now = self._clock_ms()
        if self._last_ms is not None:
            wait = (self.gap_ms - (now - self._last_ms)) / 1000.0
            if wait > 0:
                await self._sleep(wait)
                now = self._clock_ms()
        self._stamps = [s for s in self._stamps if now - s < 60000]
        if len(self._stamps) >= self.max_per_min:
            wait = (60000 - (now - self._stamps[0])) / 1000.0
            if wait > 0:
                await self._sleep(wait)
                now = self._clock_ms()
        self._stamps.append(now)
        self._last_ms = now


# --------------------------------------------------------------------------- #
# 监听器
# --------------------------------------------------------------------------- #
WATCH_LOG_NAME = "watch.log"


class Watcher:
    """订阅 update → 判定 → 缓冲 → 转发 → 记账；同时负责窗口对账与告警。"""

    def __init__(self, engine, cfg: dict, ledger: WatchLedger, *,
                 out_dir: Path | str | None = None,
                 clock_ms=None, wall_clock=None,
                 gate: ForwardGate | None = None, on_alarm=None,
                 on_reconcile=None, on_reconcile_report=None,
                 log: bool = True) -> None:
        self.engine = engine
        self.cfg = cfg
        self.ledger = ledger
        self.dry_run = bool(cfg.get("dry_run", True))
        self.out_dir = Path(out_dir) if out_dir else t.BASE_DIR
        self._clock_ms = clock_ms or (lambda: _monotonic_ms())
        self._wall = wall_clock or (lambda: datetime.now())
        self.gate = gate if gate is not None else ForwardGate(
            gap_ms=cfg["forward_gap_ms"], max_per_min=cfg["max_forwards_per_minute"])
        self.on_alarm = on_alarm
        self.on_reconcile = on_reconcile
        self.on_reconcile_report = on_reconcile_report
        self.log_enabled = log
        self.buffer = AlbumBuffer(cfg["album_strategy"], cfg["album_window_ms"],
                                 cfg["album_hard_cap_ms"])
        self._last_used: dict[int, float] = {}
        self._forwarded: dict[int, float] = {}
        self._batch_seq = 0
        # 对账起点：早于该时刻的窗口不判「零命中」（否则每次启动都误报历史窗口）
        self._started_at = self._wall()
        # 供 Web 采集页展示的运行时状态
        self.last_alarm: str | None = None
        self.forward_fail_count = 0

    def snapshot(self) -> dict:
        """运行时状态快照（Web 采集页轮询用）；纯读，不加锁、不阻塞。"""
        now = self._wall()
        return {
            "started_at": self._started_at.isoformat(timespec="seconds"),
            "now": now.isoformat(timespec="seconds"),
            "dry_run": self.dry_run,
            "target_chat_id": self.cfg.get("target_chat_id"),
            "sender_allow": list(self.cfg.get("sender_allow") or []),
            "album_strategy": self.cfg.get("album_strategy"),
            "windows": list(self.cfg.get("windows") or []),
            "reconcile_delay_min": self.cfg.get("reconcile_delay_min"),
            "buffered_albums": self.buffer.pending_albums(),
            "last_alarm": self.last_alarm,
            "forward_fail_count": self.forward_fail_count,
        }

    # -- 告警 ------------------------------------------------------------ #
    def alarm(self, message: str) -> None:
        line = f"{_iso_now()} [ALARM] {message}"
        self.last_alarm = f"{line}"
        if self.log_enabled:
            try:
                self.out_dir.mkdir(parents=True, exist_ok=True)
                with (self.out_dir / WATCH_LOG_NAME).open("a", encoding="utf-8") as fh:
                    fh.write(line + "\n")
            except OSError:
                pass
        if self.on_alarm:
            try:
                self.on_alarm(message)
            except Exception:
                pass

    # -- 启动自检 -------------------------------------------------------- #
    async def startup_check(self) -> dict:
        """getChat 校验目标群：配置写错立刻报错，同时把 chat 载入本地库（否则收不到 update）。"""
        chat_id = self.cfg["target_chat_id"]
        try:
            chat = await self.engine.request({"@type": "getChat", "chat_id": chat_id})
        except TdError as exc:
            raise WatchConfigError(
                f"getChat({chat_id}) 失败：{exc}；请核对 watch.target_chat_id") from exc
        ctype = ((chat.get("type") or {}).get("@type") or "")
        if ctype != "chatTypeSupergroup":
            raise WatchConfigError(
                f"目标 {chat_id} 不是超级群（{ctype or '未知'}）")
        return chat

    # -- 消息入口 -------------------------------------------------------- #
    async def handle_update(self, update: dict) -> None:
        t_type = update.get("@type")
        if t_type == "updateNewMessage":
            m = update.get("message") or {}
            await self.handle_new_message(int(m.get("chat_id") or 0), m)
        elif t_type == "updateDeleteMessages":
            await self.handle_delete(
                int(update.get("chat_id") or 0),
                [int(x) for x in update.get("message_ids") or []],
                bool(update.get("is_permanent")))

    async def handle_new_message(self, chat_id: int, m: dict) -> None:
        """闸门①（chat_id 精确匹配）→ 判定 → 记账 → 入缓冲；到期批次立即转发。"""
        if chat_id != self.cfg["target_chat_id"]:
            return  # 其他会话：不留痕、不发请求（I1）
        msg_id = int(m.get("id") or 0)
        if not msg_id:
            return
        d = decide(m, self.cfg)
        if not d.ok:
            return  # 拦截不记账、不入库、不展示（只影响当前消息，不影响对账）
        status = STATUS_DRY_RUN if self.dry_run else STATUS_PENDING
        if not self.ledger.record_hit(chat_id, msg_id, status=status, sender_id=d.sender_id,
                                      kind=d.kind, file_size=d.size, album_id=d.album_id,
                                      file_name=d.file_name, unique_id=d.unique_id):
            return  # 重复投递（I2），不入缓冲
        item = {"msg_id": msg_id, "size": d.size, "kind": d.kind,
                "album_id": d.album_id}
        now = self._clock_ms()
        ready = self.buffer.add(item, now)
        await self._forward_batches(ready)

    async def handle_delete(self, chat_id: int, msg_ids: list[int],
                            is_permanent: bool) -> None:
        """源消息被撤回：只更新账本用于对账，不做任何补偿（I3 的判定依据之一）。"""
        if chat_id != self.cfg["target_chat_id"] or not msg_ids:
            return
        missed = self.ledger.pending_msg_ids(chat_id, msg_ids)
        for mid in missed:
            self.buffer.remove_msg(mid)  # 已撤回的不再转发（否则会因源丢失而失败）
            self.ledger.set_hit_status(chat_id, mid, STATUS_MISSED,
                                       "消息已撤回但未转发成功")
        if missed:
            self.alarm(f"抢窗口失败：{len(missed)} 条消息在转发前已被撤回 "
                       f"(msg_id={missed[:10]})")

    # -- 定时驱动 -------------------------------------------------------- #
    async def tick(self) -> None:
        """定期调用：把到期的相册批次发出去。"""
        await self._forward_batches(self.buffer.pop_due(self._clock_ms()))

    async def flush(self) -> None:
        """退出前把缓冲里剩下的批次发完（不再等窗口）。"""
        await self._forward_batches(self.buffer.pop_all())

    # -- 转发 ------------------------------------------------------------ #
    async def _forward_batches(self, batches: list[Batch]) -> None:
        for batch in batches:
            await self._forward_one(batch)

    async def _forward_one(self, batch: Batch) -> None:
        # 逐条去重：失败重试或重复投递时，只转还没成功过的
        todo = [i for i in batch.items
                if not self.ledger.already_forwarded(self.cfg["target_chat_id"],
                                                     int(i["msg_id"]))]
        if not todo:
            return
        if self.dry_run:
            return  # I4：dry-run 绝不发写请求；hits 已是 dry_run 状态
        self._batch_seq += 1
        batch_id = f"b{self._batch_seq:06d}"
        msg_ids = sorted(int(i["msg_id"]) for i in todo)
        chat_id = self.cfg["target_chat_id"]
        saved_chat = await self.engine.saved_chat_id()
        last_exc: Exception | None = None
        for attempt in range(1, 4):  # 最多 3 次
            await self.gate.acquire()
            try:
                resp = await self.engine.request({
                    "@type": "forwardMessages",
                    "chat_id": saved_chat,
                    "from_chat_id": chat_id,
                    "message_ids": msg_ids,
                    "options": {"@type": "messageSendOptions",
                                "disable_notification": True},
                    "send_copy": bool(self.cfg.get("send_copy", False)),
                    "remove_caption": False,
                }, timeout=60)
                msgs = resp.get("messages") or []
                for item, new_msg in zip(todo, msgs):
                    src = int(item["msg_id"])
                    saved_id = int((new_msg or {}).get("id") or 0) or None
                    self.ledger.record_forward(chat_id, src, album_id=batch.album_id,
                                               batch_id=batch_id,
                                               status=STATUS_FORWARDED,
                                               saved_msg_id=saved_id, attempts=attempt)
                    self.ledger.set_hit_status(chat_id, src, STATUS_FORWARDED)
                self._mark_used(batch.album_id)
                return
            except TdFloodWait as exc:
                last_exc = exc
                await asyncio.sleep(min(max(int(exc.seconds), 1), 30))
            except TdError as exc:
                last_exc = exc
                delays = self.cfg.get("retry_delays_s") or [1, 2]
                wait = delays[min(attempt - 1, len(delays) - 1)]
                await asyncio.sleep(wait)
            except (asyncio.TimeoutError, OSError) as exc:
                last_exc = exc
                await asyncio.sleep(1)
        # 三次都失败：记账 + 告警（不静默）
        err = str(last_exc) if last_exc else "unknown"
        for item in todo:
            src = int(item["msg_id"])
            self.ledger.record_forward(chat_id, src, album_id=batch.album_id,
                                       batch_id=batch_id, status=STATUS_FAILED,
                                       attempts=3, error=err)
            self.ledger.set_hit_status(chat_id, src, STATUS_FAILED, err)
        self.alarm(f"转发失败（已重试 3 次）：{len(todo)} 条 msg_id={msg_ids[:10]}，"
                   f"原因：{err}")
        self.forward_fail_count += len(todo)

    def _mark_used(self, album_id: int | None) -> None:
        if album_id:
            self._last_used[int(album_id)] = self._clock_ms()

    # -- 对账 ------------------------------------------------------------ #
    def due_reconcile_keys(self) -> list[tuple[str, datetime, str]]:
        """返回此刻应当对账、且尚未对账的 (key, 窗口起点, 窗口标签)。

        规则：每个窗口取「最近一次已开始的窗口」，只有当它开始满 delay 分钟才判。
        未满 delay 时**不**回退到前一天的同一窗口（否则每天开机会误报一堆历史窗口）。
        监听启动之前、且窗口内零命中的窗口跳过——那时没在听，零命中没有意义；
        但启动前已有真实命中的窗口仍要对账（否则进程重启会漏掉重启前最后一个窗口）。
        """
        now = self._wall()
        delay = int(self.cfg.get("reconcile_delay_min", 30))
        out: list[tuple[str, datetime, str]] = []
        for label in self.cfg.get("windows") or []:
            try:
                hh, mm = (int(x) for x in str(label).split(":"))
            except (ValueError, TypeError):
                continue
            start = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if start > now:  # 今天的这个窗口还没开始，取昨天的
                start -= timedelta(days=1)
            if start + timedelta(minutes=delay) > now:
                continue  # 还没到对账时刻
            if start < self._started_at and self.ledger.count_hits(
                    start, start + timedelta(minutes=delay)) == 0:
                # 监听启动前、且窗口内零命中的窗口：不对账、不告警
                # （启动前已有真实命中的窗口仍需对账，避免进程重启后漏账）
                continue
            key = f"{start.date().isoformat()}@{label}"
            if self.ledger.reconcile_done(key):
                continue
            out.append((key, start, label))
        return out

    def reconcile(self) -> list[str]:
        """执行到期窗口对账：零命中即告警；返回告警文本列表（供调用方展示）。

        顺序固定为：统计命中 → 补算「重复」快照 → 写对账记录 → 触发增量下载。
        判重必须跑在下载之前：下载会把本批命中写进库，事后再比对必然「全命中都重复」，
        历史窗口的重复数就永久失真了。
        """
        alerts: list[str] = []
        delay = int(self.cfg.get("reconcile_delay_min", 30))
        checked: list[tuple[str, datetime, str, dict]] = []
        for key, start, label in self.due_reconcile_keys():
            end = start + timedelta(minutes=delay)
            n = self.ledger.count_hits(start, end, HIT_STATUSES)
            stats = self.ledger.window_stats(start, end)
            row = {"label": label, "start": start, "end": end,
                   "hits": n, "duplicates": 0,
                   "failed": stats.get("failed", 0),
                   "missed": stats.get("missed", 0)}
            checked.append((key, start, label, row))

        # 判重在下单之前：调用方扫库补算「库里已存在」条数（很快），随后落成快照。
        rows = [row for _key, _start, _label, row in checked]
        if rows and self.on_reconcile_report is not None:
            try:
                self.on_reconcile_report(rows)
            except Exception as exc:  # 通知/判重失败不能影响对账本身
                self.alarm(f"对账判重异常：{exc}")

        for key, start, _label, row in checked:
            if row["hits"] == 0:
                msg = (f"{row['label']} 窗口零命中（{start.strftime('%m-%d %H:%M')} 起 "
                       f"{delay} 分钟内没有可转发的资源）")
                self.alarm(msg)
                alerts.append(msg)
                self.ledger.mark_reconcile(key, "zero", duplicates=row["duplicates"])
            else:
                self.ledger.mark_reconcile(key, f"ok({row['hits']})",
                                           duplicates=row["duplicates"])

        if checked and self.on_reconcile is not None:
            try:
                self.on_reconcile(len(checked))
            except Exception as exc:  # 回调失败不能影响对账本身
                self.alarm(f"对账后置任务异常：{exc}")
        return alerts


# --------------------------------------------------------------------------- #
# 常驻线程与运行入口
# --------------------------------------------------------------------------- #
def _monotonic_ms() -> float:
    import time
    return time.monotonic() * 1000.0


UPDATE_TYPES = ("updateNewMessage", "updateDeleteMessages")


class WatchService:
    """把 Watcher 挂到专用线程的常驻 loop 上，并管理订阅生命周期。"""

    def __init__(self, engine, cfg: dict, ledger: WatchLedger, **kwargs) -> None:
        self.engine = engine
        self.cfg = cfg
        self.ledger = ledger
        self.kwargs = kwargs
        self.watcher: Watcher | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._stop: asyncio.Event | None = None
        self._queue: asyncio.Queue | None = None
        self._token: int | None = None
        self._ready = threading.Event()
        self._error: Exception | None = None

    # 由 TDLib 接收线程调用：只做「塞队列」，不阻塞
    def _push(self, update: dict) -> None:
        loop, q = self.loop, self._queue
        if loop is None or q is None:
            return
        try:
            loop.call_soon_threadsafe(q.put_nowait, update)
        except RuntimeError:
            pass

    def start(self, *, wait_ready: float = 30.0) -> None:
        """起线程；启动自检失败会在 wait_ready 内通过异常抛出。"""
        self._thread = threading.Thread(target=self._run, name="watch-loop", daemon=True)
        self._thread.start()
        if not self._ready.wait(wait_ready):
            raise WatchConfigError("监听器启动超时（未完成 getChat 自检）")
        if self._error:
            raise self._error

    @property
    def running(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    def snapshot(self) -> dict:
        """聚合服务层状态 + Watcher 运行时快照（Web 页调用）。"""
        base = {"running": self.running,
                "error": str(self._error) if self._error else None,
                "subscribed": self._token is not None}
        if self.watcher is not None:
            base.update(self.watcher.snapshot())
        return base

    def _run(self) -> None:
        loop = asyncio.new_event_loop()
        self.loop = loop
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._main())
        except Exception as exc:  # 启动失败：把异常交回 start()
            self._error = exc
            self._ready.set()
        finally:
            try:
                loop.run_until_complete(loop.shutdown_asyncgens())
            except Exception:
                pass
            loop.close()

    async def _main(self) -> None:
        self.watcher = Watcher(self.engine, self.cfg, self.ledger, **self.kwargs)
        await self.watcher.startup_check()          # 配置写错：这里立刻失败
        self._queue = asyncio.Queue()
        self.loop = asyncio.get_running_loop()
        self._stop = asyncio.Event()
        self._token = self.engine.subscribe_updates(UPDATE_TYPES, self.loop, self._push)
        self._ready.set()
        try:
            await asyncio.gather(self._consume(), self._ticker(), self._reconciler())
        finally:
            if self._token is not None:
                self.engine.unsubscribe_updates(self._token)
            await self.watcher.flush()

    async def _consume(self) -> None:
        while not self._stop.is_set():
            try:
                update = await asyncio.wait_for(self._queue.get(), timeout=0.5)
            except asyncio.TimeoutError:
                continue
            try:
                await self.watcher.handle_update(update)
            except Exception as exc:  # 单条 update 出错不能拖垮整个监听
                self.watcher.alarm(f"处理 update 异常：{exc}")

    async def _ticker(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=0.2)
            except asyncio.TimeoutError:
                pass
            await self.watcher.tick()

    async def _reconciler(self) -> None:
        while not self._stop.is_set():
            try:
                self.watcher.reconcile()
            except Exception as exc:
                self.watcher.alarm(f"对账异常：{exc}")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=60)
            except asyncio.TimeoutError:
                pass

    def stop(self, timeout: float = 10.0) -> None:
        loop, stop_evt = self.loop, self._stop
        if loop is not None and stop_evt is not None:
            try:
                loop.call_soon_threadsafe(stop_evt.set)
            except RuntimeError:
                pass
        if self._thread:
            self._thread.join(timeout=timeout)


# --------------------------------------------------------------------------- #
# 观察期报告
# --------------------------------------------------------------------------- #
def format_report(ledger: WatchLedger, date: str,
                  windows: list[str] | None = None) -> str:
    """把某天的采集明细打成人类可读的报告（--watch-report）。拦截不入账，不再出现。"""
    day = datetime.fromisoformat(date)
    start = day.replace(hour=0, minute=0, second=0, microsecond=0)
    end = start + timedelta(days=1)
    rows = ledger.hits_between(start, end)
    lines: list[str] = []
    ok = bad = 0
    for r in rows:
        ts = str(r["created_at"])[11:19]
        size = t.human(r["file_size"]) if r["file_size"] else "——"
        album = f"album:{r['album_id']}" if r["album_id"] else "——"
        if r["status"] in HIT_STATUSES:
            ok += 1
            note = {"forwarded": "【已转发到收藏】",
                    "pending": "【待转发】",
                    "dry_run": "【转发到收藏】(dry-run 未执行)"}[r["status"]]
        else:
            bad += 1
            note = {
                STATUS_MISSED: "【已撤回且未转发成功】",
                STATUS_FAILED: "【转发失败】",
            }.get(r["status"], f"【{r['status']}】")
        name = r["file_name"] or "——"
        lines.append(f"{ts}  user:{r['sender_id'] or '?'}  "
                     f"{r['kind'] or '——':8s} {size:>8s}  {album:14s}  {name}  {note}")
    lines.append("")
    lines.append(f"合计：命中 {ok} 条 / 异常 {bad} 条")
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# 接入检测：目标群 + 白名单成员 + 群内最新一条消息
#
# 只读：getChat / getSupergroup / getChatHistory / getUser / getChatMember，
# 不发任何写请求，也不动台账。目的是「保存配置前先证明这条路走得通」：
#   ① 群能访问且是超级群；② 能读到最新消息；③ 白名单用户确实在群内（是否管理员只提示）；
#   ④ 最新那条消息的发送者形态（匿名发言会被闸门②挡下）能否被采到。
# --------------------------------------------------------------------------- #
MEMBER_STATUS_LABEL = {
    "chatMemberStatusCreator": "创建者",
    "chatMemberStatusAdministrator": "管理员",
    "chatMemberStatusMember": "成员",
    "chatMemberStatusRestricted": "受限成员",
    "chatMemberStatusLeft": "不在群内",
    "chatMemberStatusBanned": "已封禁",
}


def _username_of(obj: dict | None) -> str:
    """TDLib 的 username 有两种形状：老字段 username，新的 usernames.editable_username。"""
    if not obj:
        return ""
    names = obj.get("usernames") or {}
    return names.get("editable_username") or obj.get("username") or ""


def user_display_name(user: dict | None) -> str:
    if not user:
        return ""
    name = " ".join(x for x in ((user.get("first_name") or ""),
                                (user.get("last_name") or "")) if x).strip()
    return name or _username_of(user) or str(user.get("id") or "")


async def resolve_chat(engine, ref) -> dict:
    """chat_id 直接 getChat；@username 先 searchPublicChat。"""
    if isinstance(ref, int):
        return await engine.request({"@type": "getChat", "chat_id": ref})
    return await engine.request(
        {"@type": "searchPublicChat", "username": str(ref).lstrip("@")})


async def resolve_user(engine, ref) -> tuple[int, dict]:
    """user_id 直接 getUser；@username 先 searchPublicChat 拿私聊 chat（其 id 即 user_id）。"""
    if isinstance(ref, int):
        user = await engine.request({"@type": "getUser", "user_id": ref})
        return int(user.get("id") or ref), user
    username = str(ref).lstrip("@")
    chat = await engine.request({"@type": "searchPublicChat", "username": username})
    ctype = (chat.get("type") or {}).get("@type") or ""
    if ctype != "chatTypePrivate":
        raise TdError(-1, f"{ref} 不是用户账号（{ctype or '未知类型'}）")
    uid = int(chat.get("id") or 0)
    if not uid:
        raise TdError(-1, f"无法解析用户 {ref}")
    user = await engine.request({"@type": "getUser", "user_id": uid})
    return uid, user


# getChatMember 里「明确不在群」的错误码（TDLib 的 message 形如
# "400: USER_NOT_PARTICIPANT" / "Participant not found"）
_NOT_IN_CHAT_ERRORS = ("USER NOT PARTICIPANT", "PARTICIPANT NOT FOUND",
                       "PARTICIPANT ID INVALID")


def _not_in_chat_error(exc: Exception) -> bool:
    text = str(exc).upper().replace("_", " ")
    return any(k in text for k in _NOT_IN_CHAT_ERRORS)


def member_query_error(exc: Exception) -> tuple[str, bool]:
    """把 getChatMember 的失败分成「明确不在群」「采集账号无权查成员」「其他原因」。

    超级群的 channels.getParticipant 要求调用方是群管理员：采集账号不是管理员时，
    无论被查的 @Banji02 / @Banji8 是不是管理员，都会回 CHAT_ADMIN_REQUIRED。
    采集主链路（监听 + 转发）并不调用 getChatMember，所以这类错误只作警告、
    不拦配置保存；要真正核验白名单身份/权限，需把采集账号设为群管理员。
    """
    if "CHAT_ADMIN_REQUIRED" in str(exc).upper():
        return ("采集账号不是该群管理员，Telegram 拒绝查询成员身份/权限"
                "（与白名单成员本身是否管理员无关）；"
                "采集转发不受影响，如需核验身份请给采集账号授予管理员权限"), True
    if _not_in_chat_error(exc):
        return f"不在群内：{exc}", False
    return f"查询成员身份失败：{exc}", False


def _member_verdict(member: dict | None) -> dict:
    """把 getChatMember 的 status 折算成「在不在群 / 是不是管理员 / 能不能删别人消息 / 能不能发言」。

    in_chat 为 True/False/None：None 表示该状态无法判定（例如 restricted 未带 is_member）。
    """
    st = (member or {}).get("status") or {}
    stype = st.get("@type") or ""
    rights = st.get("rights") or {}
    perms = st.get("permissions") or {}
    is_admin = stype in ("chatMemberStatusAdministrator", "chatMemberStatusCreator")
    if stype in ("chatMemberStatusCreator", "chatMemberStatusAdministrator",
                 "chatMemberStatusMember"):
        in_chat = True
    elif stype == "chatMemberStatusRestricted":
        in_chat = st.get("is_member")
        in_chat = None if in_chat is None else bool(in_chat)
    elif stype in ("chatMemberStatusLeft", "chatMemberStatusBanned"):
        in_chat = False
    else:
        in_chat = None
    if stype == "chatMemberStatusCreator":
        can_delete, can_post = True, True
    elif stype == "chatMemberStatusAdministrator":
        can_delete = bool(rights.get("can_delete_messages"))
        can_post = bool(rights.get("can_post_messages"))
    elif stype == "chatMemberStatusRestricted":
        can_delete = False
        can_post = bool(perms.get("can_send_media_messages"))
    elif stype == "chatMemberStatusMember":
        can_delete = False
        can_post = None  # 取决于群默认权限，本地无法断定
    else:
        can_delete, can_post = False, False
    return {
        "status": MEMBER_STATUS_LABEL.get(stype, stype or "未知"),
        "status_type": stype,
        "in_chat": in_chat,
        "is_admin": is_admin,
        "can_delete_messages": can_delete,
        "can_post_messages": can_post,
        "anonymous": bool(st.get("is_anonymous")),
    }


def check_member_in_chat(member: dict | None) -> dict:
    """统一的「群内身份」判定，供页面「检测接入」和通知服务自检复用。

    返回 {"in_chat": True/False/None, "fatal": bool, "verdict": dict,
          "detail": str, "admin_hint": str|None}：
      - in_chat=True  → 必检项通过；非管理员只给 admin_hint 提示（非致命）
      - in_chat=False → fatal=True，判定「不在群内」，拦保存 / 自检判异常
      - in_chat=None  → fatal=False，无法判定（未知 status），仅提示
    """
    verdict = _member_verdict(member)
    detail = f"身份：{verdict['status']}"
    hint = None
    if verdict["in_chat"] is True and not verdict["is_admin"]:
        hint = ("在群内但不是管理员：只有管理员才有「发完即撤」的删除权限，"
                "采集转发不受影响")
    elif verdict["in_chat"] is None:
        hint = f"无法判定是否在群内（身份：{verdict['status']}）"
    return {
        "in_chat": verdict["in_chat"],
        "fatal": verdict["in_chat"] is False,
        "verdict": verdict,
        "detail": detail,
        "admin_hint": hint,
    }


async def search_chats(engine, query: str = "", limit: int = 20) -> list[dict]:
    """按名称搜索会话，只返回超级群（采集只支持超级群）。

    三条路依次尝试：本地索引 searchChats → 公开用户名 searchPublicChats → getChats。
    新拉的群往往还没同步到本地，所以不能只靠第一条。
    """
    query = (query or "").strip()
    limit = max(1, min(int(limit or 20), 50))
    seen: dict[int, dict] = {}

    async def add(chat_id, match: bool = True) -> None:
        cid = int(chat_id or 0)
        if not cid or cid in seen:
            return
        try:
            chat = await engine.request({"@type": "getChat", "chat_id": cid})
        except TdError:
            return
        if ((chat.get("type") or {}).get("@type")) != "chatTypeSupergroup":
            return
        title = chat.get("title") or ""
        if match and query and query.lower() not in title.lower():
            return
        lm = chat.get("last_message") or {}
        seen[cid] = {
            "id": cid,
            "title": title,
            "username": _username_of(chat),
            "protected": bool(chat.get("has_protected_content")),
            "last_message_date": (
                datetime.fromtimestamp(int(lm["date"]), tz=timezone.utc)
                .astimezone().isoformat(timespec="seconds")
                if lm.get("date") else None),
        }

    sources: list[dict] = []
    if query and query.lstrip("-").isdigit():
        # 直接给了 chat_id：只校验这一个，不做标题匹配
        await add(int(query), match=False)
        return list(seen.values())
    if query:
        sources.append({"@type": "searchChats", "query": query, "limit": limit})
        sources.append({"@type": "searchPublicChats", "query": query})
    else:
        sources.append({"@type": "getChats", "limit": limit})
    for req in sources:
        try:
            resp = await engine.request(req)
        except TdError:
            continue
        for cid in resp.get("chat_ids") or []:
            await add(cid)
            if len(seen) >= limit:
                break
        if len(seen) >= limit:
            break
    return sorted(seen.values(),
                  key=lambda c: c.get("last_message_date") or "",
                  reverse=True)[:limit]


async def describe_message(engine, m: dict) -> dict:
    """把一条 TDLib 消息压成「人能看懂的一行」，并给出闸门③④会怎么判。"""
    msg = TdMessage(m)
    kind, _mime, _ext = t.classify(msg)
    uid = sender_user_id(m)
    name = username = ""
    if uid:
        try:
            user = await engine.request({"@type": "getUser", "user_id": uid})
            name, username = user_display_name(user), _username_of(user)
        except TdError:
            pass
    text = (msg.message or "").strip()
    return {
        "id": int(m.get("id") or 0),
        "date": msg.date.astimezone().isoformat(timespec="seconds"),
        "sender_id": uid,
        "sender_name": name,
        "sender_username": username,
        "kind": kind,
        "size": msg.file.size if msg.file else None,
        "has_media": bool(msg.file_id),
        "content_type": msg.content_type,
        "text": text[:240],
    }


async def inspect_target(engine, chat_ref, sender_refs=()) -> dict:
    """检测「群 + 白名单成员」是否可采：返回结构化结果，页面直接渲染。

    checks 里 level=error 的失败项会让 ok=False（保存配置时应拦下来）；
    level=warn 只提示不拦截（例如不是管理员、管理员缺删消息权限、群禁止转发）。
    """
    out: dict = {
        "ok": False, "error": None,
        "input": {"target": str(chat_ref),
                  "senders": [str(x) for x in sender_refs]},
        "chat": None, "latest": None, "senders": [],
        "checks": [], "warnings": [],
    }

    def check(name: str, ok, detail: str = "", level: str = "error") -> None:
        out["checks"].append({"name": name, "ok": ok, "detail": detail,
                              "level": level})
        if ok is False and level == "warn":
            out["warnings"].append(f"{name}：{detail}".rstrip("："))

    # ① 群组本身
    try:
        chat = await resolve_chat(engine, chat_ref)
    except TdError as exc:
        out["error"] = f"无法访问群组 {chat_ref}：{exc}"
        check("群组可访问", False, str(exc))
        return out

    cid = int(chat.get("id") or 0)
    ctype = (chat.get("type") or {}).get("@type") or ""
    sg_id = (chat.get("type") or {}).get("supergroup_id")
    sg: dict = {}
    sgfull: dict = {}
    if sg_id:
        try:
            sg = await engine.request(
                {"@type": "getSupergroup", "supergroup_id": sg_id})
        except TdError:
            sg = {}
        try:
            sgfull = await engine.request(
                {"@type": "getSupergroupFullInfo", "supergroup_id": sg_id})
        except TdError:
            sgfull = {}

    is_sg = ctype == "chatTypeSupergroup"
    info = {
        "id": cid,
        "title": chat.get("title") or "",
        "type": ctype,
        "username": _username_of(sg) or _username_of(chat),
        "member_count": sg.get("member_count") or sgfull.get("member_count") or None,
        "protected": bool(chat.get("has_protected_content")),
        "is_supergroup": is_sg,
        "is_forum": bool(sg.get("is_forum")),
        "all_history": sg.get("is_all_history_available"),
        "description": (sgfull.get("description") or "")[:120],
    }
    out["chat"] = info
    check("群组可访问", True, f"{info['title'] or '(无标题)'} · {cid}")
    check("是超级群", is_sg,
          "" if is_sg else f"当前类型是 {ctype or '未知'}，采集只支持超级群")
    if info["protected"]:
        check("内容可转发", False,
              "群开启了「禁止保存/转发内容」，forwardMessages 会直接被拒", "warn")
    if info["all_history"] is False:
        check("历史开放", None,
              "未开放全量历史：新消息能收到，但补抓历史会受限", "info")

    # ② 群内最新一条消息
    try:
        resp = await engine.request({"@type": "getChatHistory", "chat_id": cid,
                                     "from_message_id": 0, "offset": 0,
                                     "limit": 1})
        msgs = resp.get("messages") or []
    except TdError as exc:
        msgs = []
        check("读取群消息", False, f"getChatHistory 失败：{exc}")
    if msgs:
        latest = await describe_message(engine, msgs[0])
        out["latest"] = latest
        sender_txt = latest.get("sender_name") or (
            "匿名/以群身份发言" if latest["sender_id"] is None
            else f"user:{latest['sender_id']}")
        check("读取最新消息", True,
              f"msg_id={latest['id']} · {sender_txt} · {latest['kind']}")
        if latest["sender_id"] is None:
            check("最新消息发送者形态", False,
                  "这条以群/匿名身份发出，闸门②只认 user_id，这类消息会被挡下", "warn")
    elif not any(c["name"] == "读取群消息" for c in out["checks"]):
        check("读取最新消息", False,
              "群内没有可读消息（空群，或当前账号无权查看历史）", "warn")

    # ③ 白名单成员：在群内是必检项，管理员身份只是提示
    for raw_ref in sender_refs:
        entry = {"input": str(raw_ref), "user_id": None, "name": "", "username": "",
                 "status": "", "status_type": "", "in_chat": None,
                 "is_admin": False,
                 "can_delete_messages": False, "can_post_messages": None,
                 "anonymous": False, "error": None, "query_limited": False}
        try:
            uid, user = await resolve_user(engine, raw_ref)
        except TdError as exc:
            entry["error"] = f"无法解析：{exc}"
            out["senders"].append(entry)
            check(f"白名单 {raw_ref}", False, entry["error"])
            continue
        entry.update(user_id=uid, name=user_display_name(user),
                     username=_username_of(user))
        member = None
        try:
            member = await engine.request({
                "@type": "getChatMember", "chat_id": cid,
                "member_id": {"@type": "messageSenderUser", "user_id": uid}})
        except TdError as exc:
            hint, query_limited = member_query_error(exc)
            entry["error"] = hint
            entry["query_limited"] = query_limited
        label = entry["name"] or entry["username"] or str(uid)

        if member is None:
            out["senders"].append(entry)
            check(f"白名单 {label}", False, entry["error"] or "无法确认群内身份",
                  "warn" if entry["query_limited"] else "error")
            continue

        verdict = check_member_in_chat(member)
        v = verdict["verdict"]
        entry.update({"in_chat": v["in_chat"], "status": v["status"],
                      "status_type": v["status_type"], "is_admin": v["is_admin"],
                      "can_delete_messages": v["can_delete_messages"],
                      "can_post_messages": v["can_post_messages"],
                      "anonymous": v["anonymous"]})
        out["senders"].append(entry)

        if verdict["in_chat"] is True:
            # 在群内即通过；非管理员只提示，不影响检测通过
            check(f"白名单 · {label}", True, verdict["detail"])
            if verdict["admin_hint"]:
                check(f"管理员身份 · {label}", False, verdict["admin_hint"], "warn")
        elif verdict["in_chat"] is None:
            check(f"白名单 · {label}", False, verdict["detail"] or "无法判定群内身份",
                  "warn")
        else:
            check(f"白名单 · {label}", False,
                  f"不在群内：{verdict['detail']}；该用户不在目标群内，采集不到其消息")

        if entry["is_admin"]:
            if entry["can_delete_messages"]:
                check(f"可删他人消息 · {label}", True, "已具备删除他人消息权限")
            else:
                check(f"可删他人消息 · {label}", False,
                      "管理员权限里没有「删除他人消息」，撤回前转发抢不到窗口", "warn")
        if entry["can_post_messages"] is False:
            check(f"可发言 · {label}", False, "当前没有发言权限，发不出资源", "warn")
        if entry["anonymous"]:
            check(f"匿名身份 · {label}", False,
                  "该成员以匿名身份发言：消息 sender_id 不是本人 user_id，"
                  "会被闸门②当「非白名单」挡下", "warn")

    # ④ 交叉核对：最新一条是不是白名单发的（仅供参考，不判定对错）
    allow_ids = {s["user_id"] for s in out["senders"] if s.get("user_id")}
    latest = out["latest"]
    if latest and latest.get("sender_id") and allow_ids:
        if latest["sender_id"] in allow_ids:
            check("最新消息来自白名单", True,
                  latest.get("sender_name") or str(latest["sender_id"]))
        else:
            check("最新消息来自白名单", None,
                  f"最新一条是 {latest.get('sender_name') or latest['sender_id']} 发的，"
                  f"不在白名单里（正常也可能如此）", "info")

    failed = [c for c in out["checks"] if c["ok"] is False and c["level"] == "error"]
    out["ok"] = not failed
    if failed:
        out["error"] = f"{failed[0]['name']}：{failed[0]['detail']}".rstrip("：")
    return out

