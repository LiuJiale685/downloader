#!/usr/bin/env python3
"""下载 Telegram「收藏」(Saved Messages) 中的全部内容。

用法:
    python tg_saver.py                # 下载全部并导出消息记录
    python tg_saver.py --limit 20     # 只处理最近的 20 条
    python tg_saver.py --only photo,video
    python tg_saver.py --no-media     # 只导出文本记录
    python tg_saver.py --login        # 仅登录并保存 session

首次运行会要求输入 api_id / api_hash（在 https://my.telegram.org 申请），
随后用手机号 + 验证码登录，凭据保存在本目录，之后免登录。
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import hashlib
import json
import mimetypes
import os
import shutil
import re
import sqlite3
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

try:
    import td_engine
    from td_engine import (DownloadAborted, TdError, TdFloodWait, TD_DB_DIR,  # noqa: F401
                           InstanceBusy, get_engine,
                           test_proxy)
except ImportError:
    sys.exit("缺少依赖，请先运行: pip install tdjson")

# 缩略图本地抽帧/门禁归媒体端（../media/thumbs.py），下载端只负责 L1 原生缩略图。

# 下载端本地存储层（纯本地、零 Telegram 依赖）。库/索引/路径/标签/缩略图/配置等
# 共享定义在 dl_store（冻结规则取自 contracts_dl），本模块按需重导出，
# 保证 t.* 调用点与单测引用零改动。见 docs/plans/媒体库剥离方案.md §10.3 阶段 0。
import dl_store as _store
from dl_store import (  # noqa: F401  （重导出：下载端 A 侧符号）
    DB_NAME, MEDIA_DB_NAME, MEDIA_DIR_NAME, THUMBS_DIR_NAME, THUMB_SUFFIX,
    KINDS, FILE_STATE_LOCAL, COLD_STATES,
    _FILES_INDEX_DDL, _FILES_DEDUP_INDEX_DDL,
    HASH_CHUNK, TAG_RE, MAX_PLAIN_TAG_LEN, INVALID_CHARS, _WIN_RESERVED,
    _FINGERPRINT_KINDS, _LIB_LOCK, DEFAULT_LIBRARY_NAME,
    thumb_file, thumbs_dir_of, thumb_path, has_thumb,
    sanitize, media_rel_path, extract_tags, resolve_tags,
    sha256_file, _migrate_files_table, open_a_db,
    _link_duplicate, lookup_duplicate, resolve_duplicate, _clone_as,
    index_file, index_text, is_remote_deleted,
    record_failed_download, clear_failed_download, backfill_failed_downloads,
    FAILED_RECORD_STATUSES,
    normalize_lib_path, default_library_path,
    library_out_dir, library_index_db_path, library_id_for_dir,
)

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = _store.CONFIG_PATH  # == BASE_DIR/config.json；此处在下载端可被测试 mock
MESSAGES_NAME = "messages.jsonl"
RAW_MESSAGES_NAME = "raw_messages.jsonl.gz"  # 扫描时整条消息 JSON 快照，供日后离线回填


def load_config() -> dict:
    """读取 config.json；CONFIG_PATH 以本模块为准（便于单测 mock tg_saver.CONFIG_PATH）。"""
    return _store.load_config(CONFIG_PATH)


def save_config(cfg: dict) -> None:
    """原子写 config.json；CONFIG_PATH 以本模块为准。"""
    _store.save_config(cfg, CONFIG_PATH)


# 库管理：load_libraries / get_library / active_library 以本模块全局为准，
# 使单测 mock tg_saver.load_libraries 时，经 get_library/active_library 的调用链
# 也能读到被替换的值（与抽取前行为一致）。
def load_libraries() -> tuple[list[dict], str]:
    return _store.load_libraries()


def get_library(lib_id: str) -> dict | None:
    libs, _ = load_libraries()
    for lib in libs:
        if lib["id"] == lib_id:
            return lib
    return None


def active_library() -> dict:
    libs, active_id = load_libraries()
    for lib in libs:
        if lib["id"] == active_id:
            return lib
    return libs[0]


DEFAULT_CONCURRENCY = 2  # 同时下载的文件数（Telegram 限流友好，可配 1~16）
DEFAULT_CONNECTIONS = 4  # 下载专用连接数（1~8）：同一连接上的并发流共享单连接速率上限
MAX_CONNECTIONS = 8
RETRY_CONCURRENCY = 2  # 失败重试阶段的并发数，比首轮更低，避免持续冲击限流
RETRY_DELAYS = (15, 30, 60, 120, 300)  # 重试轮次之间的等待秒数，最后一档循环
THUMB_FINISH_LIMIT = 200  # 下载收尾最多补多少个缩略图，避免收尾阶段无限期拖长

# 单文件首轮最多尝试次数（限流等待不消耗次数）。下载页可热调整。
# fetch() 每轮重新读取该全局值，所以改动对进行中的文件也生效。
FETCH_MAX_ATTEMPTS_DEFAULT = 2
FETCH_MAX_ATTEMPTS = FETCH_MAX_ATTEMPTS_DEFAULT
FETCH_ATTEMPTS_MIN = 1
FETCH_ATTEMPTS_MAX = 10

# 注：files 表 SCHEMA/DDL、_FILES_COLUMNS 等已迁至 dl_store 并在此重导出（见文件顶部 import）。


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #
def human(n) -> str:
    if n is None:
        return "?"
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{int(n)}B" if unit == "B" else f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}TB"


# sanitize 已迁至 dl_store 并在此重导出（见文件顶部 import）。


def parse_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        raise SystemExit(f"日期格式不正确: {value}（示例: 2026-01-31 或 2026-01-31T12:00:00）")
    if dt.tzinfo is None:  # 不带时区时按本机时区理解
        dt = dt.astimezone()
    return dt


def parse_date_range(since_s: str | None, until_s: str | None
                     ) -> tuple[datetime | None, datetime | None]:
    """解析 [since, until) 区间。只给日期的 until 视为包含当天整日，CLI 与 Web 共用。"""
    since = parse_date(since_s)
    until = None
    if until_s:
        until = parse_date(until_s)
        if until and "T" not in until_s:  # 2026-12-05 → 2026-12-06 00:00
            until += timedelta(days=1)
    return since, until


def normalize_download_params(stall_timeout=None, max_attempts=None, *,
                              base: dict | None = None) -> dict:
    """把下载参数规范化为 {"stall_timeout": float, "max_attempts": int}。

    缺省（None）时依次回退到 base（通常是 config）里的 download 段、内置默认值，
    再按上下限钳制。非法输入也静默回退到默认，保证调用方永远拿到可用值。
    """
    section = (base or {}).get("download") or {}
    if stall_timeout is None:
        stall_timeout = section.get("stall_timeout")
    if max_attempts is None:
        max_attempts = section.get("max_attempts")
    try:
        stall = float(stall_timeout)
    except (TypeError, ValueError):
        stall = td_engine.STALL_TIMEOUT_DEFAULT
    try:
        tries = int(max_attempts)
    except (TypeError, ValueError):
        tries = FETCH_MAX_ATTEMPTS_DEFAULT
    return {
        "stall_timeout": min(max(stall, td_engine.STALL_MIN), td_engine.STALL_MAX),
        "max_attempts": min(max(tries, FETCH_ATTEMPTS_MIN), FETCH_ATTEMPTS_MAX),
    }


def set_fetch_max_attempts(value) -> int:
    """运行期调整单文件最大尝试次数，返回钳制后的值。"""
    global FETCH_MAX_ATTEMPTS
    try:
        tries = int(value)
    except (TypeError, ValueError):
        tries = FETCH_MAX_ATTEMPTS_DEFAULT
    FETCH_MAX_ATTEMPTS = min(max(tries, FETCH_ATTEMPTS_MIN), FETCH_ATTEMPTS_MAX)
    return FETCH_MAX_ATTEMPTS


def get_fetch_max_attempts() -> int:
    return FETCH_MAX_ATTEMPTS


def apply_download_params(cfg: dict | None = None, *, stall_timeout=None,
                          max_attempts=None) -> dict:
    """把下载参数落到运行时（热生效），返回规范化结果。

    只赋值模块全局变量（跨线程安全），不需要投递到事件循环：停滞阈值与尝试次数
    都在各自的热路径每轮重新读取。显式传入 stall_timeout/max_attempts 时优先于 config。
    """
    if cfg is None:
        cfg = load_config()
    params = normalize_download_params(stall_timeout, max_attempts, base=cfg)
    td_engine.set_stall_timeout(params["stall_timeout"])
    set_fetch_max_attempts(params["max_attempts"])
    return dict(params)


def apply_cache_dir(cfg: dict | None = None) -> str:
    """把 config.download.cache_dir 落到 TDLib 的文件缓存目录，返回生效路径。

    必须在取引擎 / 开始下载之前调用：files_directory 只在 TDLib 初始化时读取，
    运行中改目录不生效，需要重启服务。空值回落到 tdlib_db/files。
    """
    if cfg is None:
        cfg = load_config()
    section = (cfg or {}).get("download") or {}
    return str(td_engine.set_cache_dir(section.get("cache_dir")))


# 注：归档 / 还原 / 账本 / 归档密码 CLI（--set-archive-password / --archive /
# --archive-tags / --archive-confirm / --restore / --restore-package /
# --rebuild-from-package / --export-ledger）已迁至媒体端 media_service.py
# （方案 §10.2 #2）。媒体端无 Telegram 引擎，缩略图只走 L2 本地抽帧。


# 注：媒体库注册表（库列表/活跃库）由媒体端 media_store 独占维护；下载端仅从
# dl_store 只读定位（load_libraries/get_library/active_library 等，因需响应单测 mock，
# 保留为本模块薄封装，见顶部）。add/activate/remove/save_libraries 等写侧已不在下载端。


def resolve_credentials(cfg: dict, interactive: bool = True) -> tuple[int, str, str | None]:
    """读取凭据；interactive=False（如 Web 后台线程）时缺凭据直接报错，绝不阻塞在 input()。"""
    api_id = os.environ.get("TG_API_ID") or cfg.get("api_id")
    api_hash = os.environ.get("TG_API_HASH") or cfg.get("api_hash")
    phone = os.environ.get("TG_PHONE") or cfg.get("phone")
    changed = False

    if not api_id:
        if not interactive:
            raise RuntimeError("缺少 api_id，请先在命令行运行：python tg_saver.py --login")
        api_id = input("请输入 api_id（my.telegram.org 获取）: ").strip()
        changed = True
    if not api_hash:
        if not interactive:
            raise RuntimeError("缺少 api_hash，请先在命令行运行：python tg_saver.py --login")
        api_hash = input("请输入 api_hash: ").strip()
        changed = True
    if not phone and interactive:
        phone = input("请输入手机号（含国家码，如 +8613800138000，直接回车则稍后输入）: ").strip() or None
        changed = True

    try:
        api_id = int(api_id)
    except (TypeError, ValueError):
        raise SystemExit("api_id 必须是数字。")

    cfg.update({"api_id": api_id, "api_hash": api_hash})
    if phone:
        cfg["phone"] = phone
    if changed:
        save_config(cfg)
        print(f"凭据已保存到 {CONFIG_PATH.name}（注意保密，不要外传）。")
    return api_id, api_hash, phone


def parse_proxy(value: str | None) -> tuple | None:
    """把各类代理写法解析成引擎的 proxy 参数。

    支持：
    - ``host:port`` / ``socks5://host:port`` / ``http://host:port``  → 3 元组
    """
    if not value:
        return None

    raw = value.strip()
    scheme = "socks5"
    if "://" in raw:
        scheme, raw = raw.split("://", 1)
    scheme = scheme.lower()
    if scheme in ("http", "https"):
        kind = "http"
    elif scheme in ("socks5", "socks"):
        kind = "socks5"
    elif scheme == "socks4":
        kind = "socks4"
    else:
        raise SystemExit(f"不支持的代理协议: {scheme}（可用 socks5 / http）")
    host, _, port = raw.rpartition(":")
    if not host or not port.isdigit():
        raise SystemExit("代理格式应为 host:port，例如 127.0.0.1:7890")
    return (kind, host, int(port))


def proxy_display(proxy: tuple | None) -> str:
    """人看的代理描述。"""
    if not proxy:
        return "直连"
    return f"{proxy[0]}://{proxy[1]}:{proxy[2]}"


def auto_proxy() -> tuple | None:
    """按常见代理端口探测本机可用代理。"""
    import socket
    for port in (7890, 7897, 31313, 1080, 10808, 10809, 2080):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.4):
                return parse_proxy(f"127.0.0.1:{port}")
        except OSError:
            continue
    return None


# --------------------------------------------------------------------------- #
# 消息处理
# --------------------------------------------------------------------------- #
def connection_count(value) -> int:
    """配置里的下载连接数收敛到 1~MAX_CONNECTIONS。"""
    try:
        return max(1, min(MAX_CONNECTIONS, int(value)))
    except (TypeError, ValueError):
        return DEFAULT_CONNECTIONS


def classify(msg) -> tuple[str, str, str]:
    """返回 (kind, mime, ext)。GIF/贴纸单独归类，避免混进 video/document。"""
    media_file = msg.file
    mime = (media_file.mime_type if media_file else "") or ""
    if msg.photo:
        kind = "photo"
    elif getattr(msg, "animation", None):
        kind = "animation"
    elif getattr(msg, "sticker", None):
        kind = "sticker"
    elif msg.video or mime.startswith("video/"):
        kind = "video"
    elif msg.voice:
        kind = "voice"
    elif msg.audio or mime.startswith("audio/"):
        kind = "audio"
    elif media_file:
        kind = "document"
    else:
        kind = "text"

    ext = ""
    if media_file:
        ext = media_file.ext or mimetypes.guess_extension(mime.split(";")[0].strip()) or ""
    return kind, mime, ext


def target_name(msg, kind: str, ext: str) -> str | None:
    media_file = msg.file
    if not media_file:
        return None
    if media_file.name:
        return f"{msg.id}_{sanitize(media_file.name)}"
    return f"{msg.id}{ext}"


# 注：media_rel_path / extract_tags / resolve_tags / sha256_file / _migrate_files_table /
# open_db / _link_duplicate / lookup_duplicate / resolve_duplicate / _clone_as / index_file /
# index_text 等纯函数已迁至 dl_store 并重导出（见文件顶部 import）。


async def _sleep_with_abort(seconds: float, should_abort=None) -> str | None:
    """可被「取消单个文件 / 结束本次下载」打断的等待。

    返回中止原因（"cancel" / "finish"），正常等完返回 None。
    """
    loop = asyncio.get_event_loop()
    deadline = loop.time() + max(0.0, seconds)
    while True:
        reason = should_abort() if should_abort else None
        if reason:
            return reason
        remaining = deadline - loop.time()
        if remaining <= 0:
            return None
        await asyncio.sleep(min(1.0, remaining))


async def fetch(engine, msg, target: Path, attempts: int | None = None, on_progress=None,
                should_abort=None) -> tuple[str, str | None, int, int]:
    """下载单个文件：限流自动等待，可随时取消。

    返回 (状态, 错误信息, 本次实际尝试次数, 最后已知已收字节)。
    attempts=None 时每轮读取模块级 FETCH_MAX_ATTEMPTS（下载页可热调整），
    因此页面改「尝试次数」对进行中的文件也生效；显式传值则以传入值为准。
    限流等待不消耗尝试次数，且可被「取消 / 结束」立刻打断，避免界面干等数小时。
    断点续传由 TDLib 文件库内部完成（进程重启后同一 file_id 自动续传）。
    """
    last_error: str | None = None
    attempt = 0
    received = 0
    while True:
        # 每轮重新取上限：运行中调小/调大都对后续尝试立即生效
        limit = max(1, int(attempts) if attempts is not None else int(FETCH_MAX_ATTEMPTS))
        if attempt >= limit:
            break
        attempt += 1
        try:
            received = await engine.download_file(msg, Path(target),
                                                   on_progress, should_abort)
            return "downloaded", None, attempt, received
        except DownloadAborted as exc:
            return ("paused" if exc.reason == "pause" else "cancelled"), None, attempt, received
        except TdFloodWait as exc:
            attempt -= 1  # 限流不是文件本身的问题，不计入尝试次数
            last_error = f"FloodWait {exc.seconds}s"
            print(f"[flood] {Path(target).name} 等待 {exc.seconds}s", flush=True)
            reason = await _sleep_with_abort(exc.seconds + 1, should_abort)
            if reason:
                return ("paused" if reason == "pause" else "cancelled"), None, max(attempt, 1), received
        except Exception as exc:
            last_error = str(exc) or exc.__class__.__name__
            limit = max(1, int(attempts) if attempts is not None else int(FETCH_MAX_ATTEMPTS))
            if attempt < limit:
                reason = await _sleep_with_abort(5 * attempt, should_abort)
                if reason:
                    return ("paused" if reason == "pause" else "cancelled"), None, attempt, received
    return "failed", last_error, attempt, received


class ConcurrencyGate:
    """可运行中调整上限的并发闸门（替代固定 Semaphore）。

    与 asyncio.Semaphore 的区别：set_limit() 可以在任务运行期间调大/调小上限，
    调大时立刻唤醒等待中的下载任务，调小时不打断在途任务、只是不再放行新的。
    注意：set_limit() 必须在事件循环线程里调用（HTTP 线程用 call_soon_threadsafe）。
    """

    def __init__(self, limit: int = DEFAULT_CONCURRENCY) -> None:
        self._limit = max(1, int(limit))
        self._active = 0
        self._waiters: list[asyncio.Future] = []

    @property
    def limit(self) -> int:
        return self._limit

    @property
    def active(self) -> int:
        return self._active

    def set_limit(self, limit: int) -> None:
        new_limit = max(1, int(limit))
        if new_limit == self._limit:
            return
        self._limit = new_limit
        self._wake()

    def _wake(self) -> None:
        """有空位就按等待顺序放行。"""
        while self._waiters and self._active < self._limit:
            fut = self._waiters.pop(0)
            if not fut.done():
                self._active += 1
                fut.set_result(None)

    async def __aenter__(self) -> "ConcurrencyGate":
        if not self._waiters and self._active < self._limit:
            self._active += 1
            return self
        fut = asyncio.get_event_loop().create_future()
        self._waiters.append(fut)
        try:
            await fut
        except asyncio.CancelledError:
            if fut.done() and not fut.cancelled():
                self._active -= 1  # 已被放行但协程被取消，归还名额
                self._wake()
            else:
                self._waiters.remove(fut)
            raise
        return self

    async def __aexit__(self, *exc) -> bool:
        self._active -= 1
        self._wake()
        return False


# DownloadAborted / TdError / TdFloodWait 统一由 td_engine 定义并导出


class JobControl:
    """任务控制：结束整体任务（保留断点）、取消单个文件（删除断点）、暂停/继续。"""

    def __init__(self) -> None:
        self._cancel: set[int] = set()
        self._pause: set[int] = set()
        self._pause_all = False
        self._stop = False
        self._retry_now = threading.Event()
        self._retry_ids: set[int] = set()
        self._retry_all = False
        self._blacklist: set[int] = set()

    def stop(self) -> None:
        self._stop = True

    @property
    def stopped(self) -> bool:
        return self._stop

    def cancel(self, msg_id: int) -> None:
        self._cancel.add(int(msg_id))

    def is_cancelled(self, msg_id: int) -> bool:
        return int(msg_id) in self._cancel

    def blacklist(self, msg_id: int) -> None:
        """加入黑名单：本次任务内不再对该文件发起下载。"""
        self._blacklist.add(int(msg_id))

    def unblacklist(self, msg_id: int) -> None:
        self._blacklist.discard(int(msg_id))

    def is_blacklisted(self, msg_id: int) -> bool:
        return int(msg_id) in self._blacklist

    def blacklist_ids(self) -> list[int]:
        return sorted(self._blacklist)

    def pause(self, msg_id: int | None = None) -> None:
        """暂停全部（msg_id=None）或单个文件。"""
        if msg_id is None:
            self._pause_all = True
            self._pause.clear()  # 全量暂停时单条暂停没意义，清掉避免恢复后残留
        else:
            self._pause.add(int(msg_id))

    def resume(self, msg_id: int | None = None) -> None:
        if msg_id is None:
            self._pause_all = False
            self._pause.clear()
        else:
            self._pause.discard(int(msg_id))

    def request_retry(self, msg_id: int | None = None) -> None:
        """请求重试失败文件。

        msg_id 为 None 表示全部：任务运行中把失败文件重新入队，
        轮间等待时则立即开始下一轮；指定 msg_id 表示只重试该文件。
        """
        self._retry_now.set()
        if msg_id is None:
            self._retry_all = True
        else:
            self._retry_ids.add(int(msg_id))

    def take_retry_requests(self) -> tuple[bool, set[int]]:
        """取走「重试」请求（全部标志 + 指定消息），供下载工作池重新入队。"""
        all_flag, ids = self._retry_all, set(self._retry_ids)
        self._retry_all = False
        self._retry_ids.clear()
        return all_flag, ids

    def consume_retry(self) -> bool:
        """取走一次「立即重试」请求；重试轮间等待用它提前结束。"""
        if self._retry_now.is_set():
            self._retry_now.clear()
            return True
        return False

    @property
    def paused_all(self) -> bool:
        return self._pause_all

    @property
    def paused_ids(self) -> list[int]:
        return sorted(self._pause)

    def is_paused(self, msg_id: int | None = None) -> bool:
        if self._pause_all:
            return True
        return msg_id is not None and int(msg_id) in self._pause

    def abort_reason(self, msg_id: int) -> str | None:
        """返回中止原因：finish=结束本次下载，cancel=取消单个文件，pause=暂停。"""
        if self._stop:
            return "finish"
        if int(msg_id) in self._cancel:
            return "cancel"
        if self._pause_all or int(msg_id) in self._pause:
            return "pause"
        return None



def save_records(path: Path, records: dict) -> None:
    tmp = path.with_suffix(".jsonl.tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        for mid in sorted(records):
            fh.write(json.dumps(records[mid], ensure_ascii=False) + "\n")
    tmp.replace(path)


def load_records(path: Path) -> dict:
    records: dict = {}
    if not path.exists():
        return records
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
                records[rec["id"]] = rec
            except (json.JSONDecodeError, KeyError):
                continue
    return records


def build_retry_items(records: dict, msg_ids) -> list[dict]:
    """按已有记录重建要重试的下载条目，跳过重新扫描收藏。

    只保留记录里带落盘路径的文件；消息实体在下载阶段按 id 批量获取。
    """
    items: list[dict] = []
    for mid in sorted({int(x) for x in msg_ids}):
        rec = records.get(mid) or {}
        info = rec.get("file") or {}
        rel = info.get("path")
        if not rel:
            continue
        gid = rec.get("grouped_id")
        items.append({
            "id": mid,
            "date": rec.get("date") or "",
            "grouped_id": int(gid) if gid else None,
            "kind": rec.get("kind") or "document",
            "mime": info.get("mime"),
            "text": rec.get("text") or "",
            "caption": rec.get("caption") or "",
            "tags": list(rec.get("tags") or []),
            "name": Path(rel).name,
            "file_name": info.get("name"),
            "size": info.get("size"),
            "remote_unique_id": rec.get("remote_unique_id"),
            "duration": rec.get("duration"),
            "width": rec.get("width"),
            "height": rec.get("height"),
            "forward_from": rec.get("forward_from"),
            "forward_from_id": rec.get("forward_from_id"),
            "forward_date": rec.get("forward_date"),
            "performer": rec.get("performer"),
            "title": rec.get("title"),
            "rel_path": rel,
            "keep": True,
        })
    items.sort(key=lambda it: (it["date"], it["id"]))
    return items


# --------------------------------------------------------------------------- #
# 云端删除记录（从收藏里删掉但本地保留）
# --------------------------------------------------------------------------- #
# is_remote_deleted 已迁至 dl_store 并重导出（见顶部 import）。


def mark_remote_deleted(msg_ids: list[int]) -> int:
    """在包含这些消息的所有库中记录「云端已删」，返回成功写入的库数量。

    消息 ID 是账号级的，删除会影响所有库，所以每库都记一份，避免切换库后重复提示。
    """
    if not msg_ids:
        return 0
    libs, _ = load_libraries()
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    marked = 0
    for lib in libs:
        db_path = library_index_db_path(lib)  # 下载端产出写 A；媒体端由 A→B 同步
        if not db_path.exists():
            continue
        try:
            conn = sqlite3.connect(db_path, timeout=10)
        except sqlite3.DatabaseError:
            continue
        try:
            conn.execute("CREATE TABLE IF NOT EXISTS deleted_messages"
                         "(msg_id INTEGER PRIMARY KEY, deleted_at TEXT)")
            conn.executemany(
                "INSERT OR REPLACE INTO deleted_messages(msg_id, deleted_at) VALUES(?,?)",
                [(int(mid), now) for mid in msg_ids],
            )
            conn.commit()
            marked += 1
        except sqlite3.DatabaseError:
            pass
        finally:
            conn.close()
    return marked


# --------------------------------------------------------------------------- #
# 主流程
# --------------------------------------------------------------------------- #
async def wait_for_value(path: Path, label: str, timeout: int = 600) -> str:
    """轮询等待用户把内容写入文件（用于无法交互输入的场景）。"""
    print(f"请把{label}写入 {path}（等待中，最长 {timeout // 60} 分钟）...", flush=True)
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        if path.exists():
            value = path.read_text("utf-8", errors="ignore").strip()
            if value:
                path.unlink(missing_ok=True)
                return value
        await asyncio.sleep(1)
    raise SystemExit(f"等待{label}超时。")


async def login_via_file(engine, phone: str, code_path: Path, password: str | None) -> None:
    """TDLib 登录：验证码/两步密码走文件（无法交互输入的场景）。"""
    async def code_cb():
        return await wait_for_value(code_path, "登录验证码")

    async def pwd_cb():
        return password or await wait_for_value(
            code_path.with_name("password.txt"), "两步验证密码")

    await engine.ensure_login(phone, code_cb, pwd_cb)
    print("登录成功，登录态已保存（tdlib_db/）。")


async def _wait_with_stop(seconds: float, control: JobControl) -> bool:
    """可被「结束本次下载」打断的等待；返回 False 表示用户已结束。"""
    loop = asyncio.get_event_loop()
    deadline = loop.time() + seconds
    while True:
        if control.stopped:
            return False
        remaining = deadline - loop.time()
        if remaining <= 0:
            return True
        await asyncio.sleep(min(1.0, remaining))


async def _wait_retry_delay(seconds: float, control: JobControl) -> bool:
    """重试轮间的等待：可被「结束本次下载」终止，也可被「立即重试」提前结束。"""
    loop = asyncio.get_event_loop()
    deadline = loop.time() + seconds
    while True:
        if control.stopped:
            return False
        if control.consume_retry():
            return True
        remaining = deadline - loop.time()
        if remaining <= 0:
            return True
        await asyncio.sleep(min(0.5, remaining))


def _is_transient(exc: BaseException) -> bool:
    """是否是断网/限流类异常（应等待重试），而不是登录失效或代码错误。"""
    if isinstance(exc, (RuntimeError, KeyboardInterrupt, SystemExit, asyncio.CancelledError)):
        return False
    if isinstance(exc, TdFloodWait):
        return True
    if isinstance(exc, TdError):
        # 408=请求超时 420=非会员批量操作限流 429=限流 5xx=服务端；网络重连 TDLib 内部自理
        return exc.code in (408, 420, 429, 500, 502, 503)
    if isinstance(exc, (ConnectionError, OSError, EOFError, TimeoutError, asyncio.TimeoutError)):
        return True
    return type(exc).__name__ in ("TimedOutError", "ServerError", "FloodWaitError", "FloodError")


async def _wait_transient(seconds: float, control: "JobControl", emit, reason: str) -> bool:
    """瞬断后等待再重试；返回 False 表示用户结束了本次下载。"""
    emit("notice", {"message": f"{reason}，{int(seconds)} 秒后重试"})
    return await _wait_with_stop(seconds, control)


async def _get_messages(engine, ids: list[int], control: "JobControl", emit, label: str):
    """批量取消息元数据：瞬断自动等待重取；返回 None 表示用户结束了本次下载。"""
    attempt = 0
    while True:
        try:
            return await engine.get_messages(ids)
        except RuntimeError:
            raise
        except Exception as exc:
            if not _is_transient(exc):
                raise
            attempt += 1
            delay = min(30, 5 * attempt)
            if not await _wait_transient(delay, control, emit, f"{label}时中断（{exc}）"):
                return None


def _err_text(exc: BaseException) -> str:
    """异常转成可展示的一行原因（TDLib 错误带 code）。"""
    if isinstance(exc, TdError):
        return f"[{exc.code}] {exc.message}"
    return f"{type(exc).__name__}: {exc}"


async def _alive_ids(engine, ids: list[int]) -> set[int] | None:
    """删除前探活：返回远端仍存在的 id。None 表示探测结果不可信（读失败），按原样删除。"""
    try:
        found = await engine.get_messages(ids)
    except Exception:
        return None
    if ids and not found:
        # 一条都读不到更像读取异常而不是全被删，不据此跳过，避免误删不掉
        return None
    return set(found)


async def delete_from_saved(engine, targets: list[dict], *, control: "JobControl | None" = None,
                             emit=None) -> dict:
    """从 Telegram「收藏」中永久删除这些消息（revoke=True），返回统计。

    targets: [{"id": 消息ID, "path": 本地绝对路径, "size": 索引里的大小}]
    只认 A 库的下载成功记录，不再校验本地文件——文件可能已被移出库目录或归档。
    每批 100 条，限流/断网可中断、可随时停止。
    删前先探活：远端已不存在的（其它端删过/上一轮删过）记 skipped，不算失败。
    这不是“移到回收站”，Telegram 侧删除后不可恢复。
    """
    control = control or JobControl()
    emit = emit or (lambda name, payload: None)
    total = len(targets)
    deleted: list[int] = []
    failed: list[int] = []
    skipped: list[int] = []
    errors: list[str] = []
    emit("start", {"total": total})

    for start in range(0, total, 100):
        if control.stopped:
            break
        chunk = targets[start:start + 100]
        if chunk:
            ids = [int(it["id"]) for it in chunk]
            alive = await _alive_ids(engine, ids)
            if alive is not None:
                gone = [mid for mid in ids if mid not in alive]
                if gone:  # 远端已删：直接记跳过，避免整批被判失败、也不再出现在清单
                    skipped.extend(gone)
                    ids = [mid for mid in ids if mid in alive]
            aborted = False
            while ids:
                if control.stopped:
                    aborted = True
                    break
                try:
                    await engine.delete_messages(ids)
                    deleted.extend(ids)
                    break
                except TdFloodWait as exc:
                    if exc.seconds > 120:  # 长限流（如非会员批量删除）不闷等，明确报原因
                        failed.extend(ids)
                        errors.append(f"{_err_text(exc)}（{len(ids)} 条，需等待 {exc.seconds} 秒）")
                        break
                    if not await _wait_with_stop(exc.seconds + 1, control):
                        aborted = True
                        break
                except Exception as exc:
                    if not _is_transient(exc):
                        failed.extend(ids)  # 非网络类错误：这批记为失败，继续下一批
                        errors.append(f"{_err_text(exc)}（{len(ids)} 条）")
                        break
                    if not await _wait_transient(15, control, emit,
                                                  f"删除时中断（{exc}）"):
                        aborted = True
                        break
            if aborted:
                break
        emit("progress", {
            "done": min(start + len(chunk), total), "total": total,
            "deleted": len(deleted), "failed": len(failed), "skipped": len(skipped),
        })

    return {"total": total, "deleted": deleted, "failed": failed,
            "skipped": skipped, "errors": errors, "stopped": control.stopped}


def _a_record_exists(conn: sqlite3.Connection | None, it: dict) -> bool:
    """A 库是否已有该资源的下载记录（§2.1 规则 1：有记录即跳过）。

    按 rel_path 或 msg_id 任一命中即认为已下载过——不看本地文件是否存在、不看 cold。
    overwrite 由调用方在外层绕过本判断。
    """
    if conn is None:
        return False
    rel = it.get("rel_path")
    mid = it.get("id")
    try:
        if rel:
            row = conn.execute("SELECT 1 FROM files WHERE path=?", (str(Path(rel)),)).fetchone()
            if row:
                return True
        if mid is not None:
            row = conn.execute("SELECT 1 FROM files WHERE msg_id=?", (mid,)).fetchone()
            if row:
                return True
    except sqlite3.DatabaseError:
        return False
    return False


def estimate_download(targets: list[dict], media_dir: Path, *,
                      overwrite: bool = False, no_media: bool = False,
                      max_size_mb: float | None = None,
                      skipped_ids: set[int] | None = None,
                      conn: sqlite3.Connection | None = None) -> dict:
    """估算本次真正需要下载的文件数与字节数。

    判重口径（§2.1 规则 1）：**只看 A 库是否存在该资源下载记录即跳过**，忽略本地
    文件是否存在、是否 cold。overwrite 时整体穿透。保留第 2/3 层跨消息 sha256 去重
    （可克隆计 skipped）。skipped_ids 为黑名单，命中项单独计数，不计入待下载量与 ETA。
    """
    max_bytes = int(max_size_mb * 1024 * 1024) if max_size_mb else None
    skipped_ids = skipped_ids or set()
    out_dir = media_dir.parent
    pending_files = pending_bytes = 0
    skipped_files = skipped_bytes = 0
    too_files = too_bytes = 0
    archived_files = archived_bytes = 0
    blacklist_files = blacklist_bytes = 0
    for it in targets:
        size = int(it.get("size") or 0)
        if it.get("id") in skipped_ids:
            # 黑名单：本次任务不再下载，单独口径，不算待下载
            blacklist_files += 1
            blacklist_bytes += size
            continue
        if no_media:
            skipped_files += 1
            skipped_bytes += size
            continue
        # A 库有下载记录即跳过（冷/热一视同仁，不重下）
        if not overwrite and _a_record_exists(conn, it):
            skipped_files += 1
            skipped_bytes += size
            continue
        # 第 2/3 层判重：与 process_file 位置一致（有记录判定之后、too_large 之前）
        if conn is not None and not overwrite:
            hit = lookup_duplicate(conn, it)
            if hit:
                branch, _sha, source = resolve_duplicate(conn, hit, out_dir)
                if branch == "clone" and source is not None:
                    skipped_files += 1  # 可克隆，不计入下载量
                    skipped_bytes += size
                    continue
                if branch == "archived":
                    archived_files += 1
                    archived_bytes += size
                    continue
        if max_bytes and it.get("size") and it["size"] > max_bytes:
            too_files += 1
            too_bytes += size
            continue
        pending_files += 1
        pending_bytes += size

    def free_of(path: Path) -> int | None:
        try:
            return shutil.disk_usage(path).free
        except (OSError, ValueError):
            return None

    # 文件缓存的真实位置（可配置，见 /api/download/cache）。
    cache = td_engine.cache_dir()
    try:
        same_drive = media_dir.resolve().drive.lower() == cache.resolve().drive.lower()
    except OSError:
        same_drive = True
    return {
        "files": len(targets),
        "pending_files": pending_files,
        "pending_bytes": pending_bytes,
        "skipped_files": skipped_files,
        "skipped_bytes": skipped_bytes,
        "blacklist_files": blacklist_files,
        "blacklist_bytes": blacklist_bytes,
        "too_large_files": too_files,
        "too_large_bytes": too_bytes,
        "archived_files": archived_files,
        "archived_bytes": archived_bytes,
        "disk_free": free_of(media_dir),
        "cache_dir": str(cache),
        "cache_free": free_of(cache),
        "same_drive": same_drive,
        "overwrite": bool(overwrite),
        "no_media": bool(no_media),
    }


def rebucket_media(out_dir: Path, *, dry_run: bool = False, emit=None) -> dict:
    """把存量库的扁平 media/ 文件整理到 media/YYYY/MM/（全量下载前的一次性迁移）。

    只移动文件并改写 files.path 与 messages.jsonl 中的路径，不重新哈希、不改标签；
    已分桶的路径跳过，可重复执行（中断后续跑）。dry_run=True 只统计不改动。
    """
    out_dir = Path(out_dir).expanduser().resolve()
    db_path = out_dir / DB_NAME
    if not db_path.exists():
        raise SystemExit(f"索引库不存在: {db_path}")
    emit = emit or (lambda name, payload: None)
    conn = open_a_db(db_path)
    records = load_records(out_dir / MESSAGES_NAME)
    counts = {"moved": 0, "adopted": 0, "skipped": 0, "missing": 0, "conflicts": 0,
              "orphans": 0}
    total = 0
    try:
        rows = conn.execute(
            "SELECT path,date,kind,msg_id,sha256 FROM files ORDER BY msg_id, path").fetchall()
        total = len(rows)
        emit("rebucket_start", {"total": total, "dry_run": dry_run})
        for index, (rel, date, kind, msg_id, sha) in enumerate(rows, 1):
            if kind == "text" or str(rel).startswith("@text/"):
                counts["skipped"] += 1
                continue
            new_rel = media_rel_path(date, Path(rel).name)
            if Path(new_rel) == Path(rel):
                counts["skipped"] += 1
                continue
            if conn.execute("SELECT 1 FROM files WHERE path=?", (new_rel,)).fetchone():
                # 目标路径已被另一条记录占用，交给人工核对，绝不覆盖
                counts["conflicts"] += 1
                continue
            old = out_dir / rel
            new = out_dir / new_rel

            def _rewrite() -> None:
                conn.execute("UPDATE files SET path=? WHERE path=?", (new_rel, rel))
                rec = records.get(int(msg_id)) if msg_id is not None else None
                if rec and isinstance(rec.get("file"), dict):
                    rec["file"]["path"] = new_rel

            if new.is_file():
                # 目标已存在：同 inode 或同 sha256 视为已迁移过，删旧路径沿用新路径
                same = False
                try:
                    if old.is_file():
                        so, sn = old.stat(), new.stat()
                        same = (so.st_dev, so.st_ino) == (sn.st_dev, sn.st_ino)
                except OSError:
                    same = False
                if not same and sha and sha256_file(new) == sha:
                    same = True
                if not same:
                    counts["conflicts"] += 1
                    continue
                if not dry_run:
                    if old.is_file():
                        old.unlink(missing_ok=True)
                    _rewrite()
                counts["adopted"] += 1
            elif old.is_file():
                if not dry_run:
                    new.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(old, new)
                    _rewrite()
                counts["moved"] += 1
            else:
                counts["missing"] += 1
            if index % 50 == 0:
                emit("rebucket_progress", {"done": index, "total": total, **counts})

        # 磁盘上存在但 DB 里没有的扁平文件（历史中断留下的孤儿）：
        # 从文件名前缀推断消息日期，同样搬进分桶目录，避免以后重复下载
        known = {r[0] for r in conn.execute("SELECT path FROM files")}
        media_root = out_dir / MEDIA_DIR_NAME
        if media_root.is_dir():
            for path in sorted(media_root.iterdir()):
                if not path.is_file():
                    continue
                rel = str(path.relative_to(out_dir))
                if rel in known:
                    continue
                m = re.match(r"^(\d+)", path.name)
                date = (records.get(int(m.group(1))) or {}).get("date") if m else None
                new_rel = media_rel_path(date, path.name)
                new = out_dir / new_rel
                if Path(new_rel) == Path(rel) or new.exists():
                    continue
                if not dry_run:
                    new.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(path, new)
                counts["orphans"] += 1

        # 失败/取消记录的目标路径也归一化到分桶目录（文件不存在时仅改记录）
        if not dry_run:
            for rec in records.values():
                info = rec.get("file")
                rel = info.get("path") if isinstance(info, dict) else None
                if not rel or str(rel).startswith("@text/"):
                    continue
                new_rel = media_rel_path(rec.get("date"), Path(rel).name)
                if Path(new_rel) == Path(rel):
                    continue
                if (out_dir / new_rel).is_file() or not (out_dir / rel).exists():
                    info["path"] = new_rel
        if not dry_run:
            conn.commit()
            save_records(out_dir / MESSAGES_NAME, records)
    finally:
        conn.close()
    summary = {"total": total, **counts, "dry_run": dry_run}
    emit("rebucket_done", summary)
    return summary


class RawSnapshot:
    """扫描时把每条消息的 TDLib 原始 JSON 追加进 gzip 文件。

    这些字段零额外请求即可获得，却是日后补采时最不可恢复的部分（云端删消息
    后就永久丢失）。按行写 JSON，键为消息 id；重复扫描可能产生重复行，读取侧
    按 id 取最后一条即可。
    """

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._fh = None

    def write(self, msg_id: int, raw: dict) -> None:
        if self._fh is None:
            self._fh = gzip.open(self.path, "at", encoding="utf-8")
        self._fh.write(json.dumps({"id": msg_id, "raw": raw}, ensure_ascii=False) + "\n")

    def flush(self) -> None:
        if self._fh is not None:
            self._fh.flush()

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None


def read_raw_snapshot(path: Path, *, warn=None):
    """容错读取 raw_messages.jsonl.gz，按行产出 JSON 文本。

    Python 的 gzip 顺序读多个 member 时，任一 member 损坏会让它**后面的全部
    数据都读不到**（抛 zlib.error 后即终止）。扫描进程被强停/断电时，当前
    member 可能只写了一半，留下截断段；而 append 的新数据仍在文件末尾，于是
    整份快照只因中间一段坏掉就完全读不出来。这里按 member 头（1f 8b 08）
    分段解压，坏段跳过并继续，保证其余数据仍可用于回填/迁移。

    warn(payload) 在读完时回调一次，payload 含 skipped_bytes / bad_segments；
    只有存在损坏时才调用，无 warn 则静默。
    生产规模百 MB 级，整文件读入内存是可接受的（回填本身也要全量装载）。
    """
    import zlib
    data = Path(path).read_bytes()
    magic = b"\x1f\x8b\x08"
    chunk = 1 << 16
    pos = 0
    skipped = 0
    bad_segments = 0
    while pos < len(data) - 2:
        if data[pos:pos + 3] != magic:
            nxt = data.find(magic, pos + 1)
            if nxt < 0:
                skipped += len(data) - pos
                break
            skipped += nxt - pos
            pos = nxt
            continue
        decomp = zlib.decompressobj(16 + zlib.MAX_WBITS)
        out = bytearray()
        cur = pos
        failed = False
        while cur < len(data):
            block = data[cur:cur + chunk]
            try:
                out += decomp.decompress(block)
            except zlib.error:
                failed = True  # 坏段：out 里已解出的行仍然有效
                bad_segments += 1
                break
            cur += len(block)  # 按实际读取量推进，不能按 chunk 固定步进
            if decomp.eof:
                break
        for line in out.split(b"\n"):
            if line.strip():
                yield line.decode("utf-8", "replace")
        if decomp.eof:
            pos = cur - len(decomp.unused_data)  # 精确跳到下一个 member
        elif failed:
            nxt = data.find(magic, cur + 1)
            if nxt < 0:
                skipped += len(data) - cur
                break
            skipped += nxt - cur
            pos = nxt
        else:  # 文件尾截断，已解出的部分已产出
            skipped += len(data) - cur
            break
    if (skipped or bad_segments) and warn is not None:
        warn({"skipped_bytes": skipped, "bad_segments": bad_segments})


async def execute_job(
    engine,
    out_dir: Path,
    *,
    since=None,
    until=None,
    only=None,
    limit=None,
    incremental: bool = False,
    max_size_mb=None,
    no_media: bool = False,
    overwrite: bool = False,
    concurrency: int = DEFAULT_CONCURRENCY,
    concurrency_gate: "ConcurrencyGate | None" = None,
    retry_failed: bool = True,
    retry_ids: set[int] | None = None,
    fail_action: str = "blacklist",  # 失败去向：blacklist=加入黑名单 / retry=进失败重试
    download_clients: list | None = None,  # 已废弃：TDLib 内部自管连接池
    stall_timeout: float | None = None,  # 任务自带下载参数，优先于 config.download
    max_attempts: int | None = None,
    control: JobControl | None = None,
    emit=None,
) -> dict:
    """扫描 + 下载 + 入库的完整任务，CLI 和 Web 服务共用。

    首轮结束后若存在可重试的失败文件，会进入低并发重试循环（轮间退避），
    直到全部补回或用户结束本次下载。emit(name, payload) 事件：
    scan_start / plan / scanned / file_start / file_progress / file_done /
    progress / retry_queue / retry_wait / retry_round / retry_round_done / summary
    """
    control = control or JobControl()
    emit = emit or (lambda name, payload: None)
    fail_action = "retry" if str(fail_action).lower() == "retry" else "blacklist"
    blacklist_on_fail = fail_action == "blacklist"
    # 任务启动即以任务自带参数为准（Web 任务快照 / CLI 未指定则回退 config.download）；
    # 运行中改值由 /api/download/params 直接改全局，无需重启任务。
    apply_download_params(stall_timeout=stall_timeout, max_attempts=max_attempts)

    out_dir = Path(out_dir).expanduser().resolve()
    media_dir = out_dir / MEDIA_DIR_NAME
    media_dir.mkdir(parents=True, exist_ok=True)
    messages_path = out_dir / MESSAGES_NAME
    records = load_records(messages_path)
    max_bytes = int(max_size_mb * 1024 * 1024) if max_size_mb else None
    conn = open_a_db(out_dir / DB_NAME)  # 下载只写 A（index.sqlite，不可变流水）
    # 扫描时同步留存原始消息快照；重试任务不扫描，无需写
    snapshot = None if retry_ids else RawSnapshot(out_dir / RAW_MESSAGES_NAME)

    emit("scan_start", {})
    items: list[dict] = []
    targets: list[dict] = []
    counters = {
        "downloaded": 0, "skipped": 0, "failed": 0, "blacklisted": 0,
        "too_large": 0, "cancelled": 0, "indexed": 0, "untagged": 0,
    }
    indexed_ids: set[int] = set()
    total = 0
    checked = 0
    retry_round = 0
    recovered = 0
    kept = 0
    try:
        if retry_ids:
            # 只重试指定消息：不重新扫描收藏，直接用库里的记录重建条目
            items = build_retry_items(records, retry_ids)
        else:
            # 增量扫描：从新到旧扫，遇到已入库的继续（中间可能有空洞不能停），
            # 扫到 msg_id <= 上次水位（已入库最大 id）即认为追平，停止。
            watermark: int | None = None
            known_ids: set[int] | None = None
            if incremental:
                known_ids = set(records.keys())
                try:
                    known_ids.update(
                        row[0] for row in conn.execute(
                            "SELECT msg_id FROM files WHERE msg_id IS NOT NULL"))
                except sqlite3.Error:
                    pass
                watermark = max(known_ids) if known_ids else None
            # 扫描：从新到旧遍历；瞬断只等待重试，续扫不重头扫（before_id）
            offset_id = 0
            done_scanning = False
            while not done_scanning:
                try:
                    async for msg in engine.iter_history(before_id=offset_id):
                        offset_id = msg.id
                        if control.stopped:
                            done_scanning = True
                            break
                        if msg.action is not None:  # 服务消息（如置顶、加入频道通知）
                            continue
                        if watermark is not None and msg.id <= watermark:
                            done_scanning = True  # 追平上次水位，本次增量结束
                            break
                        if snapshot is not None and getattr(msg, "raw", None) is not None:
                            snapshot.write(msg.id, msg.raw)

                        msg_date = msg.date
                        if msg_date.tzinfo is None:
                            msg_date = msg_date.replace(tzinfo=timezone.utc)
                        if since and msg_date < since:
                            done_scanning = True  # 从新到旧遍历，更早的消息可直接结束
                            break
                        if until and msg_date > until:
                            continue

                        kind, mime, ext = classify(msg)
                        caption = (msg.message or "").strip()
                        name = target_name(msg, kind, ext)
                        if name is None and not caption:
                            continue
                        # 相册的描述可能挂在被过滤掉的成员上，所以先全部收集，最后再筛
                        keep = not only or kind in only
                        if keep:
                            if limit and kept >= limit:
                                done_scanning = True
                                break
                            kept += 1

                        items.append({
                            "id": msg.id,
                            "date": msg_date.isoformat(),
                            "grouped_id": int(msg.grouped_id) if msg.grouped_id else None,
                            "kind": kind,
                            "mime": mime,
                            "text": msg.message or "",
                            "caption": caption,
                            "tags": [],
                            "name": name,
                            "file_name": msg.file.name if msg.file else None,
                            "size": msg.file.size if msg.file else None,
                            "remote_unique_id": getattr(msg, "unique_id", None),
                            "duration": getattr(msg, "duration", None),
                            "width": getattr(msg, "width", None),
                            "height": getattr(msg, "height", None),
                            "forward_from": getattr(msg, "forward_from", None),
                            "forward_from_id": getattr(msg, "forward_from_id", None),
                            "forward_date": getattr(msg, "forward_date", None),
                            "performer": getattr(msg, "performer", None),
                            "title": getattr(msg, "title", None),
                            "rel_path": media_rel_path(msg_date.isoformat(), name) if name else None,
                            "keep": keep,
                        })
                    else:
                        done_scanning = True  # 迭代自然结束
                except Exception as exc:
                    if not _is_transient(exc):
                        raise
                    if not await _wait_transient(5, control, emit, f"扫描消息时中断（{exc}）"):
                        done_scanning = True

            resolve_tags(items)
        items = [it for it in items if it["keep"]]
        # 按消息时间升序：先下载最早的内容
        items.sort(key=lambda it: (it["date"], it["id"]))
        for it in items:
            prev = records.get(it["id"]) or {}
            records[it["id"]] = {
                "id": it["id"],
                "date": it["date"],
                "kind": it["kind"],
                "text": it["text"],
                "duration": it.get("duration"),
                "width": it.get("width"),
                "height": it.get("height"),
                "forward_from": it.get("forward_from"),
                "forward_from_id": it.get("forward_from_id"),
                "forward_date": it.get("forward_date"),
                "performer": it.get("performer"),
                "title": it.get("title"),
                "remote_unique_id": it.get("remote_unique_id"),
                "grouped_id": it["grouped_id"],
                "caption": it["caption"],
                "tags": it["tags"],
                # 重试任务保留旧的下载状态，没轮到的文件不会丢掉失败记录
                "file": prev.get("file") if retry_ids else None,
            }
        save_records(messages_path, records)

        # 文本消息也进索引，浏览页可查看（不产生磁盘文件）
        for it in items:
            if it["kind"] == "text":
                index_text(conn, it)
        conn.commit()

        targets = [it for it in items if it["name"]]
        estimate = estimate_download(
            targets, media_dir, overwrite=overwrite, no_media=no_media,
            max_size_mb=max_size_mb,
            skipped_ids=set(control.blacklist_ids()), conn=conn)
        emit("plan", {
            "items": [
                {
                    "id": it["id"], "name": it["name"], "kind": it["kind"],
                    "size": it["size"], "tags": it["tags"], "caption": it["caption"],
                    "date": it["date"], "rel_path": it["rel_path"],
                }
                for it in items
            ]
        })
        emit("estimate", estimate)
        emit("scanned", {"messages": len(items), "files": len(targets)})

        counters = {
            "downloaded": 0, "skipped": 0, "failed": 0, "blacklisted": 0,
            "too_large": 0, "cancelled": 0, "indexed": 0, "untagged": 0,
            # 判重拆分：dedup_pre 下载前命中（已有记录/克隆/归档），
            # dedup_post 下载完算 sha 才发现重复；两者都是 skipped 的子集。
            "dedup_pre": 0, "dedup_post": 0,
        }
        indexed_ids.clear()
        total = len(targets)
        checked = 0
        state_lock = asyncio.Lock()  # 保护 checked / counters / 定期落盘
        index_lock = asyncio.Lock()  # 串行化「查重 + 建硬链接 + 写库」，避免并发漏判
        sem = concurrency_gate or ConcurrencyGate(concurrency)  # 首轮并发上限，可运行中调整
        retry_sem = asyncio.Semaphore(RETRY_CONCURRENCY)  # 重试阶段并发上限

        async def process_file(it: dict, msg, *, phase: str = "first",
                               attempts_before: int = 0) -> str:
            """处理单个文件：跳过判断 / 下载 / 入库 / 上报，返回最终状态。

            phase="retry" 时使用更低并发，不增加“已处理”数量，只调整失败计数。
            """
            nonlocal checked, recovered
            if control.stopped:
                return "stopped"
            gate = sem if phase == "first" else retry_sem
            async with gate:
                if control.stopped:
                    return "stopped"
                record = records[it["id"]]
                prev_file = record.get("file")
                prev_status = (prev_file or {}).get("status")
                target = out_dir / it["rel_path"]
                size = it["size"]
                info = {
                    "name": it["file_name"],
                    "mime": it["mime"],
                    "size": size,
                    "path": it["rel_path"],
                }
                counter_key = "failed"
                indexed = False
                attempts = attempts_before
                received = 0  # fetch 返回的最后已知已收字节（TDLib 侧断点）
                sha_hint: str | None = None  # 判重克隆分支已知的内容 sha
                try:
                    if control.is_blacklisted(it["id"]):
                        # 黑名单优先级最高：不进下载、不判重克隆，单独记拉黑（不计入跳过）
                        info["status"] = "blacklisted"
                        counter_key = "blacklisted"
                    elif control.is_cancelled(it["id"]):
                        info["status"] = "cancelled"
                        counter_key = "cancelled"
                        attempts = max(attempts, 1)
                    elif msg is None:
                        if is_remote_deleted(conn, it["id"]):
                            # 我们自己从收藏里删掉的，重跑时不当成失败
                            info["status"] = "deleted_remote"
                            counter_key = "skipped"
                        else:
                            info["status"] = "missing"
                            counter_key = "failed"
                    else:
                        # 判重口径（§2.1 规则 1）：A 库有该资源下载记录即跳过，
                        # 忽略本地文件是否存在、是否 cold。overwrite 时整体穿透。
                        dedup_status: str | None = None
                        if not overwrite and _a_record_exists(conn, it):
                            info["status"] = "exists"
                            info["dedup"] = True  # A 库已有记录：下载前判重跳过
                            info["dedup_stage"] = "pre"
                            counter_key = "skipped"
                        elif no_media:
                            info["status"] = "skipped"
                            counter_key = "skipped"
                        else:
                            # 第 2/3 层：unique_id → 复合指纹判重（§4.8）。落位严格在
                            # no_media 之后、too_large 之前：no_media 不得凭空产生媒体行，
                            # 克隆是硬链接不该被 too_large 挡。
                            if not overwrite:
                                hit = lookup_duplicate(conn, it)
                                if hit:
                                    branch, dup_sha, source = resolve_duplicate(conn, hit, out_dir)
                                    if branch == "clone" and source is not None:
                                        target.parent.mkdir(parents=True, exist_ok=True)
                                        if _clone_as(target, source):
                                            dedup_status = "exists"  # 克隆成功，等同已存在
                                            sha_hint = dup_sha
                                            # 下载前判重命中（克隆），单独计数
                                            info["dedup"] = True
                                            info["dedup_stage"] = "pre"
                                        # 克隆失败（跨卷/占用）落回正常下载
                                    elif branch == "archived":
                                        dedup_status = "archived"  # 内容在归档包，不落库
                                        # 归档命中同属下载前判重
                                        info["dedup"] = True
                                        info["dedup_stage"] = "pre"
                            if dedup_status == "exists":
                                info["status"] = "exists"
                                counter_key = "skipped"
                            elif dedup_status == "archived":
                                info["status"] = "archived"
                                counter_key = "skipped"
                            elif max_bytes and size and size > max_bytes:
                                info["status"] = "too_large"
                                counter_key = "too_large"
                            elif control.is_paused(it["id"]):
                                # 暂停中：这一轮先不下，解除暂停后由外层重新排队
                                info["status"] = "paused"
                                counter_key = "skipped"
                            else:
                                if overwrite:
                                    target.unlink(missing_ok=True)
                                target.parent.mkdir(parents=True, exist_ok=True)
                                emit("file_start", {
                                    "index": 0, "total": total, "id": it["id"],
                                    "name": it["name"], "kind": it["kind"], "size": size,
                                    # TDLib 侧断点无法廉价预知，首包回调即真实进度
                                    "received": 0,
                                    "retry": phase == "retry",
                                })
                                status, error, used, received = await fetch(
                                    engine, msg, target,
                                    on_progress=lambda got, total_sz, iid=it["id"]: emit(
                                        "file_progress",
                                        {"id": iid, "received": got, "total": total_sz},
                                    ),
                                    should_abort=lambda iid=it["id"]: control.abort_reason(iid),
                                )
                                attempts = attempts_before + used
                                info["status"] = status
                                if status == "downloaded":
                                    counter_key = "downloaded"
                                elif status == "cancelled":
                                    # 拉黑会同时取消在途下载：显示与计数按黑名单归口
                                    if control.is_blacklisted(it["id"]):
                                        info["status"] = "blacklisted"
                                        counter_key = "blacklisted"
                                    else:
                                        counter_key = "cancelled"
                                elif status == "failed" and blacklist_on_fail:
                                    # 达到停滞阈值且尝试次数耗尽：按任务配置直接拉黑，不进重试
                                    control.blacklist(it["id"])
                                    emit("blacklisted", {"ids": [it["id"]], "source": "auto"})
                                    info["error"] = error
                                    info["status"] = "blacklisted"
                                    counter_key = "blacklisted"
                                else:
                                    info["error"] = error
                                    counter_key = "failed"

                    record["file"] = info
                    if info["status"] in ("exists", "downloaded"):
                        indexed_sha, content_dup = await index_file(
                            conn, out_dir, target, info["path"], it,
                            lock=index_lock, sha_hint=sha_hint)
                        indexed = indexed_sha is not None
                        if content_dup and not overwrite and info["status"] == "downloaded":
                            # 下载完算完 sha 才发现库内已有同内容：刚下的文件已被合并成
                            # 硬链接，改判为「已存在」并计入 hash 判重（§4.8 第 5 层）。
                            # 只是统计口径修正，记录仍按本 msg_id 保留。
                            info["status"] = "exists"
                            info["dedup"] = True
                            info["dedup_stage"] = "post"
                            counter_key = "skipped"
                        if indexed_sha and msg is not None:
                            # 缩略图跟着库走：媒体文件以后迁走，浏览页仍能看个大概。
                            # 只落盘不记账——B 库的 thumb_state 三列归媒体端独占
                            # （方案 §2.1），下载端连的是 A 库，没有也不该写这三列。
                            # 外层再包一层：缩略图任何异常都不能把这条文件判成失败。
                            try:
                                await save_thumb_l1(engine, out_dir, msg, indexed_sha)
                            except Exception:
                                pass
                except Exception as exc:  # 单文件异常不拖垮整批
                    info["status"] = "failed"
                    info["error"] = str(exc) or exc.__class__.__name__
                    record["file"] = info
                    counter_key = "failed"
                    indexed = False

                # 记录已下载字节，报告里用来展示“已下载了多少”
                if info["status"] in ("downloaded", "exists"):
                    info["partial"] = size or (target.stat().st_size if target.exists() else 0)
                else:
                    info["partial"] = received
                info["attempts"] = attempts

                # 失败流水（A 库 failed_downloads，独立于 files）：
                # 失败/未完成写一条，成功入库清掉旧记录。不写 files，避免判重与
                # 清理收藏把「没下成」误判为「已下载」。
                if info["status"] in FAILED_RECORD_STATUSES:
                    record_failed_download(conn, it, info)
                elif info["status"] in ("downloaded", "exists"):
                    clear_failed_download(conn, it["id"])

                if info["status"] == "paused":
                    # 暂停不推进进度也不改计数：恢复原记录，解除暂停后由外层重新排队
                    record["file"] = prev_file
                    emit("file_done", {
                        "id": it["id"], "status": "paused",
                        "path": info["path"], "error": None,
                        "size": size, "index": checked, "total": total,
                        "attempts": attempts, "partial": info.get("partial", 0),
                        "retry": phase == "retry",
                    })
                    return "paused"

                async with state_lock:
                    stage = info.get("dedup_stage")
                    if phase == "first":
                        checked += 1
                        counters[counter_key] += 1
                        if stage:
                            counters["dedup_" + stage] += 1
                        if indexed:
                            indexed_ids.add(it["id"])
                            counters["indexed"] += 1
                            if not it["tags"]:
                                counters["untagged"] += 1
                    else:
                        # 重试成功或取消时，从失败计数中挪走，避免重复累加
                        if prev_status == "failed":
                            if info["status"] in ("downloaded", "exists"):
                                counters["failed"] -= 1
                                counters["downloaded"] += 1
                                recovered += 1
                            elif info["status"] == "cancelled":
                                counters["failed"] -= 1
                                counters["cancelled"] += 1
                            elif info["status"] == "blacklisted":
                                # 重试耗尽被拉黑：从失败挪到拉黑，两者口径互斥
                                counters["failed"] -= 1
                                counters["blacklisted"] += 1
                        elif prev_status == "blacklisted" and info["status"] in ("downloaded", "exists"):
                            # 用户从黑名单移除后重下成功：拉黑转下载
                            counters["blacklisted"] = max(0, counters["blacklisted"] - 1)
                            counters["downloaded"] += 1
                            recovered += 1
                        if indexed:
                            indexed_ids.add(it["id"])
                            counters["indexed"] += 1
                            if not it["tags"]:
                                counters["untagged"] += 1
                    cur_checked = checked
                    snapshot = dict(counters)
                    if phase == "first" and cur_checked and cur_checked % 20 == 0:
                        save_records(messages_path, records)
                        conn.commit()

                emit("file_done", {
                    "id": it["id"], "status": info["status"],
                    "path": info["path"], "error": info.get("error"),
                    "size": size, "index": cur_checked, "total": total,
                    "attempts": attempts, "partial": info.get("partial", 0),
                    "retry": phase == "retry",
                })
                emit("progress", {"checked": cur_checked, "total": total, **snapshot})
                return info["status"]

        def _held(it: dict) -> bool:
            """该文件是否仍被暂停拦住（已取消的文件不再等，交给取消逻辑收尾）。"""
            return control.is_paused(it["id"]) and not control.is_cancelled(it["id"])

        async def _wait_resume(items: list[dict]) -> bool:
            """暂停期间只等不下载：等到至少一个解除暂停就返回。

            返回 False 表示任务已被结束，不该继续。
            """
            emit("notice", {"message": f"{len(items)} 个文件已暂停，等待继续..."})
            while not control.stopped:
                if not all(_held(it) for it in items):
                    return True
                await asyncio.sleep(0.4)
            return False

        # 连续工作池：生产者按 100 条预取消息元数据，worker 持续消费。
        # 下完一个立即补下一个，不再等整批 100 个全部收尾；预取深度用有界队列控制。
        # 用户点「重试」时（单个或全部），失败文件立即重新入队，不必等首轮跑完。
        PREFETCH = 200
        by_id = {it["id"]: it for it in targets}

        async def _run_pool(round_items: list[dict]) -> list[dict]:
            """跑一轮连续下载，返回因暂停没完成的条目。"""
            queue: asyncio.Queue = asyncio.Queue(maxsize=PREFETCH)
            paused_items: list[dict] = []
            pool_size = max(32, concurrency * 2)  # 比并发上限多留余量，入库/缩略图时不空槽
            queued: set[int] = set()  # 已入队或正在处理的文件，避免重复入队
            inflight = [0]            # 队列中 + 处理中的条目数

            async def _put(it: dict, msg, retry: bool) -> None:
                mid = it["id"]
                if mid in queued:
                    return
                queued.add(mid)
                inflight[0] += 1
                await queue.put((it, msg, retry))

            async def _drain_retries() -> None:
                """把用户请求重试的失败文件重新入队（threading 侧写入的请求在这里消费）。"""
                all_flag, ids = control.take_retry_requests()
                if not all_flag and not ids:
                    return
                if all_flag:
                    ids |= {
                        it["id"] for it in targets
                        if (records[it["id"]].get("file") or {}).get("status") in ("failed", "missing")
                    }
                ids = {
                    mid for mid in ids
                    if mid in by_id and mid not in queued
                    and not control.is_cancelled(mid)
                    and not control.is_blacklisted(mid)
                    and (records[mid].get("file") or {}).get("status")
                    in ("failed", "missing", "blacklisted")
                }
                if not ids:
                    return
                batch = sorted(ids)
                msgs = await _get_messages(engine, batch, control, emit, "重试")
                if msgs is None:  # 用户结束了本次下载
                    return
                for mid in batch:
                    if _held(by_id[mid]):
                        continue
                    await _put(by_id[mid], msgs.get(mid), True)
                emit("notice", {"message": f"已把 {len(batch)} 个失败文件重新加入下载队列"})

            async def worker() -> None:
                while True:
                    # 全局暂停时不再从队列取新任务，避免暂停期间把整队文件“消费”掉
                    while control.paused_all and not control.stopped:
                        await asyncio.sleep(0.4)
                    entry = await queue.get()
                    it, msg, is_retry = entry
                    try:
                        if control.stopped:
                            continue
                        if _held(it):
                            # 单文件暂停：不占用 worker，留到本轮结束后再试
                            paused_items.append(it)
                            continue
                        attempts_before = 0
                        if is_retry:
                            attempts_before = (records[it["id"]].get("file") or {}).get("attempts") or 0
                        phase = "retry" if is_retry else "first"
                        status = await process_file(it, msg, phase=phase,
                                                    attempts_before=attempts_before)
                        if status != "paused":
                            continue
                        if control.paused_all:
                            # 全局暂停中断了在途下载：等恢复后原地重试，不排到队尾
                            while control.paused_all and not control.stopped:
                                await asyncio.sleep(0.4)
                            if not control.stopped:
                                status = await process_file(it, msg, phase=phase,
                                                            attempts_before=attempts_before)
                        elif not _held(it):
                            # 暂停已解除但状态尚未刷新，直接重试
                            status = await process_file(it, msg, phase=phase,
                                                        attempts_before=attempts_before)
                        if status == "paused":
                            paused_items.append(it)
                    finally:
                        queued.discard(it["id"])
                        inflight[0] -= 1
                        queue.task_done()

            tasks = [asyncio.create_task(worker()) for _ in range(pool_size)]
            try:
                for start in range(0, len(round_items), 100):
                    # 全局暂停时不再继续预取元数据，恢复后再推进
                    while control.paused_all and not control.stopped:
                        await asyncio.sleep(0.4)
                    if control.stopped:
                        break
                    batch = round_items[start:start + 100]
                    # 黑名单文件不必取消息元数据：直接入队，由 process_file 立即记跳过
                    for it in batch:
                        if control.is_blacklisted(it["id"]):
                            await _put(it, None, False)
                    batch = [it for it in batch if not control.is_blacklisted(it["id"])]
                    if not batch:
                        await _drain_retries()
                        continue
                    msgs = await _get_messages(
                        engine, [it["id"] for it in batch], control, emit, "下载")
                    if msgs is None:  # 用户结束本次下载
                        break
                    for it in batch:
                        if control.stopped:
                            break
                        await _put(it, msgs.get(it["id"]), False)
                    await _drain_retries()
                # 全部条目已入队：继续空转等队列排空，期间接住用户新发起的「重试」
                while inflight[0] > 0 and not control.stopped:
                    await _drain_retries()
                    await asyncio.sleep(0.3)
            finally:
                await queue.join()
                for task in tasks:
                    task.cancel()
                results = await asyncio.gather(*tasks, return_exceptions=True)
                for res in results:
                    if isinstance(res, Exception) and not isinstance(res, asyncio.CancelledError):
                        raise res
            return paused_items

        pending = list(targets)
        while pending and not control.stopped:
            if all(_held(it) for it in pending):
                if not await _wait_resume(pending):
                    break
                continue
            pending = await _run_pool(pending)

        # ---------- 失败重试阶段 ---------- #
        # 只重试状态为 failed 的文件；missing / too_large / cancelled / 黑名单不参与。
        failed = [
            it for it in targets
            if (records[it["id"]].get("file") or {}).get("status") == "failed"
            and not control.is_blacklisted(it["id"])
        ]
        if failed and retry_failed and not control.stopped:
            emit("retry_queue", {"count": len(failed), "ids": [it["id"] for it in failed]})
            retry_state = {it["id"]: {"attempts": 0, "stall": 0} for it in failed}
            while failed and not control.stopped:
                if all(_held(it) for it in failed):
                    # 全部暂停时不空转重试轮次，等有文件恢复再继续
                    if not await _wait_resume(failed):
                        break

                retry_round += 1
                delay = RETRY_DELAYS[min(retry_round - 1, len(RETRY_DELAYS) - 1)]
                emit("retry_wait", {
                    "round": retry_round, "seconds": delay,
                    "remaining": len(failed), "next_at": time.time() + delay,
                })
                if not await _wait_retry_delay(delay, control):
                    break

                emit("retry_round", {
                    "round": retry_round, "total": len(failed),
                    "ids": [it["id"] for it in failed],
                })
                # 每轮重新取消息实体
                try:
                    msgs = await engine.get_messages([it["id"] for it in failed])
                except Exception as exc:
                    emit("retry_round_done", {
                        "round": retry_round, "total": len(failed), "recovered": 0,
                        "remaining": len(failed), "stalled_ids": [],
                        "message": f"第 {retry_round} 轮取消息失败：{exc}",
                    })
                    if not await _wait_with_stop(30, control):
                        break
                    continue

                async def retry_one(it: dict) -> None:
                    if _held(it):
                        return  # 暂停中：本轮跳过，恢复后继续重试
                    st = retry_state[it["id"]]
                    st["attempts"] += 1
                    await process_file(
                        it, msgs.get(it["id"]), phase="retry",
                        attempts_before=st["attempts"] - 1,
                    )
                    status = (records[it["id"]].get("file") or {}).get("status")
                    now_partial = (records[it["id"]].get("file") or {}).get("partial") or 0
                    if status == "failed" and now_partial <= st.get("last_partial", -1):
                        st["stall"] += 1
                    elif status in ("downloaded", "exists"):
                        st["stall"] = 0
                    st["last_partial"] = now_partial

                await asyncio.gather(*[retry_one(it) for it in failed])

                still = [
                    it for it in failed
                    if (records[it["id"]].get("file") or {}).get("status") == "failed"
                ]
                stalled_ids = [it["id"] for it in still if retry_state[it["id"]]["stall"] >= 3]
                emit("retry_round_done", {
                    "round": retry_round, "total": len(failed),
                    "recovered": len(failed) - len(still),
                    "remaining": len(still), "stalled_ids": stalled_ids,
                })
                failed = still
    finally:
        if snapshot is not None:
            snapshot.close()
        save_records(messages_path, records)
        conn.commit()
        conn.close()

    final_files = [(records[it["id"]].get("file") or {}) for it in targets]

    # 收尾补一轮缩略图（方案 H2）：本次因瞬时超时/限流没补上的，在这里再试一次 L1。
    # 不走 L2 本地抽帧——抽帧归媒体端（归档门禁前做，方案 §2.1），下载收尾不该为
    # 每个视频串行跑 ffmpeg 把整个任务拖长。失败不影响任务结果。
    thumb_summary = None
    try:
        thumb_summary = await backfill_thumbs(
            engine, out_dir, limit=THUMB_FINISH_LIMIT, emit=emit)
    except Exception as exc:  # 缩略图是锦上添花，绝不能让整批任务失败
        emit("thumbs_error", {"error": str(exc) or exc.__class__.__name__})

    def _count(*statuses: str | None) -> int:
        return sum(1 for f in final_files if f.get("status") in statuses)

    def _dedup(stage: str) -> int:
        return sum(1 for f in final_files if f.get("dedup_stage") == stage)

    summary = {
        "messages": len(items),
        "files": total,
        "downloaded": _count("downloaded"),
        "skipped": _count("exists", "skipped", "deleted_remote", "archived"),
        "blacklisted": _count("blacklisted"),
        "deduped": sum(1 for f in final_files if f.get("dedup")),
        # 判重拆两段：下载前命中 / 下载后 sha 命中（通知与面板分别展示）
        "dedup_pre": _dedup("pre"),
        "dedup_post": _dedup("post"),
        "failed": _count("failed", "missing"),
        "too_large": _count("too_large"),
        "cancelled": _count("cancelled"),
        "indexed": len(indexed_ids),
        "untagged": sum(1 for it in targets if it["id"] in indexed_ids and not it["tags"]),
        "retry_rounds": retry_round,
        "recovered": recovered,
        "by_user": control.stopped,
        "unfinished": sum(
            1 for f in final_files
            if f.get("status") in (None, "pending", "downloading", "paused")
        ),
        "thumbs": thumb_summary,
    }
    emit("summary", summary)
    return summary


async def save_thumb_l1(engine, out_dir: Path, msg, sha: str, *,
                        overwrite: bool = False) -> tuple[bool, str]:
    """用 Telegram 自带缩略图写 <sha>.thumb（方案 H1）。

    返回 (库里现在有图吗, 失败原因)。原因取值：flood_wait / no_thumbnail /
    download_failed / error。B 库的 thumb_state 三列归媒体端独占（方案 §2.1），
    下载端不记账，只落盘。
    """
    try:
        ok = await engine.download_thumbnail(msg, thumbs_dir_of(out_dir), sha,
                                             overwrite=overwrite)
    except TdFloodWait:
        return False, "flood_wait"
    except Exception:
        return False, "error"
    if ok:
        return True, ""
    if thumb_path(out_dir, sha).exists():
        # 本次没重下（已存在且未要求覆盖），仍然算有图；来源不覆盖
        return True, ""
    no_thumb = getattr(msg, "thumb_file_id", None) is None
    return False, "no_thumbnail" if no_thumb else "download_failed"


def make_l1_fetcher(out_dir: Path, cfg: dict | None = None,
                    engine=None) -> "callable":
    """构造给媒体端缩略图门禁（ensure_thumbs）用的 L1 回调（同步签名）。

    门禁跑在同步线程（归档/还原任务）里，而 engine.request 基于
    concurrent.futures.Future，任何事件循环都能驱动它，所以这里起一个短命循环调用。
    抢不到锁/未登录时返回 engine_unavailable，由 L2 接管，不阻断归档。
    调用方若已持有引擎（server 的归档任务），直接传 engine 复用。
    """
    out_dir = Path(out_dir).expanduser().resolve()

    def fetch(sha: str, msg_ids: list[int]) -> tuple[bool, str]:
        ids = [int(m) for m in (msg_ids or []) if m]
        if not ids:
            return False, "msg_deleted"

        async def run():
            nonlocal engine
            if engine is None:
                conf = cfg or load_config()
                try:
                    api_id, api_hash, _phone = resolve_credentials(conf, interactive=False)
                except (SystemExit, Exception):
                    return False, "engine_unavailable"
                proxy = parse_proxy(conf.get("proxy")) or auto_proxy()
                engine = get_engine(api_id, api_hash, proxy)
            if not engine.start():
                return False, "engine_unavailable"
            msgs = await engine.get_messages(ids[:100])
            msg = next(iter(msgs.values()), None)
            if msg is None:
                return False, "msg_deleted"
            # 覆盖：本地抽帧的图允许被 Telegram 原生图替换
            ok = await engine.download_thumbnail(
                msg, thumbs_dir_of(out_dir), sha, overwrite=True)
            if ok:
                return True, ""
            return False, ("no_thumbnail" if msg.thumb_file_id is None
                           else "download_failed")

        try:
            return asyncio.run(run())
        except InstanceBusy:
            return False, "engine_busy"
        except Exception as exc:
            return False, f"error:{exc.__class__.__name__}"

    return fetch


async def backfill_thumbs(engine, out_dir: Path, *, limit: int | None = None,
                          emit=None) -> dict:
    """为库里已有记录补齐 L1 缩略图：不下载媒体、不重新扫描。

    缩略图按内容 sha256 命名，同一内容的多条路径只生成一次。
    候选来自 A 库（下载流水，只读打开）；缩略图文件落 `.thumbs/`（两端共享盘）。
    本地抽帧（L2）与归档门禁归媒体端（../media/thumbs.py），本函数只补 L1。
    """
    out_dir = Path(out_dir).expanduser().resolve()
    db_path = out_dir / DB_NAME
    if not db_path.exists():
        emit = emit or (lambda name, payload: None)
        summary = {"total": 0, "done": 0, "failed": 0, "skipped": "no_a_db"}
        emit("thumbs_done", summary)
        return summary

    conn = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True, timeout=10)
    try:
        rows = conn.execute(
            "SELECT msg_id, sha256 FROM files "
            "WHERE msg_id IS NOT NULL AND kind IN "
            "('photo','video','animation','sticker','audio','document') "
            "ORDER BY msg_id"
        ).fetchall()
    finally:
        conn.close()

    pending: list[tuple[int, str]] = []
    seen: set[str] = set()
    for msg_id, sha in rows:
        if not sha or sha in seen:
            continue
        seen.add(sha)
        if not thumb_path(out_dir, sha).exists():
            pending.append((int(msg_id), sha))
    total = len(pending)
    if limit:
        pending = pending[:max(0, limit)]
    emit = emit or (lambda name, payload: None)
    emit("thumbs_start", {"total": total})

    done = failed = 0
    for start in range(0, len(pending), 100):
        chunk = pending[start:start + 100]
        try:
            msgs = await engine.get_messages([mid for mid, _ in chunk])
        except TdFloodWait as exc:
            await asyncio.sleep(exc.seconds + 1)
            msgs = {}
        except Exception:
            msgs = {}
        for mid, sha in chunk:
            msg = msgs.get(mid)
            ok, reason = False, "msg_deleted"
            if msg is not None:
                ok, reason = await save_thumb_l1(engine, out_dir, msg, sha,
                                                 overwrite=False)
            elif thumb_path(out_dir, sha).exists():
                ok = True
            if ok:
                done += 1
            else:
                failed += 1
        emit("thumbs_progress", {"done": done, "failed": failed,
                                 "total": total,
                                 "remaining": total - done - failed})

    summary = {"total": total, "done": done, "failed": failed}
    emit("thumbs_done", summary)
    return summary


async def backfill_durations(engine, out_dir: Path, *, limit: int | None = None,
                             emit=None) -> dict:
    """为库里已有音视频记录补齐时长：只读元数据，不下载媒体、不重新扫描。"""
    out_dir = Path(out_dir).expanduser().resolve()
    db_path = out_dir / DB_NAME
    if not db_path.exists():
        raise SystemExit(f"索引库不存在: {db_path}")

    emit = emit or (lambda name, payload: None)
    conn = open_a_db(db_path)
    try:
        rows = conn.execute(
            "SELECT DISTINCT msg_id FROM files WHERE msg_id IS NOT NULL "
            "AND duration IS NULL AND kind IN ('video','audio','voice') "
            "ORDER BY msg_id").fetchall()
        ids = [int(r[0]) for r in rows]
        if limit:
            ids = ids[:max(0, limit)]
        total = len(ids)
        emit("durations_start", {"total": total})
        records = load_records(out_dir / MESSAGES_NAME)
        done = failed = 0
        for start in range(0, total, 100):
            chunk = ids[start:start + 100]
            try:
                msgs = await engine.get_messages(chunk)
            except TdFloodWait as exc:
                await asyncio.sleep(exc.seconds + 1)
                msgs = {}
            except Exception:
                msgs = {}
            updates = []
            for mid in chunk:
                msg = msgs.get(mid)
                dur = msg.duration if msg is not None else None
                if dur:
                    updates.append((int(dur), mid))
                    rec = records.get(mid)
                    if rec is not None:
                        rec["duration"] = int(dur)
                    done += 1
                else:
                    failed += 1
            if updates:
                conn.executemany("UPDATE files SET duration=? WHERE msg_id=?", updates)
                conn.commit()
            emit("durations_progress", {"done": done, "failed": failed, "total": total,
                                        "remaining": total - done - failed})
    finally:
        conn.close()
    if total and done:
        save_records(out_dir / MESSAGES_NAME, records)  # 供后续重试任务复用
    summary = {"total": total, "done": done, "failed": failed}
    emit("durations_done", summary)
    return summary


async def backfill_metadata(engine, out_dir: Path, *, limit: int | None = None,
                            emit=None) -> dict:
    """为已有记录回填宽高/转发来源/音频元数据，并把原始消息 JSON 写入快照。

    只读元数据，不下载媒体、不重新扫描。适用于方案上线前已下载的存量库：
    消息还在收藏里时批量重拉一次即可，云端已删的无法回填。
    """
    out_dir = Path(out_dir).expanduser().resolve()
    db_path = out_dir / DB_NAME
    if not db_path.exists():
        raise SystemExit(f"索引库不存在: {db_path}")

    emit = emit or (lambda name, payload: None)
    conn = open_a_db(db_path)
    records = load_records(out_dir / MESSAGES_NAME)
    snapshot = RawSnapshot(out_dir / RAW_MESSAGES_NAME)
    try:
        rows = conn.execute(
            "SELECT DISTINCT msg_id FROM files WHERE msg_id IS NOT NULL ORDER BY msg_id"
        ).fetchall()
        ids = [int(r[0]) for r in rows]
        if limit:
            ids = ids[:max(0, limit)]
        total = len(ids)
        emit("metadata_start", {"total": total})
        done = failed = 0
        for start in range(0, total, 100):
            chunk = ids[start:start + 100]
            try:
                msgs = await engine.get_messages(chunk)
            except TdFloodWait as exc:
                await asyncio.sleep(exc.seconds + 1)
                msgs = {}
            except Exception:
                msgs = {}
            for mid in chunk:
                msg = msgs.get(mid)
                if msg is None:  # 已从收藏删除，无法回填
                    failed += 1
                    continue
                snapshot.write(mid, msg.raw)
                values = (msg.width, msg.height, msg.forward_from,
                          msg.forward_from_id, msg.forward_date,
                          msg.performer, msg.title, msg.unique_id)
                conn.execute(
                    "UPDATE files SET width=COALESCE(?,width), height=COALESCE(?,height), "
                    "forward_from=COALESCE(?,forward_from), "
                    "forward_from_id=COALESCE(?,forward_from_id), "
                    "forward_date=COALESCE(?,forward_date), "
                    "performer=COALESCE(?,performer), title=COALESCE(?,title), "
                    "remote_unique_id=COALESCE(?,remote_unique_id) "
                    "WHERE msg_id=?", (*values, mid))
                rec = records.get(mid)
                if rec is not None:
                    for key, value in zip(
                            ("width", "height", "forward_from", "forward_from_id",
                             "forward_date", "performer", "title",
                             "remote_unique_id"), values):
                        if value is not None:
                            rec[key] = value
                done += 1
            conn.commit()
            emit("metadata_progress", {"done": done, "failed": failed, "total": total,
                                       "remaining": total - done - failed})
    finally:
        snapshot.close()
        conn.close()
    if total and done:
        save_records(out_dir / MESSAGES_NAME, records)
    summary = {"total": total, "done": done, "failed": failed}
    emit("metadata_done", summary)
    return summary


def backfill_unique_ids(out_dir, *, limit: int | None = None,
                        emit=None) -> dict:
    """从 raw_messages.jsonl.gz 离线回填 files.remote_unique_id。

    无需登录、无需下载：按 msg_id 从 TDLib 原始快照里提取文件 remote.unique_id
    写回 files 表；text 行无文件，自然跳过。已非 NULL 的行不覆盖。
    第二阶段按库内 sha 传播：同 sha 即同内容，从已知 uid 的行借给缺 uid 的行
    （同 sha 对应多个 uid 时不可判定，跳过）。
    属于优化项（非硬前置）：历史消息多在增量水位以下，回填只为让未来新增的
    重复消息能就近命中第 2 层，回填不全也会自然落到第 3/4 层。
    """
    from td_engine import TdMessage
    out_dir = Path(out_dir).expanduser().resolve()
    db_path = out_dir / DB_NAME
    if not db_path.exists():
        raise SystemExit(f"索引库不存在: {db_path}")
    raw_path = out_dir / RAW_MESSAGES_NAME
    if not raw_path.exists():
        raise SystemExit(f"原始快照不存在: {raw_path}（需先扫描至少一次）")
    emit = emit or (lambda name, payload: None)
    # 同一 id 可能出现多行（重复扫描），取最后一条，与 RawSnapshot 读取约定一致
    latest: dict[int, dict] = {}

    def _warn(payload: dict) -> None:
        emit("unique_backfill_warn", payload)

    # 用容错读取：快照中间的坏 member 只跳过该段，不影响其余数据
    for line in read_raw_snapshot(raw_path, warn=_warn):
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            continue
        mid = rec.get("id")
        if mid is not None and rec.get("raw"):
            latest[int(mid)] = rec["raw"]
    conn = open_a_db(db_path)
    try:
        if limit:
            rows = conn.execute(
                "SELECT DISTINCT msg_id FROM files WHERE msg_id IS NOT NULL "
                "ORDER BY msg_id").fetchall()
            mids = [int(r[0]) for r in rows][:max(0, limit)]
        else:
            mids = list(latest.keys())
        total = len(mids)
        emit("unique_backfill_start", {"total": total})
        done = skipped = 0
        uid_map: dict[int, str] = {}
        for mid in mids:
            raw = latest.get(mid)
            uid = None
            if raw is not None:
                try:
                    uid = TdMessage(raw).unique_id
                except Exception:
                    uid = None
            if not uid:
                skipped += 1
                continue
            uid_map[mid] = uid
            cur = conn.execute(
                "UPDATE files SET remote_unique_id=? "
                "WHERE msg_id=? AND remote_unique_id IS NULL", (uid, mid))
            done += cur.rowcount
        # 第二阶段：库内按 sha 传播。同 sha 即同内容，但同一内容重复上传会得到不同
        # unique_id，故仅在「同 sha 只对应一个 uid」时采用，多值视为不可判定跳过。
        sha_rows = conn.execute(
            "SELECT a.path, a.msg_id, "
            "(SELECT MIN(b.remote_unique_id) FROM files b "
            " WHERE b.sha256=a.sha256 AND b.remote_unique_id IS NOT NULL), "
            "(SELECT COUNT(DISTINCT b.remote_unique_id) FROM files b "
            " WHERE b.sha256=a.sha256 AND b.remote_unique_id IS NOT NULL) "
            "FROM files a WHERE a.remote_unique_id IS NULL AND a.sha256 IS NOT NULL"
        ).fetchall()
        sha_filled = sha_ambiguous = 0
        for path, mid, uid, distinct in sha_rows:
            if not uid:
                continue
            if distinct > 1:
                sha_ambiguous += 1
                continue
            cur = conn.execute(
                "UPDATE files SET remote_unique_id=? "
                "WHERE path=? AND remote_unique_id IS NULL", (uid, path))
            sha_filled += cur.rowcount
            if mid is not None:
                uid_map.setdefault(int(mid), uid)
        conn.commit()
    finally:
        conn.close()
    # 同步 messages.jsonl：重试任务 build_retry_items 从那里取 uid，只补空缺不覆盖
    synced = 0
    records = load_records(out_dir / MESSAGES_NAME)
    for mid, uid in uid_map.items():
        rec = records.get(mid)
        if isinstance(rec, dict) and not rec.get("remote_unique_id"):
            rec["remote_unique_id"] = uid
            synced += 1
    if synced:
        save_records(out_dir / MESSAGES_NAME, records)
    summary = {"total": total, "done": done, "skipped": skipped,
               "sha_filled": sha_filled, "sha_ambiguous": sha_ambiguous,
               "messages_synced": synced}
    emit("unique_backfill_done", summary)
    return summary


def backfill_failed_cli(out_dir: Path, *, dry_run: bool = False,
                        emit=None) -> dict:
    """用存量 messages.jsonl 重建 A 库 failed_downloads（不需要登录 Telegram）。

    口径与下载时一致：file.status 属于 failed/missing/too_large/cancelled/blacklisted
    的写入 failed_downloads；其余（成功/正常跳过）确保表里没有该 msg_id 的残留。
    dry_run 时只统计不落库。
    """
    out_dir = Path(out_dir).expanduser().resolve()
    db_path = out_dir / DB_NAME
    if not db_path.exists():
        raise SystemExit(f"索引库不存在: {db_path}")
    records = load_records(out_dir / MESSAGES_NAME)
    if dry_run:
        written = sum(
            1 for rec in records.values()
            if isinstance(rec.get("file"), dict)
            and rec["file"].get("status") in FAILED_RECORD_STATUSES)
        return {"scanned": len(records), "written": written, "cleared": 0,
                "dry_run": True}
    conn = open_a_db(db_path)
    try:
        summary = backfill_failed_downloads(conn, records)
        conn.commit()
    finally:
        conn.close()
    summary["dry_run"] = False
    return summary


def cli_emit(name: str, payload: dict) -> None:
    """命令行下的进度输出。"""
    if name == "file_start":
        cli_emit.last_pct = -1
        print(f"[{payload['index']}] {payload['kind']:8s} {payload['name']} ({human(payload['size'])})")
    elif name == "file_progress":
        total = payload["total"]
        if total:
            pct = payload["received"] * 100 // total
            if pct != cli_emit.last_pct:
                cli_emit.last_pct = pct
                print(f"\r    下载 {pct:3d}%  {human(payload['received'])}/{human(total)}",
                      end="", flush=True)
        elif payload["received"] // (5 * 1024 * 1024) != cli_emit.last_pct:
            cli_emit.last_pct = payload["received"] // (5 * 1024 * 1024)
            print(f"\r    下载 {human(payload['received'])}", end="", flush=True)
    elif name == "file_done":
        if payload["status"] == "failed":
            print()
            print(f"    失败: {payload['error']}")
        elif payload["status"] == "cancelled":
            print()
            print("    已取消")
        else:
            print()
    elif name == "estimate":
        p = payload
        extra = (f"；已存在跳过 {p['skipped_files']} 个（{human(p['skipped_bytes'])}）"
                 if p["skipped_files"] else "")
        print(f"本次待下载：{p['pending_files']} 个文件，约 {human(p['pending_bytes'])}{extra}")
        if p["too_large_files"]:
            print(f"  超大跳过：{p['too_large_files']} 个，约 {human(p['too_large_bytes'])}")
        if p["disk_free"] is not None:
            print(f"  媒体库磁盘可用：{human(p['disk_free'])}")
        if p["cache_free"] is not None and not p["same_drive"]:
            print(f"  TDLib 缓存盘可用：{human(p['cache_free'])}")
        # 下载完成后是移动（同盘 rename / 跨盘 move），任一时刻磁盘上只有一份，
        # 因此缓存盘与媒体盘各自按待下载总量算，不存在 2 倍峰值。
        if p["disk_free"] is not None and p["disk_free"] < p["pending_bytes"]:
            print("  ! 媒体库磁盘可用空间不足")
        elif (p["cache_free"] is not None and p["cache_free"] < p["pending_bytes"]):
            print("  ! TDLib 缓存盘可用空间不足")
    elif name == "scanned":
        print(f"扫描完成: {payload['messages']} 条消息，文件 {payload['files']} 个。")
    elif name == "notice":
        print(f"\n  {payload.get('message', '')}")
    elif name == "retry_queue":
        print(f"首轮结束，进入失败重试：{payload['count']} 个文件（Ctrl+C 结束本次下载）")
    elif name == "retry_wait":
        message = payload.get("message")
        if message:
            print(message)
        else:
            print(f"等待 {payload['seconds']} 秒后进行第 {payload['round']} 轮重试"
                  f"（剩余 {payload['remaining']} 个）")
    elif name == "retry_round_done":
        print(f"第 {payload['round']} 轮重试完成：补回 {payload['recovered']} 个，"
              f"仍失败 {payload['remaining']} 个")
    elif name == "progress":
        if not payload.get("retry") and payload["checked"] % 20 == 0:
            print(f"--- 进度: 文件 {payload['checked']}/{payload['total']}，"
                  f"下载 {payload['downloaded']}，跳过 {payload['skipped']}，"
                  f"失败 {payload['failed']}，入库 {payload['indexed']} ---")
    elif name == "summary":
        print("\n完成:")
        print(f"  处理消息 {payload['messages']} 条，文件 {payload['files']} 个")
        print(f"  下载 {payload['downloaded']} 个，跳过 {payload['skipped']} 个，"
              f"失败 {payload['failed']} 个，超大跳过 {payload['too_large']} 个，"
              f"取消 {payload['cancelled']} 个")
        print(f"  入库 {payload['indexed']} 个（其中无标签 {payload['untagged']} 个）")
        if payload.get("retry_rounds"):
            print(f"  重试 {payload['retry_rounds']} 轮，补回 {payload['recovered']} 个")
        if payload.get("unfinished"):
            print(f"  未处理 {payload['unfinished']} 个（已结束，断点保留）")


cli_emit.last_pct = -1


async def run(args) -> None:
    out_dir = Path(args.dir).expanduser().resolve()
    if getattr(args, "watch_report", None):
        watch_report_cli(out_dir, args.watch_report)
        return

    if getattr(args, "watch_init", False):
        watch_init_cli()
        return

    # watch 模式在登录前就校验配置：配置没配好时立刻报错，而不是先弹 api_id 提示
    if getattr(args, "watch", False) or getattr(args, "watch_dry_run", False):
        import watch as _watch
        _cfg = _watch_config()
        try:
            _watch.require_enabled(_cfg)
        except _watch.WatchConfigError as exc:
            raise SystemExit(f"{exc}\n先运行: python tg_saver.py --watch-init")

    if getattr(args, "rebucket_media", False):
        dry_run = bool(getattr(args, "dry_run", False))
        print(f"{'预演' if dry_run else '迁移'}媒体分桶: {out_dir}")

        def rebucket_emit(name, payload):
            if name == "rebucket_progress":
                print(f"  已处理 {payload['done']}/{payload['total']}", flush=True)

        summary = rebucket_media(out_dir, dry_run=dry_run, emit=rebucket_emit)
        print(f"  移动 {summary['moved']}，沿用 {summary['adopted']}，孤儿 {summary['orphans']}，"
              f"跳过 {summary['skipped']}，缺失 {summary['missing']}，冲突 {summary['conflicts']}")
        if dry_run:
            print("  以上为预演结果，未改动磁盘与数据库；去掉 --dry-run 执行实际迁移。")
        return

    if getattr(args, "backfill_failed", False):
        dry_run = bool(getattr(args, "dry_run", False))
        print(f"{'预演' if dry_run else '回填'}失败流水: {out_dir}")
        summary = backfill_failed_cli(out_dir, dry_run=dry_run)
        print(f"  扫描消息 {summary['scanned']} 条，写入失败 {summary['written']} 条"
              f"，清理非失败记录 {summary['cleared']} 条")
        if dry_run:
            print("  以上为预演结果，未改动数据库；去掉 --dry-run 执行实际回填。")
        return

    if getattr(args, "backfill_unique_ids", False):
        print(f"离线回填 unique_id: {out_dir}")

        def uid_emit(name, payload):
            if name == "unique_backfill_start":
                print(f"  待处理 {payload['total']} 条消息")
            elif name == "unique_backfill_warn":
                print(f"  警告：raw 快照有 {payload['bad_segments']} 段损坏"
                      f"（跳过空隙 {payload['skipped_bytes']:,} 字节），已按段跳过")
            elif name == "unique_backfill_done":
                print(f"  回填 {payload['done']} 行，无文件跳过 {payload['skipped']} 条")

        summary = backfill_unique_ids(out_dir, limit=args.limit, emit=uid_emit)
        print(f"完成：回填 {summary['done']} 行，跳过 {summary['skipped']} 条")
        if summary.get("sha_filled"):
            print(f"  按同内容 sha 传播 {summary['sha_filled']} 行")
        if summary.get("sha_ambiguous"):
            print(f"  同 sha 对应多个 uid、无法判定 {summary['sha_ambiguous']} 行（已跳过）")
        if summary.get("messages_synced"):
            print(f"  messages.jsonl 同步 {summary['messages_synced']} 条 uid")
        return

    cfg = load_config()
    apply_cache_dir(cfg)  # 必须在 get_engine 之前：files_directory 只在初始化时读
    api_id, api_hash, phone = resolve_credentials(cfg)

    media_dir = out_dir / MEDIA_DIR_NAME
    media_dir.mkdir(parents=True, exist_ok=True)
    messages_path = out_dir / MESSAGES_NAME

    since, until = parse_date_range(args.since, args.until)
    only = {k.strip() for k in args.only.split(",") if k.strip()} if args.only else None
    if only:
        unknown = only - set(KINDS)
        if unknown:
            raise SystemExit(f"未知类型: {', '.join(sorted(unknown))}，可选: {', '.join(KINDS)}")

    proxy = parse_proxy(args.proxy or os.environ.get("TG_PROXY") or cfg.get("proxy"))
    if proxy is None and not args.no_auto_proxy:
        proxy = auto_proxy()

    if proxy:
        print(f"使用代理: {proxy_display(proxy)}")
        if getattr(args, "test_proxy", False):
            ok, msg = test_proxy(proxy)
            print(f"代理检活: {'通过' if ok else '失败'} - {msg}")
            if not ok:
                raise SystemExit(2)

    engine = get_engine(api_id, api_hash, proxy)
    if not engine.start():
        # 未登录：验证码来源 命令行参数 / 环境变量 / --wait-code 文件
        code = args.code or os.environ.get("TG_CODE")
        password = args.password or os.environ.get("TG_PASSWORD")
        if args.wait_code:
            await login_via_file(engine, phone, Path(args.wait_code).expanduser(), password)
        elif code:
            async def code_cb():
                return code

            async def pwd_cb():
                return password or ""
            await engine.ensure_login(phone, code_cb, pwd_cb)
        else:
            if not sys.stdin.isatty():
                raise RuntimeError(
                    "tdlib_db 未登录且当前环境无法交互，请运行: "
                    "python tg_saver.py --login --wait-code <验证码文件>")
            async def code_cb():
                return input("请输入登录验证码: ").strip()

            async def pwd_cb():
                return password or input("请输入两步验证密码: ").strip()
            await engine.ensure_login(phone, code_cb, pwd_cb)

    me = await engine.request({"@type": "getMe"})
    print(f"已登录: {me.get('first_name') or ''} ({me.get('id')})")
    if args.login:
        engine.close()
        print("登录成功，登录态已保存（tdlib_db/）。")
        return

    if getattr(args, "watch", False) or getattr(args, "watch_dry_run", False):
        await watch_run_cli(engine, out_dir,
                            force_dry_run=bool(getattr(args, "watch_dry_run", False)))
        return

    print(f"输出目录: {out_dir}")
    if getattr(args, "thumbs_only", False):
        print("补齐缩略图（不下载媒体、不重新扫描）...")

        def thumb_emit(name, payload):
            if name == "thumbs_start":
                print(f"  待补 {payload['total']} 个缩略图")
            elif name == "thumbs_progress":
                print(f"  已完成 {payload['done']}，失败/不可用 {payload['failed']}", flush=True)

        try:
            summary = await backfill_thumbs(engine, out_dir, limit=args.limit,
                                            emit=thumb_emit)
        finally:
            engine.close()
        print(f"缩略图补齐完成：新增 {summary['done']}，"
              f"失败/不可用 {summary['failed']}（待补 {summary['total']}）")
        return
    if getattr(args, "durations_only", False):
        print("补齐音视频时长（不下载媒体、不重新扫描）...")

        def duration_emit(name, payload):
            if name == "durations_start":
                print(f"  待补 {payload['total']} 条消息的时长")
            elif name == "durations_progress":
                print(f"  已完成 {payload['done']}，失败/不可用 {payload['failed']}", flush=True)

        try:
            summary = await backfill_durations(engine, out_dir, limit=args.limit,
                                               emit=duration_emit)
        finally:
            engine.close()
        print(f"时长补齐完成：新增 {summary['done']}，"
              f"失败/不可用 {summary['failed']}（待补 {summary['total']}）")
        return
    if getattr(args, "metadata_only", False):
        print("回填媒体元数据（不下载媒体、不重新扫描）...")

        def meta_emit(name, payload):
            if name == "metadata_start":
                print(f"  待补 {payload['total']} 条消息的元数据")
            elif name == "metadata_progress":
                print(f"  已完成 {payload['done']}，失败/不可用 {payload['failed']}", flush=True)

        try:
            summary = await backfill_metadata(engine, out_dir, limit=args.limit,
                                              emit=meta_emit)
        finally:
            engine.close()
        print(f"元数据回填完成：新增 {summary['done']}，"
              f"失败/不可用 {summary['failed']}（待补 {summary['total']}）")
        return
    print(f"并行下载数: {max(1, min(16, int(args.concurrency)))}（可用 --concurrency 调整，默认 {DEFAULT_CONCURRENCY}）")
    print("下载引擎: TDLib（多连接调度与断点续传由引擎内部管理）")
    if args.incremental:
        print("增量扫描消息（追平上次已入库水位即停，只下新内容）...")
    else:
        print("扫描消息（只读元数据，不下载）...")

    try:
        concurrency = max(1, min(16, int(args.concurrency)))
        await execute_job(
            engine, out_dir,
            since=since, until=until, only=only, limit=args.limit,
            incremental=args.incremental,
            max_size_mb=args.max_size, no_media=args.no_media,
            overwrite=args.overwrite, concurrency=concurrency,
            retry_failed=not args.no_retry,
            emit=cli_emit,
        )
    finally:
        engine.close()  # 让 TDLib 正常落盘（binlog flush）

    print(f"  消息记录: {out_dir / MESSAGES_NAME}")
    print(f"  索引库:   {out_dir / DB_NAME}")
    print(f"  媒体目录: {out_dir / 'media'}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="下载 Telegram 收藏 (Saved Messages) 中的全部内容",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("-d", "--dir", default="downloads", help="输出目录（默认 ./downloads）")
    parser.add_argument("-n", "--limit", type=int, help="最多处理最近 N 条消息")
    parser.add_argument("--since", help="起始日期，如 2026-01-01，之前的消息忽略")
    parser.add_argument("--until", help="截止日期，如 2026-12-31，之后的消息忽略")
    parser.add_argument("--only", help="只处理指定类型，逗号分隔: " + ",".join(KINDS))
    parser.add_argument("--max-size", type=float, metavar="MB", help="跳过大于 N MB 的文件")
    parser.add_argument("--no-media", action="store_true", help="只导出消息文本，不下载文件")
    parser.add_argument("--overwrite", action="store_true", help="覆盖已存在的文件（默认跳过）")
    parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY,
                        metavar="N", help=f"同时下载的文件数（默认 {DEFAULT_CONCURRENCY}，范围 1~16）")
    parser.add_argument("--no-retry", action="store_true",
                        help="首轮结束后不自动重试失败文件（默认持续重试，Ctrl+C 结束）")
    parser.add_argument("--incremental", action="store_true",
                        help="增量扫描：从新到旧扫，追平上次已入库的最大消息即停，"
                             "只处理新消息，用于转发进收藏后的定期入库")
    parser.add_argument("--proxy", help="代理：host:port、socks5://host:port、http://host:port"
                                        "（默认自动探测）")
    parser.add_argument("--test-proxy", action="store_true",
                        help="只做代理检活（TDLib testProxy），通过后继续下载")
    parser.add_argument("--no-auto-proxy", action="store_true", help="禁用代理自动探测")
    parser.add_argument("--code", help="登录验证码（非交互场景使用，也可用环境变量 TG_CODE）")
    parser.add_argument("--password", help="两步验证密码（也可用环境变量 TG_PASSWORD）")
    parser.add_argument("--wait-code", metavar="PATH", help="把该文件作为验证码来源，程序轮询等待（用于非交互环境）")
    parser.add_argument("--login", action="store_true", help="仅登录并保存 session")
    parser.add_argument("--thumbs-only", action="store_true",
                        help="只补齐已有文件的缩略图，不下载媒体、不重新扫描")
    parser.add_argument("--durations-only", action="store_true",
                        help="只补齐已有音视频文件的时长，不下载媒体、不重新扫描")
    parser.add_argument("--metadata-only", action="store_true",
                        help="只回填已有文件的宽高/转发来源/音频元数据，不下载媒体、不重新扫描")
    parser.add_argument("--backfill-unique-ids", action="store_true",
                        dest="backfill_unique_ids",
                        help="从 raw_messages.jsonl.gz 离线回填 files.remote_unique_id（判重用，"
                             "不需要登录 Telegram）")
    parser.add_argument("--rebucket-media", action="store_true",
                        help="把存量媒体整理到 media/YYYY/MM/ 分桶目录（不需要登录 Telegram）")
    parser.add_argument("--backfill-failed", action="store_true", dest="backfill_failed",
                        help="用存量 messages.jsonl 重建 A 库 failed_downloads 失败流水"
                             "（不需要登录 Telegram）")
    parser.add_argument("--watch", action="store_true",
                        help="常驻监听目标群，把管理员发的媒体在撤回前转发进收藏（见 watch.py）")
    parser.add_argument("--watch-dry-run", action="store_true", dest="watch_dry_run",
                        help="同 --watch，但只观察不转发（强制 dry_run，覆盖配置）")
    parser.add_argument("--watch-report", nargs="?", const="today", metavar="YYYY-MM-DD",
                        dest="watch_report",
                        help="打印某天的监听拦截/命中报告（默认今天）")
    parser.add_argument("--watch-init", action="store_true", dest="watch_init",
                        help="交互式配置 watch.target_chat_id 与 sender_allow 并写入 config.json")
    parser.add_argument("--dry-run", action="store_true",
                        help="配合 --rebucket-media / --backfill-failed：只预演统计，不落库")
    return parser


def _watch_ledger_path(out_dir: Path) -> Path:
    """监听台账固定放全局 index.sqlite 旁（与媒体库无关，不随库迁移）。"""
    return Path(out_dir) / "watch.sqlite"


def _watch_config() -> dict:
    import watch as watch_mod
    try:
        return watch_mod.normalize_config(load_config().get("watch"))
    except watch_mod.WatchConfigError as exc:
        raise SystemExit(f"watch 配置错误: {exc}")


def watch_report_cli(out_dir: Path, date: str) -> None:
    """--watch-report：打印某天的命中/拦截报告（不连网、不需要登录）。"""
    import watch as watch_mod
    if date in ("today", "", None):
        date = datetime.now().date().isoformat()
    try:
        datetime.fromisoformat(date)
    except ValueError:
        raise SystemExit(f"日期格式错误: {date}（应为 YYYY-MM-DD）")
    ledger_path = _watch_ledger_path(out_dir)
    if not ledger_path.exists():
        raise SystemExit(f"没有监听台账: {ledger_path}（先用 --watch 跑一段观察期）")
    ledger = watch_mod.WatchLedger(ledger_path)
    try:
        cfg = _watch_config()
        print(f"== {date} 监听报告 ({ledger_path}) ==")
        print(watch_mod.format_report(ledger, date, cfg.get("windows")))
    finally:
        ledger.close()


def watch_init_cli() -> None:
    """--watch-init：交互式从最近会话选群、勾白名单，落盘到 config.json。

    需要登录态，但这里不连网：只用本地已同步的 chat 列表不可靠，
    因此走 engine 的 getChats。为保持简单，这里只做「按 chat_id 手填 + 白名单手填」，
    真正的「最近会话选择」放到后续 P2 的 Web 页。
    """
    print("配置 watch 段（目标群 chat_id 为 -100 开头的超级群 ID）。")
    raw = input("目标群 chat_id（如 -1001234567890）: ").strip()
    try:
        chat_id = int(raw)
    except ValueError:
        raise SystemExit("chat_id 必须是整数")
    allow_raw = input("允许转发的发送者 user_id（逗号分隔）: ").strip()
    try:
        allow = [int(x) for x in allow_raw.replace("，", ",").split(",") if x.strip()]
    except ValueError:
        raise SystemExit("user_id 必须是整数，用逗号分隔")
    if not allow:
        raise SystemExit("发送者白名单不能为空")
    cfg = load_config()
    section = cfg.get("watch") or {}
    section.update({"enabled": True, "target_chat_id": chat_id,
                    "sender_allow": allow, "dry_run": True})
    cfg["watch"] = section
    save_config(cfg)
    print(f"已写入 config.json：target_chat_id={chat_id} sender_allow={allow} dry_run=true")
    print("下一步：python tg_saver.py --watch --dry-run 跑观察期。")


async def watch_run_cli(engine, out_dir: Path, *, force_dry_run: bool = False) -> None:
    """--watch / --watch-dry-run：起常驻监听，直到 Ctrl+C。"""
    import watch as watch_mod
    cfg = _watch_config()
    if force_dry_run:
        cfg["dry_run"] = True
    try:
        watch_mod.require_enabled(cfg)
    except watch_mod.WatchConfigError as exc:
        raise SystemExit(f"{exc}\n先运行: python tg_saver.py --watch-init")

    ledger = watch_mod.WatchLedger(_watch_ledger_path(out_dir))
    mode = "dry-run（只观察，不转发）" if cfg["dry_run"] else "真转发"
    print(f"监听模式: {mode}")
    print(f"目标群: {cfg['target_chat_id']}  白名单: {cfg['sender_allow']}")
    print(f"发送窗口: {', '.join(cfg.get('windows') or [])}  相册策略: {cfg['album_strategy']}")
    print(f"台账: {_watch_ledger_path(out_dir)}")

    def on_alarm(msg: str) -> None:
        print(f"[告警] {msg}", flush=True)

    svc = watch_mod.WatchService(engine, cfg, ledger, out_dir=out_dir, on_alarm=on_alarm)
    try:
        svc.start()
    except watch_mod.WatchConfigError as exc:
        ledger.close()
        raise SystemExit(f"启动失败: {exc}")
    print("监听已启动（Ctrl+C 停止）。")
    try:
        while True:
            await asyncio.sleep(3600)
    except (KeyboardInterrupt, asyncio.CancelledError):
        print("\n正在停止监听...")
    finally:
        svc.stop()
        ledger.close()
        try:
            engine.close()
        except Exception:
            pass
        print("监听已停止。")


def main() -> None:
    args = build_parser().parse_args()
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        print("\n已中断，进度已保存，下次运行会自动续传。")
    except InstanceBusy as exc:  # 另一个进程正开着 TDLib（方案 C3）
        sys.exit(f"无法启动：{exc}")
    except (TdError, TdFloodWait) as exc:
        sys.exit(f"Telegram 接口错误: {exc}")


if __name__ == "__main__":
    main()
