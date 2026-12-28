#!/usr/bin/env python3
"""收藏下载器的本地 Web 界面（下载器服务，默认 0.0.0.0:8765，局域网可访问）。

    python server.py            # 默认 http://127.0.0.1:8765（局域网用本机 IP:8765）
    python server.py --port 9000 --no-browser
    python server.py --host 127.0.0.1   # 仅本机访问

本服务只负责下载 / 清理收藏 / 采集监听，持有 tdlib_db。
媒体浏览、冷归档、库管理已拆分到独立进程 media_service.py（默认 8766），
两套页面各自闭环、互不跳转。

页面（侧边栏互链）：
    /download.html  选择日期范围发起下载、查看进度、取消单个文件
    /cleanup.html   清理收藏
    /watch.html     采集监听
    /               自动跳转到 /download.html
"""

from __future__ import annotations

import argparse
import asyncio
import json
import mimetypes
import os
import socket
import sqlite3
import threading
import time
import urllib.parse
import uuid
import webbrowser
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import tg_saver as t
import td_engine
import dl_store as ml
from dl_store import (
    resolve_library, online_libraries, library_snapshot, date_bounds,
    lan_addresses, connect_db as _connect, has_deleted_table as _has_deleted_table,
)
import watch as watch_mod
import notify as notify_mod
import health as health_mod

BASE_DIR = Path(__file__).resolve().parent
WEB_DIR = BASE_DIR / "web"

COUNTER_KEYS = ("downloaded", "skipped", "failed", "blacklisted",
                "too_large", "cancelled", "indexed", "untagged",
                "dedup_pre", "dedup_post")
FAIL_ACTIONS = ("blacklist", "retry")  # 失败去向：加入黑名单 / 进失败重试（互斥）
SPEED_WINDOW = 5.0        # 速度统计的滑动窗口（秒），覆盖几个 512KB 分块，抹平分块锯齿
SPEED_MIN_INTERVAL = 0.4  # 两次速度更新的最小间隔，避免多客户端轮询时过度平滑
UNTAGGED_TAG = "__untagged__"  # /api/files?tag=... 的哨兵值：筛选无标签文件

# asyncio.run() 收尾卡死防护：
# Python 3.10 的 asyncio.run() 在收尾时对残留 task 用裸 gather 等待，只要有一个
# task 在收到 cancel 后仍不退出（例如 finally 里再 await、或跨线程 future 卡住），
# worker 线程就永久停在 runners.py:63，异常/状态永远传不回来 -> 界面假 running。
# 这里给收尾加超时上限：到点就强制关闭 loop，保证线程必然退出、状态必然落定。
PIPELINE_SHUTDOWN_TIMEOUT = 10.0  # 取消残留 task 后最多等多少秒

# 下载任务持久化：每次「开始下载」生成一条记录，重启后仍可看到并继续。
# 只保存任务定义与统计，不保存文件清单——继续时重新扫描收藏，已下载文件按本地存在跳过。
TASKS_PATH = BASE_DIR / "tasks.json"
TASK_KEEP = 50                  # 已结束任务最多保留条数
TASK_LIVE_STATES = {"scanning", "running", "retrying", "paused", "stopping"}
TASK_WRITE_INTERVAL = 1.5       # 运行中统计写盘的最小间隔（秒）



def precondition_error() -> str | None:
    """Web 后台线程没有 stdin：凭据 / 会话缺失必须在启动任务前直接报错。

    否则 resolve_credentials() 会卡在 input() 上，界面永远停在「扫描中」。
    """
    try:
        cfg = t.load_config()
    except SystemExit as exc:
        return str(exc)
    missing = [
        key for key, env in (("api_id", "TG_API_ID"), ("api_hash", "TG_API_HASH"))
        if not os.environ.get(env) and not cfg.get(key)
    ]
    if missing:
        return "缺少 API 凭据，请先在命令行运行：python tg_saver.py --login"
    if not (t.BASE_DIR / "tdlib_db" / "td.binlog").exists():
        return "tdlib_db 未登录，请先在命令行运行：python tg_saver.py --login"
    return None


# --------------------------------------------------------------------------- #
# 采集（watch）监听器
# 台账固定落在 ./downloads/watch.sqlite（与库无关，不随库迁移）。
# 监听器现在跑在**本进程**里：tdlib_db 同一时刻只允许一个进程持有，
# 另起 CLI 会抢锁，导致 Web 一发起下载就 InstanceBusy。
# 启用后本进程从启动即持有 TDLib，命令行维护命令需先停服务。
# --------------------------------------------------------------------------- #
WATCH_LEDGER_PATH = BASE_DIR / "downloads" / "watch.sqlite"
WATCH_SVC = None          # watch_mod.WatchService | None
WATCH_LEDGER = None       # watch_mod.WatchLedger | None
WATCH_ERROR: str | None = None


def _watch_config() -> dict:
    try:
        return watch_mod.normalize_config(t.load_config().get("watch"))
    except watch_mod.WatchConfigError:
        return dict(watch_mod.DEFAULTS)


def _open_watch_ledger() -> watch_mod.WatchLedger | None:
    """台账不存在时返回 None（绝不因查询而创建空库）。"""
    if not WATCH_LEDGER_PATH.exists():
        return None
    return watch_mod.WatchLedger(WATCH_LEDGER_PATH)


# --------------------------------------------------------------------------- #
# 采集对账判重：一条采集命中是否「库里已存在」。
# 口径与下载判重一致——A 库 files 里已有同 remote_unique_id（兜底同名同大小）即算重复。
# --------------------------------------------------------------------------- #
def _chunks(seq: list, size: int = 400):
    for i in range(0, len(seq), size):
        yield seq[i:i + size]


def _library_dup_lookup(unique_ids, name_sizes) -> tuple[set[str], set[tuple[str, int]]]:
    """在 A 库里查这些内容身份是否已存在；返回 (已存在的 unique_id 集合, 同名同大小集合)。"""
    uids = {u for u in unique_ids if u}
    pairs = {(str(n), int(s or 0)) for n, s in name_sizes if n}
    found_uid: set[str] = set()
    found_pair: set[tuple[str, int]] = set()
    if not uids and not pairs:
        return found_uid, found_pair
    for lib in t.load_libraries()[0] or []:
        db_path = t.library_index_db_path(lib)
        if not db_path.exists():
            continue
        try:
            conn = t.open_a_db(db_path)
        except Exception:
            continue
        conn.row_factory = sqlite3.Row
        try:
            has_uid = any(r[1] == "remote_unique_id"
                          for r in conn.execute("PRAGMA table_info(files)"))
            if has_uid and uids:
                for chunk in _chunks(sorted(uids)):
                    q = ",".join("?" * len(chunk))
                    for row in conn.execute(
                            f"SELECT remote_unique_id FROM files"
                            f" WHERE remote_unique_id IN ({q})", chunk):
                        found_uid.add(row[0])
            if pairs:
                for chunk in _chunks(sorted({n for n, _ in pairs})):
                    q = ",".join("?" * len(chunk))
                    for row in conn.execute(
                            f"SELECT name, size FROM files WHERE name IN ({q})", chunk):
                        key = (str(row[0] or ""), int(row[1] or 0))
                        if key in pairs:
                            found_pair.add(key)
        except sqlite3.DatabaseError:
            pass
        finally:
            conn.close()
    return found_uid, found_pair


def _hit_is_duplicate(hit: dict, found_uid: set[str],
                      found_pair: set[tuple[str, int]]) -> bool:
    """单条采集命中是否命中了库里已有内容（先按内容身份，再兜底同名同大小）。"""
    uid = hit.get("unique_id")
    if uid and uid in found_uid:
        return True
    name = hit.get("file_name")
    return bool(name) and (str(name), int(hit.get("file_size") or 0)) in found_pair


def _lookup_hits_dups(hits: list[dict]) -> tuple[set[str], set[tuple[str, int]]]:
    return _library_dup_lookup(
        [h.get("unique_id") for h in hits],
        [(h.get("file_name"), h.get("file_size")) for h in hits])


# 判重结果短缓存：采集页每 5 秒轮询一次，避免每次重扫整库。
_DUP_CACHE: dict[str, tuple[float, set, set]] = {}
_DUP_TTL_S = 15


def _lookup_hits_dups_cached(hits: list[dict]) -> tuple[set[str], set[tuple[str, int]]]:
    uids = sorted({h.get("unique_id") for h in hits if h.get("unique_id")})
    names = sorted({str(h.get("file_name")) for h in hits if h.get("file_name")})
    key = f"{len(uids)}|{hash(tuple(uids))}|{len(names)}|{hash(tuple(names))}"
    now = time.time()
    hit = _DUP_CACHE.get(key)
    if hit and now - hit[0] < _DUP_TTL_S:
        return hit[1], hit[2]
    uid_set, pair_set = _lookup_hits_dups(hits)
    _DUP_CACHE.clear()
    _DUP_CACHE[key] = (now, uid_set, pair_set)
    return uid_set, pair_set


def _window_bounds(key: str, delay: int):
    """对账 key（<date>@<HH:MM>）→ (窗口起点, 终点)；格式异常返回 None。"""
    date_part, _, label = str(key or "").partition("@")
    try:
        hh, mm = (int(x) for x in label.split(":"))
        start = datetime.fromisoformat(date_part).replace(
            hour=hh, minute=mm, second=0, microsecond=0)
    except (TypeError, ValueError):
        return None
    return start, start + timedelta(minutes=delay)


def _current_window(cfg: dict, now: datetime) -> tuple[str, datetime, datetime] | None:
    """最近一个已开始的发送窗口（label, start, end=start+delay）。"""
    delay = int(cfg.get("reconcile_delay_min") or 30)
    best: tuple[str, datetime, datetime] | None = None
    for label in cfg.get("windows") or []:
        try:
            hh, mm = (int(x) for x in str(label).split(":"))
        except (TypeError, ValueError):
            continue
        start = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if start > now:
            start -= timedelta(days=1)
        if best is None or start > best[1]:
            best = (str(label), start, start + timedelta(minutes=delay))
    return best


def watch_status() -> dict:
    cfg = _watch_config()
    now = datetime.now()
    ledger = _open_watch_ledger()
    current = None
    wstats = None
    today_stats = None
    last_hit = None
    ledger_info = {"path": str(WATCH_LEDGER_PATH), "exists": ledger is not None,
                   "updated_ago_s": None}
    if ledger is not None:
        try:
            cur = _current_window(cfg, now)
            if cur:
                label, start, end = cur
                current = {"label": label, "start": start.isoformat(timespec="seconds"),
                           "end": end.isoformat(timespec="seconds")}
                wstats = ledger.window_stats(start, end)
            day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
            today_stats = ledger.window_stats(day_start, day_start + timedelta(days=1))
            # 今日重复：命中里「库里已存在」的条数（按内容身份判重）
            today_hits = [dict(r) for r in
                          ledger.hits_between(day_start, day_start + timedelta(days=1))]
            found_uid, found_pair = _lookup_hits_dups_cached(today_hits)
            today_stats["duplicates"] = sum(
                1 for h in today_hits if _hit_is_duplicate(h, found_uid, found_pair))
            last_hit = ledger.last_hit()
            mtime = WATCH_LEDGER_PATH.stat().st_mtime
            ledger_info["updated_ago_s"] = int(now.timestamp() - mtime)
        finally:
            ledger.close()
    return {
        "config": {
            "enabled": bool(cfg.get("enabled")),
            "target_chat_id": cfg.get("target_chat_id"),
            "target_title": cfg.get("target_title") or "",
            "sender_allow": list(cfg.get("sender_allow") or []),
            "sender_labels": dict(cfg.get("sender_labels") or {}),
            "dry_run": bool(cfg.get("dry_run", True)),

            "album_strategy": cfg.get("album_strategy"),
            "windows": list(cfg.get("windows") or []),
            "reconcile_delay_min": cfg.get("reconcile_delay_min"),
            "forward_gap_ms": cfg.get("forward_gap_ms"),
            "max_forwards_per_minute": cfg.get("max_forwards_per_minute"),
            "media_kinds": list(cfg.get("media_kinds") or []),
        },
        "ledger": ledger_info,
        "current_window": current,
        "window_stats": wstats,
        "today_stats": today_stats,
        "last_hit": last_hit,
        "now": now.isoformat(timespec="seconds"),
        "listener": _listener_snapshot(),
    }


def _listener_snapshot() -> dict:
    """监听器运行时状态；未启用/启动失败时给出原因，页面上能直接看出区别。"""
    if WATCH_SVC is None:
        return {"running": False, "error": WATCH_ERROR, "hosted": True}
    try:
        snap = dict(WATCH_SVC.snapshot())
    except Exception as exc:  # 快照失败不能拖垮状态接口
        snap = {"running": False, "error": f"读取监听状态失败：{exc}"}
    snap["hosted"] = True
    return snap


def watch_history(date: str | None, limit: int, days: int = 30) -> dict:
    cfg = _watch_config()
    ledger = _open_watch_ledger()
    if ledger is None:
        return {"days": [], "hits": [], "reconcile": [], "exists": False}
    try:
        now = datetime.now()
        end = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        start = end - timedelta(days=max(1, days))
        # 对账列表：命中数现算，重复数读对账时刻的快照（下载前）。
        # 实时重算会在增量下载入库后变成「全部命中都重复」，历史窗口永久失真。
        delay = int(cfg.get("reconcile_delay_min") or 30)
        rec = ledger.reconcile_status()
        for row in rec:
            b = _window_bounds(row.get("key"), delay)
            if not b:
                row["hits"] = None
                continue
            row["hits"] = ledger.count_hits(b[0], b[1])
        return {
            "exists": True,
            "days": ledger.aggregate_days(start, end),
            "hits": ledger.recent_hits(limit=limit, date=date or None),
            "reconcile": rec,
            "windows": list(cfg.get("windows") or []),
        }
    finally:
        ledger.close()


def watch_reconcile_detail(key: str) -> dict:
    """单个对账窗口的下钻：命中文件清单，并标出哪些「库里已存在（重复）」。"""
    cfg = _watch_config()
    delay = int(cfg.get("reconcile_delay_min") or 30)
    b = _window_bounds(key, delay)
    if not b:
        return {"ok": False, "error": "对账窗口格式不正确"}
    ledger = _open_watch_ledger()
    if ledger is None:
        return {"ok": False, "error": "台账不存在"}
    try:
        hits = [dict(r) for r in ledger.hits_between(b[0], b[1])]
        found_uid, found_pair = _lookup_hits_dups_cached(hits)
        files = []
        dup_count = 0
        for h in hits:
            dup = _hit_is_duplicate(h, found_uid, found_pair)
            dup_count += 1 if dup else 0
            files.append({
                "msg_id": h.get("source_msg_id"),
                "file_name": h.get("file_name"),
                "unique_id": h.get("unique_id"),
                "kind": h.get("kind"),
                "size": h.get("file_size"),
                "status": h.get("status"),
                "created_at": h.get("created_at"),
                "duplicate": dup,
            })
        return {"ok": True, "key": key,
                "start": b[0].isoformat(timespec="seconds"),
                "end": b[1].isoformat(timespec="seconds"),
                "hits": len(files), "duplicates": dup_count, "files": files}
    finally:
        ledger.close()


def _watch_engine():
    """取（必要时启动）本进程的 TDLib 引擎；未登录直接抛错。

    与下载/清理共用同一个单例：tdlib_db 同一时刻只允许一个进程持有。
    """
    host_cfg = t.load_config()
    api_id, api_hash, _phone = t.resolve_credentials(host_cfg, interactive=False)
    proxy = t.parse_proxy(host_cfg.get("proxy")) or t.auto_proxy()
    engine = td_engine.get_engine(api_id, api_hash, proxy)
    if not engine.start():
        raise RuntimeError("tdlib_db 未登录，请先运行：python tg_saver.py --login")
    return engine


WATCH_PROBE_LOCK = threading.Lock()  # 串行化检测：避免并发点按钮把 TDLib 请求打乱
HEALTH_LOCK = threading.Lock()  # 手动自检串行化：避免并发点击重复跑联网校验


def watch_probe(body: dict) -> dict:
    """只读检测：解析群 + 白名单成员 → getChat → 拉群内最新一条消息 → 核对成员是否在群内。

    不写 config.json、不动台账，页面「检测接入」按钮直接调它。
    """
    try:
        chat_ref = watch_mod.parse_chat_ref(
            body.get("target", body.get("target_chat_id")))
    except watch_mod.WatchConfigError as exc:
        return {"ok": False, "error": str(exc)}
    refs = []
    for item in watch_mod.split_refs(body.get("senders", body.get("sender_allow"))):
        try:
            refs.append(watch_mod.parse_user_ref(item))
        except watch_mod.WatchConfigError as exc:
            return {"ok": False, "error": str(exc)}
    try:
        engine = _watch_engine()
    except SystemExit as exc:  # resolve_credentials 缺凭据时是 SystemExit
        return {"ok": False, "error": str(exc)}
    except Exception as exc:
        return {"ok": False, "error": f"TDLib 启动失败：{exc}"}
    with WATCH_PROBE_LOCK:
        try:
            return asyncio.run(watch_mod.inspect_target(engine, chat_ref, refs))
        except Exception as exc:
            return {"ok": False, "error": f"检测失败：{exc}"}


def watch_chats(query: str = "", limit: int = 20) -> dict:
    """按群名搜索可用作采集目标的超级群（页面「搜索群组」用）。"""
    try:
        engine = _watch_engine()
    except SystemExit as exc:
        return {"ok": False, "error": str(exc)}
    except Exception as exc:
        return {"ok": False, "error": f"TDLib 启动失败：{exc}"}
    with WATCH_PROBE_LOCK:
        try:
            chats = asyncio.run(watch_mod.search_chats(engine, query, limit))
        except Exception as exc:
            return {"ok": False, "error": f"搜索失败：{exc}"}
    return {"ok": True, "chats": chats}


def watch_save(body: dict) -> tuple[dict, int]:
    """保存目标群/白名单：先检测，通过才落盘，然后热重启监听线程。

    检测不通过时返回 400 并带回完整检测结果，页面可以展示问题并让用户
    「强制保存」（force=true）——配置是用户的，但不能在不知情的情况下写坏。
    """
    probe = watch_probe(body)
    force = bool(body.get("force"))
    chat = probe.get("chat") or {}
    # 群 ID 都拿不到就没有可写的目标，无论是否 force 都不能保存
    if not int(chat.get("id") or 0):
        return {"ok": False,
                "error": probe.get("error") or "没能解析出群 ID，配置未保存",
                "result": probe}, 400
    if not probe.get("ok") and not force:
        return {"ok": False,
                "error": "检测未通过，配置未保存（可修正后重试，或选择强制保存）",
                "result": probe}, 400

    allow: list[int] = []
    labels: dict[str, str] = {}
    for s in probe.get("senders") or []:
        uid = s.get("user_id")
        if not uid:
            continue
        allow.append(int(uid))
        # 展示名用录入时填的内容（如 @abc），而不是账号昵称，方便与手填值核对
        labels[str(uid)] = (str(s.get("input") or "").strip()
                            or s.get("name") or s.get("username") or str(uid))
    if not allow:
        return {"ok": False,
                "error": "没有解析出任何白名单成员（user_id 或 @用户名），配置未保存",
                "result": probe}, 400

    cfg = t.load_config()
    section = dict(cfg.get("watch") or {})
    section["target_chat_id"] = int(chat["id"])
    section["target_title"] = chat.get("title") or ""
    if allow:
        section["sender_allow"] = allow
        section["sender_labels"] = labels
    if "dry_run" in body:
        section["dry_run"] = bool(body["dry_run"])
    if "enabled" in body:
        section["enabled"] = bool(body["enabled"])
    if not section.get("sender_allow"):
        return {"ok": False, "error": "白名单不能为空，配置未保存",
                "result": probe}, 400
    try:
        section = watch_mod.normalize_config(section)
    except watch_mod.WatchConfigError as exc:
        return {"ok": False, "error": str(exc), "result": probe}, 400
    cfg["watch"] = section
    t.save_config(cfg)

    listener = reload_watch_listener()
    return {
        "ok": True, "result": probe, "listener": listener,
        "saved": {
            "target_chat_id": section["target_chat_id"],
            "target_title": section["target_title"],
            "sender_allow": list(section["sender_allow"]),
            "sender_labels": dict(section.get("sender_labels") or {}),
            "dry_run": bool(section.get("dry_run", True)),
            "enabled": bool(section.get("enabled")),
        },
    }, 200


def reload_watch_listener() -> dict:
    """配置改动后重启监听线程：stop 会 flush 缓冲并退订，新线程重新 getChat 自检。"""
    global WATCH_ERROR
    old = WATCH_SVC
    WATCH_ERROR = None
    stop_watch_listener()
    if old is not None and old.running:
        WATCH_ERROR = "旧监听线程未能按时退出，配置已保存，但需要重启服务才会完全生效"
        return _listener_snapshot()
    start_watch_listener()
    return _listener_snapshot()


def start_watch_listener() -> None:
    """在 Web 进程内启动采集监听（单次启动，失败只记原因不阻断开服）。"""
    global WATCH_SVC, WATCH_LEDGER, WATCH_ERROR
    if WATCH_SVC is not None:
        return
    cfg = _watch_config()
    if not cfg.get("enabled"):
        print("  采集监听：未启用（config.json 里 watch.enabled=false）")
        return
    ledger = None
    try:
        engine = _watch_engine()
        ledger = watch_mod.WatchLedger(WATCH_LEDGER_PATH)
        svc = watch_mod.WatchService(
            engine, cfg, ledger, out_dir=BASE_DIR / "downloads",
            on_alarm=lambda msg: print(f"  [采集告警] {msg}"),
            on_reconcile=_incremental_tick,
            on_reconcile_report=_notify_reconcile)
        svc.start()
    except Exception as exc:  # 配置/凭据/网络/锁冲突都在这里落成可见状态
        WATCH_ERROR = str(exc)
        print(f"  ! 采集监听未启动：{exc}")
        if ledger is not None:
            try:
                ledger.close()
            except Exception:
                pass
        return
    WATCH_SVC, WATCH_LEDGER = svc, ledger
    mode = "dry-run（只记录不转发）" if cfg.get("dry_run") else "真转发"
    title = f"《{cfg['target_title']}》" if cfg.get("target_title") else ""
    print(f"  采集监听已启动：群 {title}{cfg['target_chat_id']}，"
          f"白名单 {cfg['sender_allow']}，{mode}")
    print(f"  采集台账：{WATCH_LEDGER_PATH}")


def stop_watch_listener() -> None:
    """退出前收尾：先停监听线程（会 flush 缓冲），再关台账（TDLib 由调用方关闭）。"""
    global WATCH_SVC, WATCH_LEDGER
    svc, ledger = WATCH_SVC, WATCH_LEDGER
    WATCH_SVC = WATCH_LEDGER = None
    if svc is not None:
        try:
            svc.stop()
        except Exception as exc:
            print(f"  ! 停止采集监听出错：{exc}")
    if ledger is not None:
        try:
            ledger.close()
        except Exception:
            pass


def _notify_reconcile(rows: list[dict]) -> None:
    """对账回调：先补算「重复」，再发钉钉通知（静默时段内不发）。

    判重在本轮回调里同步完成——此时增量下载还没跑，A 库里是「下载前」的状态。
    跑在下载之后算，本批命中刚入库，重复数必然等于命中数。
    """
    ledger = WATCH_LEDGER
    if ledger is not None:
        for row in rows:
            try:
                hits = [dict(r) for r in ledger.hits_between(row["start"], row["end"])]
            except Exception:
                continue
            if not hits:
                row["duplicates"] = 0
                continue
            found_uid, found_pair = _lookup_hits_dups(hits)
            row["duplicates"] = sum(
                1 for h in hits if _hit_is_duplicate(h, found_uid, found_pair))
    cfg = notify_mod.normalize_config(t.load_config().get("notify"))
    if not notify_mod.reconcile_enabled(cfg):
        return
    notify_mod.send_reconcile_async(cfg, rows)


# --------------------------------------------------------------------------- #
# 增量扫描：监听器只负责把资源转发进收藏，入库由对账触发跑一次。
# 每个到期窗口对账结束后调用 _incremental_tick；下载/清理忙碌时跳过，不排队。
# --------------------------------------------------------------------------- #
def _incremental_tick(checked: int = 0) -> None:
    """对账完成后跑一次增量扫描；被占用的资源跳过，不排队。"""
    if JOB.running or CLEANUP.running:
        return
    lib = t.active_library()
    if lib is None or not t.library_out_dir(lib).exists():
        return
    problem = precondition_error()
    if problem:
        return
    print(f"  [增量扫描] 对账 {checked} 个窗口后开始：库 {lib['name']}")
    JOB.control = t.JobControl()
    JOB.reset("running")
    # 增量扫描也落一条任务记录，使其与手动下载一样出现在任务清单里（可继续/可删）
    params = {"incremental": True}
    params.update(parse_job_params(params))
    task = _task_create(params, lib)
    with JOB.lock:
        JOB.task_id = task["id"]
        JOB.library_id = lib["id"]
        JOB.library_name = lib["name"]
    run_job(params, lib)


# --------------------------------------------------------------------------- #
# 钉钉通知调度：白天整点发下载进度，早上总结夜间下载与采集窗口。
# 与下载/采集同进程，避免多进程读同一批 sqlite 时互相干扰。
# --------------------------------------------------------------------------- #
NOTIFY: notify_mod.NotifyScheduler | None = None


def start_notify_scheduler() -> dict:
    """按当前 config.json 启动通知调度线程；已在跑则直接返回运行状态。"""
    global NOTIFY
    if NOTIFY is not None:
        return _notify_snapshot()
    cfg = notify_mod.normalize_config(t.load_config().get("notify"))
    if not cfg.get("enabled") or not cfg.get("webhook_url"):
        return _notify_snapshot()
    NOTIFY = notify_mod.NotifyScheduler(cfg, job_provider=JOB.snapshot)
    NOTIFY.start()
    print(f"  钉钉通知：每 {cfg['hourly_interval_h']} 小时"
          f"{'（有任务/新增才发）' if cfg.get('hourly_only_when_active') else ''}，"
          f"静默 {cfg['quiet_start']}–{cfg['quiet_end']}，"
          f"任务完成通知{'开启' if cfg.get('on_job_done') else '关闭'}，"
          f"采集对账通知{'开启' if cfg.get('on_reconcile') else '关闭'}，"
          f"启动通知{'开启' if cfg.get('on_startup') else '关闭'}")
    return _notify_snapshot()


def stop_notify_scheduler() -> None:
    global NOTIFY
    if NOTIFY is not None:
        NOTIFY.stop()
        NOTIFY = None


def _notify_snapshot() -> dict:
    scheduler = NOTIFY
    return {"running": scheduler is not None,
            "last_error": scheduler.last_error if scheduler else None}


def reload_notify_scheduler() -> dict:
    """配置保存后热重启调度线程（配置禁用时只停不起）。"""
    stop_notify_scheduler()
    return start_notify_scheduler()


def _startup_backlog(target_lib: dict | None) -> tuple[dict, dict]:
    """启动通知用：待继续任务 / 待下载文件数，以及可「黑名单转重试」的文件数。

    待继续 = 状态为 interrupted（上次退出未完成）或 paused（手动暂停）的任务；
    待下载文件数按任务记录里最后一次统计（total - checked）估算，结束前未统计到的按 0 计。
    黑名单按（媒体库, 消息 ID）去重，避免同一文件在多次任务里重复计数。
    """
    resume_tasks = pending_files = 0
    bl_ids: set[tuple[str, int]] = set()
    bl_tasks: set[str] = set()
    with _TASKS_LOCK:
        tasks = [dict(task) for task in _tasks_load()]
    for task in tasks:
        if target_lib and task.get("library_id") != target_lib["id"]:
            continue
        if task.get("status") in ("interrupted", "paused"):
            resume_tasks += 1
            stats = task.get("stats") or {}
            total = int(stats.get("total") or 0)
            checked = int(stats.get("checked") or 0)
            if total:
                pending_files += max(0, total - checked)
            else:  # 停在扫描阶段还没出总数：退回扫描时的待下载估算
                pending_files += max(0, int(stats.get("pending_files") or 0))
        ids = task.get("blacklist") or []
        if ids:
            bl_tasks.add(str(task.get("id")))
            for mid in ids:
                bl_ids.add((str(task.get("library_id")), int(mid)))
    resume = {"resume_tasks": resume_tasks, "pending_files": pending_files}
    blacklist = {"files": len(bl_ids), "tasks": len(bl_tasks)}
    return resume, blacklist


TARGET_LIB: dict | None = None  # 启动时确定的下载目标库，页面「立即自检」复用
HEALTH_RECHECK_DELAY = 5 * 60  # 启动自检异常后每轮复检的间隔（秒）


def _log_health(tag: str, health: dict) -> None:
    print(f"  {tag}：{health_mod.summary(health)}")
    for c in health["checks"]:
        if c["status"] != "ok":
            print(f"  ! {c['name']}：{c['detail']}")


def run_health_checks(*, cfg: dict | None = None,
                      target_lib: dict | None = None) -> dict:
    """跑一轮自检，返回 {"status","checks","proxy"}；参数缺省取当前运行状态。"""
    return health_mod.run_startup_checks(
        cfg=cfg if cfg is not None else t.load_config(),
        target_lib=target_lib if target_lib is not None else TARGET_LIB)


def _schedule_health_recheck(round_no: int = 1) -> None:
    """启动自检异常后每 delay 复检一次，直到通过；每轮结果都发钉钉，通过那轮也发。"""
    delay_min = HEALTH_RECHECK_DELAY // 60

    def worker() -> None:
        health = None
        try:
            health = run_health_checks()
            _log_health(f"自检复检第 {round_no} 轮", health)
            cfg = notify_mod.normalize_config(t.load_config().get("notify"))
            notify_mod.send_health_recheck_async(
                cfg, health, delay_min=delay_min, round_no=round_no)
        except Exception as exc:  # 复检异常只记日志，下一轮继续
            print(f"  ! 自检复检第 {round_no} 轮失败：{exc}")
        if health is not None and health.get("status") != health_mod.FAIL:
            print(f"  · 自检复检第 {round_no} 轮已通过，停止复检")
            return
        nxt = round_no + 1
        print(f"  · 自检仍异常，{delay_min} 分钟后进行第 {nxt} 轮复检")
        _schedule_health_recheck(nxt)

    timer = threading.Timer(HEALTH_RECHECK_DELAY, worker)
    timer.daemon = True
    timer.start()


def notify_startup(url: str, target_lib: dict | None) -> None:
    """服务启动就绪后发一条钉钉启动通知（后台线程，失败不影响服务）。

    启动健康自检也在后台线程里跑：代理不可用时要重试，不能拖慢开服。
    自检总体异常时每 5 分钟复检一次，直到通过（每轮结果都发钉钉）。
    """
    cfg = notify_mod.normalize_config(t.load_config().get("notify"))
    if not notify_mod.startup_enabled(cfg):
        return
    if notify_mod.in_quiet_hours(cfg, datetime.now()):
        print("  · 静默时段，跳过启动通知")
        return

    def worker() -> None:
        try:
            health = run_health_checks(cfg=t.load_config(), target_lib=target_lib)
            _log_health("启动自检", health)
        except Exception as exc:  # 自检失败只丢这一段，不影响启动通知本身
            print(f"  ! 启动自检失败：{exc}")
            health = None
        snap = _listener_snapshot()
        if snap.get("running"):
            watch_state = "运行中"
        elif snap.get("error"):
            watch_state = f"未启动（{snap['error']}）"
        else:
            watch_state = "未启用"
        try:
            resume, blacklist = _startup_backlog(target_lib)
        except Exception as exc:  # 统计失败只丢这两行，不影响启动通知本身
            print(f"  ! 启动通知统计失败：{exc}")
            resume = blacklist = None
        try:
            notify_mod.send_startup_async(
                cfg, url=url,
                host_name=socket.gethostname(),
                library_name=(target_lib or {}).get("name"),
                library_path=(target_lib or {}).get("path"),
                watch_state=watch_state,
                health=health,
                resume=resume,
                blacklist=blacklist)
        except Exception as exc:  # 通知失败绝不影响服务启动
            print(f"  ! 启动通知发送失败：{exc}")
        if health is not None and health.get("status") == health_mod.FAIL:
            print(f"  · 启动自检异常，{HEALTH_RECHECK_DELAY // 60} 分钟后复检")
            _schedule_health_recheck()

    threading.Thread(target=worker, daemon=True, name="startup-notify").start()


def notify_status() -> dict:
    cfg = notify_mod.normalize_config(t.load_config().get("notify"))
    snap = _notify_snapshot()
    return {"ok": True,
            **notify_mod.status_payload(cfg, running=snap["running"],
                                        last_error=snap["last_error"])}


def notify_save(body: dict) -> tuple[dict, int]:
    """保存通知配置并热重启调度；webhook 为空时不允许开启。"""
    cfg = t.load_config()
    merged = notify_mod.merge_config_patch(body, cfg.get("notify"))
    if merged["enabled"] and not merged["webhook_url"]:
        return {"ok": False, "error": "开启通知前请先填写 Webhook 地址"}, 400
    cfg["notify"] = merged
    t.save_config(cfg)
    snap = reload_notify_scheduler()
    return {"ok": True, **notify_mod.status_payload(
        merged, running=snap["running"], last_error=snap["last_error"])}, 200


def notify_test(body: dict) -> dict:
    """用页面当前填写的值发一条测试消息（不必先保存）。"""
    cfg = notify_mod.merge_config_patch(body, t.load_config().get("notify"))
    if not cfg["webhook_url"]:
        return {"ok": False, "error": "未填写 Webhook 地址"}
    if notify_mod.in_quiet_hours(cfg, datetime.now()):
        return {"ok": False, "error": (
            f"当前处于静默时段 {cfg['quiet_start']}–{cfg['quiet_end']}，"
            "测试消息也不发送；如需发送请调整静默时段后重试")}
    if not notify_mod.send_test(cfg):
        return {"ok": False, "error": "发送失败，请检查 Webhook 与加签密钥（详见服务日志）"}
    return {"ok": True}


def health_check() -> dict:
    """页面「立即自检」：同步跑一轮自检，直接把结果返回页面（不发钉钉）。"""
    if not HEALTH_LOCK.acquire(blocking=False):
        return {"ok": False, "error": "上一次自检还在进行，请稍后再试"}
    try:
        result = run_health_checks()
    except Exception as exc:
        return {"ok": False, "error": f"自检失败：{exc}"}
    finally:
        HEALTH_LOCK.release()
    _log_health("手动自检", result)
    return {"ok": True,
            "summary": health_mod.summary(result),
            **result}


# --------------------------------------------------------------------------- #
# 任务状态
# --------------------------------------------------------------------------- #
class Job:
    """下载任务状态，跨线程读写加锁。"""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.control = t.JobControl()
        self.thread: threading.Thread | None = None
        self.reset("idle")

    def reset(self, status: str) -> None:
        with self.lock:
            self.status = status
            self.message = ""
            self.error = None
            self.started_at = None
            self.finished_at = None
            self.total = 0
            self.checked = 0
            self.estimate: dict = {}
            self.current = None
            self.concurrency = t.DEFAULT_CONCURRENCY
            self.stall_timeout = td_engine.STALL_TIMEOUT_DEFAULT
            self.max_attempts = t.FETCH_MAX_ATTEMPTS_DEFAULT
            self.gate: t.ConcurrencyGate | None = None  # 当前任务的并发闸门（可运行中调整）
            self.loop: asyncio.AbstractEventLoop | None = None  # 闸门所在的事件循环
            self.task_id: str | None = None  # 对应的持久化任务记录；重试等临时任务为空
            # 黑名单转重试：记录挂到哪条父任务下的哪个子记录（普通任务均为 None）
            self.retry_of: str | None = None
            self.retry_id: str | None = None
            self.library_id = None
            self.library_name = None
            self.counters = dict.fromkeys(COUNTER_KEYS, 0)
            self.order: list[int] = []
            self.files: dict[int, dict] = {}
            self.retry = {"round": 0, "remaining": 0, "next_at": None,
                          "recovered": 0, "stalled": 0}
            self.finished_by_user = False
            self.unfinished = 0
            # 速度估算：5 秒滑动窗口内的平均速率，再做轻度平滑后写入快照
            self._speed_ts: float | None = None
            self._speed_samples: dict[int, list[tuple[float, int]]] = {}
            self._file_speed: dict[int, float] = {}

    @property
    def running(self) -> bool:
        return self.status in ("running", "scanning", "retrying", "paused")

    def emit(self, name: str, payload: dict) -> None:
        with self.lock:
            if name == "scan_start":
                self.status = "scanning"
                self.message = "正在扫描收藏消息..."
            elif name == "plan":
                self.files = {}
                self.order = []
                blacklist = {int(x) for x in self.control.blacklist_ids()}
                for it in payload["items"]:
                    self.files[it["id"]] = {
                        "id": it["id"], "name": it["name"], "kind": it["kind"],
                        "size": it["size"], "tags": it["tags"], "caption": it["caption"],
                        "date": it["date"], "received": 0,
                        # 黑名单文件首帧即显示「已拉黑」，避免先显示等待再跳变
                        "status": "blacklisted" if it["id"] in blacklist else "pending",
                        "attempts": 0, "partial": 0, "stalled": False, "retry": False,
                    }
                    self.order.append(it["id"])
                self.total = len(payload["items"])
                self.status = "running"
                self.message = "准备下载..."
            elif name == "estimate":
                self.estimate = dict(payload)
            elif name == "scanned":
                self.message = f"扫描完成：{payload['messages']} 条消息，{payload['files']} 个文件"
            elif name == "notice":
                # 断线重连等待：只更新提示文字，不改变任务状态
                self.message = payload.get("message") or self.message
            elif name == "file_start":
                self.current = payload["id"]
                item = self.files.get(payload["id"])
                if item:
                    item["status"] = "downloading"
                    item["received"] = payload.get("received") or 0
            elif name == "file_progress":
                item = self.files.get(payload["id"])
                if item:
                    item["received"] = payload["received"]
                    if payload["total"]:
                        item["size"] = payload["total"]
            elif name == "file_done":
                item = self.files.get(payload["id"])
                if item:
                    item["status"] = payload["status"]
                    item["error"] = payload.get("error")
                    if payload.get("path"):
                        item["path"] = payload["path"]
                    if payload.get("size"):
                        item["size"] = payload["size"]
                    item["attempts"] = payload.get("attempts", item.get("attempts", 0))
                    item["partial"] = payload.get("partial", item.get("partial", 0))
                    item["retry"] = bool(payload.get("retry"))
                if self.current == payload["id"]:
                    self.current = None
                self.checked = payload.get("index", self.checked)
            elif name == "progress":
                self.checked = payload["checked"]
                for key in COUNTER_KEYS:
                    self.counters[key] = payload.get(key, 0)
            elif name == "retry_queue":
                self.status = "retrying"
                count = payload.get("count", 0)
                self.retry["remaining"] = count
                self.retry["next_at"] = None
                self.message = f"首轮完成，{count} 个文件进入失败重试"
            elif name == "retry_wait":
                self.status = "retrying"
                self.retry["round"] = payload.get("round", self.retry["round"])
                self.retry["remaining"] = payload.get("remaining", self.retry["remaining"])
                self.retry["next_at"] = payload.get("next_at")
                if payload.get("message"):
                    self.message = payload["message"]
                else:
                    self.message = (
                        f"第 {payload.get('round', 0)} 轮重试将在 "
                        f"{payload.get('seconds', 0)} 秒后开始"
                        f"（剩余 {payload.get('remaining', 0)} 个）"
                    )
            elif name == "retry_round":
                self.status = "retrying"
                self.retry["round"] = payload.get("round", self.retry["round"])
                self.retry["remaining"] = payload.get("total", self.retry["remaining"])
                self.retry["next_at"] = None
                self.message = (
                    f"第 {payload.get('round', 0)} 轮重试："
                    f"{payload.get('total', 0)} 个文件"
                )
            elif name == "retry_round_done":
                self.retry["round"] = payload.get("round", self.retry["round"])
                self.retry["remaining"] = payload.get("remaining", 0)
                self.retry["recovered"] += payload.get("recovered", 0)
                self.retry["next_at"] = None
                for mid in payload.get("stalled_ids") or []:
                    item = self.files.get(mid)
                    if item:
                        item["stalled"] = True
                if payload.get("message"):
                    self.message = payload["message"]
                else:
                    self.message = (
                        f"第 {payload.get('round', 0)} 轮重试结束："
                        f"补回 {payload.get('recovered', 0)} 个，"
                        f"仍失败 {payload.get('remaining', 0)} 个"
                    )
            elif name == "summary":
                self.status = "done"
                self.finished_at = datetime.now().isoformat(timespec="seconds")
                self.current = None
                self.checked = payload["files"]
                for key in COUNTER_KEYS:
                    self.counters[key] = payload.get(key, 0)
                self.finished_by_user = bool(payload.get("by_user"))
                self.unfinished = payload.get("unfinished", 0)
                self.retry["remaining"] = payload.get("failed", 0)
                self.retry["round"] = payload.get("retry_rounds", self.retry["round"])
                self.retry["next_at"] = None
                self.message = (
                    f"完成：下载 {payload['downloaded']}，跳过 {payload['skipped']}"
                    f"（拉黑 {payload.get('blacklisted', 0)}），"
                    f"失败 {payload['failed']}，超大跳过 {payload['too_large']}，"
                    f"取消 {payload['cancelled']}"
                )
                if payload.get("retry_rounds"):
                    self.message += (
                        f"；重试 {payload['retry_rounds']} 轮，"
                        f"补回 {payload.get('recovered', 0)} 个"
                    )
            if self.retry_of and self.retry_id:
                _retry_event(self.retry_of, self.retry_id, name, payload)
            else:
                _task_event(self.task_id, name, payload)

    def snapshot(self) -> dict:
        with self.lock:
            files = [dict(self.files[mid]) for mid in self.order]
            status = self.status
            if self.control.paused_all and status in ("running", "retrying", "scanning"):
                status = "paused"  # 全局暂停：对外统一显示「已暂停」，内部状态保持不动
            lib_id, lib_name = self.library_id, self.library_name
            if not lib_id:  # 空闲时显示当前活跃库
                try:
                    al = t.active_library()
                    lib_id, lib_name = al["id"], al["name"]
                except Exception:
                    pass

            # 速度：滑动窗口平均 + 轻度平滑；间隔过短的重复快照沿用上次结果
            now = time.monotonic()
            if self._speed_ts is not None and now - self._speed_ts < SPEED_MIN_INTERVAL:
                speeds = dict(self._file_speed)
            else:
                speeds: dict[int, float] = {}
                for item in files:
                    mid = item["id"]
                    received = item.get("received") or 0
                    if item["status"] != "downloading":
                        self._speed_samples.pop(mid, None)
                        speeds[mid] = 0.0
                        continue
                    samples = self._speed_samples.get(mid)
                    if not samples or received < samples[-1][1]:  # 新开始 / 断点重置
                        samples = [(now, received)]
                        self._speed_samples[mid] = samples
                    elif received != samples[-1][1] or now - samples[-1][0] >= 1.0:
                        samples.append((now, received))
                    while len(samples) > 2 and now - samples[0][0] > SPEED_WINDOW:
                        samples.pop(0)
                    raw = 0.0
                    if len(samples) >= 2:
                        span = samples[-1][0] - samples[0][0]
                        if span > 0:
                            raw = (samples[-1][1] - samples[0][1]) / span
                    old = self._file_speed.get(mid, 0.0)
                    speeds[mid] = old * 0.6 + raw * 0.4 if old > 0 else raw
                self._file_speed = speeds
                self._speed_ts = now

            total_speed = sum(speeds.get(item["id"], 0.0) for item in files)
            # 预计剩余：把还没下完的字节数（含未开始、暂停；重试阶段含失败项）除以总速度
            retrying = self.status == "retrying"
            remaining = 0.0
            for item in files:
                st = item["status"]
                if st in ("pending", "downloading", "paused") or (
                        retrying and st in ("failed", "missing")):
                    total = item.get("size") or 0
                    got = item.get("received") or 0
                    if st in ("failed", "missing"):
                        got = item.get("partial") or got
                    remaining += max(0, total - got)
            eta_total = remaining / total_speed if total_speed > 0 else None
            finished_status = {"downloaded", "exists", "skipped", "too_large",
                               "cancelled", "deleted_remote"}
            remaining_files = sum(1 for item in files
                                  if item["status"] not in finished_status)
            for item in files:
                sp = speeds.get(item["id"], 0.0)
                left = (item.get("size") or 0) - (item.get("received") or 0)
                item["speed"] = int(round(sp))
                item["eta"] = (int(round(left / sp))
                               if sp > 0 and left > 0 and item["status"] == "downloading"
                               else None)

            return {
                "status": status,
                "task_id": self.task_id,
                "message": self.message,
                "error": self.error,
                "started_at": self.started_at,
                "finished_at": self.finished_at,
                "total": self.total,
                "checked": self.checked,
                "remaining": remaining_files,
                "current": self.current,
                "concurrency": self.concurrency,
                "stall_timeout": self.stall_timeout,
                "max_attempts": self.max_attempts,
                "library_id": lib_id,
                "library_name": lib_name,
                "counters": dict(self.counters),
                "estimate": dict(self.estimate),
                "files": files,
                "retry": dict(self.retry),
                "finished_by_user": self.finished_by_user,
                "unfinished": self.unfinished,
                "paused_all": self.control.paused_all,
                "paused_ids": self.control.paused_ids,
                "speed": int(round(total_speed)),
                "eta": int(round(eta_total)) if eta_total is not None else None,
            }


JOB = Job()


# --------------------------------------------------------------------------- #
# 下载任务持久化（tasks.json）
# --------------------------------------------------------------------------- #
_TASKS_LOCK = threading.RLock()
_TASKS: list[dict] | None = None


def _task_now() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _tasks_save() -> None:
    """原子写入 tasks.json；只落可序列化字段（下划线开头为运行时缓存）。"""
    if _TASKS is None:
        return
    payload = [{k: v for k, v in task.items() if not k.startswith("_")}
               for task in _TASKS]
    tmp = TASKS_PATH.with_name(TASKS_PATH.name + ".tmp")
    try:
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, TASKS_PATH)
    except OSError:
        pass  # 磁盘不可写时只影响持久化，不打断下载


def _tasks_load() -> list[dict]:
    """读取任务列表；上次进程退出时仍在运行的任务标记为「已中断」。"""
    global _TASKS
    if _TASKS is not None:
        return _TASKS
    tasks: list[dict] = []
    try:
        data = json.loads(TASKS_PATH.read_text(encoding="utf-8"))
        if isinstance(data, list):
            tasks = [d for d in data if isinstance(d, dict) and d.get("id")]
    except (OSError, ValueError):
        tasks = []
    dirty = False
    for task in tasks:
        if task.get("status") in TASK_LIVE_STATES:
            task["status"] = "interrupted"
            task["message"] = "程序退出时任务未完成，点「继续」重新扫描并跳过已下载文件"
            task["updated_at"] = _task_now()
            dirty = True
    _TASKS = tasks
    if dirty:
        _tasks_save()
    return _TASKS


def _task_find(task_id: str | None) -> dict | None:
    if not task_id:
        return None
    with _TASKS_LOCK:
        for task in _tasks_load():
            if task.get("id") == task_id:
                return task
    return None


def _task_name(params: dict) -> str:
    if params.get("retry_batch"):
        return f"黑名单汇总重试 · {len(params.get('retry_ids') or [])} 个文件"
    if params.get("incremental"):
        name = "增量下载（追平水位即停）"
    else:
        since, until = params.get("since"), params.get("until")
        if since and until:
            name = f"{since} 至 {until}"
        elif since:
            name = f"{since} 起"
        elif until:
            name = f"截至 {until}"
        else:
            name = "全部收藏"
    only = params.get("only") or []
    if only and len(only) < 8:
        name += " · " + "/".join(str(x) for x in only)
    return name


def _task_create(params: dict, lib: dict) -> dict:
    """新建任务并落盘；返回任务 dict。"""
    now = _task_now()
    task = {
        "id": uuid.uuid4().hex[:12],
        "name": _task_name(params),
        "library_id": lib["id"],
        "library_name": lib["name"],
        "library_path": lib.get("path"),
        "params": dict(params),
        "status": "scanning",
        "message": "任务已创建，正在扫描收藏...",
        "created_at": now,
        "updated_at": now,
        "started_at": now,
        "finished_at": None,
        "stats": {},
        "by_user": False,
        "unfinished": 0,
    }
    with _TASKS_LOCK:
        tasks = _tasks_load()
        tasks.insert(0, task)
        unfinished = [x for x in tasks if x.get("status") in TASK_LIVE_STATES
                      or x.get("status") == "interrupted"]
        finished = [x for x in tasks if x not in unfinished]
        _TASKS[:] = sorted(
            unfinished[:20] + finished[:TASK_KEEP],
            key=lambda x: x.get("created_at") or "", reverse=True)
        _tasks_save()
    return task


def _task_event(task_id: str | None, name: str, payload: dict) -> None:
    """把任务事件映射到持久化记录；进度类事件按间隔节流写盘。"""
    if not task_id:
        return
    force = False
    with _TASKS_LOCK:
        task = _task_find(task_id)
        if task is None:
            return
        now = _task_now()
        task["updated_at"] = now
        stats = task.setdefault("stats", {})
        if name == "scan_start":
            task["status"] = "scanning"
            task["message"] = "正在扫描收藏消息..."
        elif name == "plan":
            task["status"] = "running"
            stats.clear()
            stats["total"] = len(payload.get("items") or [])
            stats["checked"] = 0
        elif name == "scanned":
            task["message"] = (f"扫描完成：{payload.get('messages', 0)} 条消息，"
                               f"{payload.get('files', 0)} 个文件")
        elif name == "estimate":
            stats["pending_files"] = payload.get("pending_files")
            stats["pending_bytes"] = payload.get("pending_bytes")
        elif name == "progress":
            stats["checked"] = payload.get("checked", stats.get("checked", 0))
            stats["total"] = payload.get("total", stats.get("total"))
            for key in COUNTER_KEYS:
                if key in payload:
                    stats[key] = payload[key]
        elif name == "retry_queue":
            task["status"] = "retrying"
        elif name == "blacklisted":
            # 自动/手动拉黑：并入任务记录并立即落盘，重启续跑仍生效
            ids = {int(x) for x in (payload.get("ids") or [])}
            current = set(task.get("blacklist") or [])
            if not ids <= current:
                task["blacklist"] = sorted(current | ids)
                force = True
        elif name in ("retry_wait", "retry_round", "retry_round_done"):
            task["status"] = "retrying"
            if name == "retry_round_done":
                stats["retry_rounds"] = payload.get("round", stats.get("retry_rounds", 0))
        elif name == "notice":
            task["message"] = payload.get("message") or task.get("message") or ""
        elif name == "summary":
            task["status"] = "done"
            task["finished_at"] = now
            task["by_user"] = bool(payload.get("by_user"))
            task["unfinished"] = payload.get("unfinished", 0)
            stats["total"] = payload.get("files", stats.get("total", 0))
            stats["checked"] = payload.get("files", stats.get("checked", 0))
            for key in COUNTER_KEYS:
                if key in payload:
                    stats[key] = payload[key]
            stats["retry_rounds"] = payload.get("retry_rounds", 0)
            stats["recovered"] = payload.get("recovered", 0)
            stats["blacklisted"] = payload.get("blacklisted", 0)
            stats["deduped"] = payload.get("deduped", 0)
            stats["dedup_pre"] = payload.get("dedup_pre", 0)
            stats["dedup_post"] = payload.get("dedup_post", 0)
            task["message"] = _summary_message(payload)
            force = True
        if force or time.monotonic() - (task.get("_last_write") or 0.0) >= TASK_WRITE_INTERVAL:
            task["_last_write"] = time.monotonic()
            _tasks_save()


def _summary_message(payload: dict) -> str:
    """任务收尾统计文案：父任务与「重试」子记录共用同一口径。"""
    return (f"下载 {payload.get('downloaded', 0)}，跳过 {payload.get('skipped', 0)}"
            f"（拉黑 {payload.get('blacklisted', 0)}），"
            f"失败 {payload.get('failed', 0)}，超大跳过 {payload.get('too_large', 0)}，"
            f"取消 {payload.get('cancelled', 0)}")


def _retry_append(parent_id: str, msg_ids: list[int]) -> str | None:
    """在父任务下追加一条「重试」子记录（running），立即落盘；返回子记录 id。

    父任务不存在（记录被删等极端情况）时返回 None，调用方退化为不记子记录。
    """
    with _TASKS_LOCK:
        parent = _task_find(parent_id)
        if parent is None:
            return None
        retry_id = uuid.uuid4().hex[:8]
        parent.setdefault("retries", []).append({
            "id": retry_id,
            "kind": "blacklist_retry",
            "msg_ids": [int(x) for x in msg_ids],
            "status": "running",
            "message": "",
            "created_at": _task_now(),
            "started_at": _task_now(),
            "finished_at": None,
            "stats": {"total": len(msg_ids)},
        })
        parent["updated_at"] = _task_now()
        _tasks_save()
        return retry_id


def _retry_find(parent_id: str, retry_id: str) -> tuple[dict, dict] | None:
    """定位父任务与子记录，返回 (parent, retry)。"""
    with _TASKS_LOCK:
        parent = _task_find(parent_id)
        if parent is None:
            return None
        for retry in parent.get("retries") or []:
            if retry.get("id") == retry_id:
                return parent, retry
    return None


def _retry_event(parent_id: str, retry_id: str, name: str, payload: dict) -> None:
    """把重试任务事件写进父任务下的子记录；统计口径与主任务一致。"""
    force = False
    with _TASKS_LOCK:
        found = _retry_find(parent_id, retry_id)
        if found is None:
            return
        parent, retry = found
        stats = retry.setdefault("stats", {})
        now = _task_now()
        if name == "plan":
            retry["status"] = "running"
            stats["total"] = len(payload.get("items") or [])
        elif name == "progress":
            stats["checked"] = payload.get("checked", stats.get("checked", 0))
            stats["total"] = payload.get("total", stats.get("total"))
            for key in COUNTER_KEYS:
                if key in payload:
                    stats[key] = payload[key]
        elif name == "summary":
            retry["status"] = "done"
            retry["finished_at"] = now
            stats["total"] = payload.get("files", stats.get("total", 0))
            stats["checked"] = payload.get("files", stats.get("checked", 0))
            for key in COUNTER_KEYS:
                if key in payload:
                    stats[key] = payload[key]
            stats["retry_rounds"] = payload.get("retry_rounds", 0)
            stats["recovered"] = payload.get("recovered", 0)
            stats["blacklisted"] = payload.get("blacklisted", 0)
            stats["deduped"] = payload.get("deduped", 0)
            stats["dedup_pre"] = payload.get("dedup_pre", 0)
            stats["dedup_post"] = payload.get("dedup_post", 0)
            retry["message"] = _summary_message(payload)
            force = True
        elif name in ("retry_queue", "retry_wait", "retry_round"):
            retry["status"] = "retrying"
        else:
            return  # 其余事件不持久化，与主任务一致
        parent["updated_at"] = now
        if force or time.monotonic() - (parent.get("_last_write") or 0.0) >= TASK_WRITE_INTERVAL:
            parent["_last_write"] = time.monotonic()
            _tasks_save()


def _retry_set_status(parent_id: str | None, retry_id: str | None,
                      status: str, message: str | None = None) -> None:
    """重试任务的异常收尾：把子记录置为出错并落盘。"""
    if not parent_id or not retry_id:
        return
    with _TASKS_LOCK:
        found = _retry_find(parent_id, retry_id)
        if found is None:
            return
        parent, retry = found
        retry["status"] = status
        if message is not None:
            retry["message"] = message
        retry["finished_at"] = _task_now()
        parent["updated_at"] = retry["finished_at"]
        _tasks_save()


def _notify_job_done(task: dict | None, summary: dict | None = None,
                     error: str | None = None) -> None:
    """任务收尾时发钉钉通知（后台线程，失败不影响主流程）。"""
    cfg = notify_mod.normalize_config(t.load_config().get("notify"))
    if not notify_mod.job_done_enabled(cfg):
        return
    payload = dict(summary or {})
    if not payload:  # 异常结束/被强制收尾：没有 summary 事件，用任务记录里的统计兜底
        stats = (task or {}).get("stats") or {}
        payload = {"failed": stats.get("failed", 0), "downloaded": stats.get("downloaded", 0),
                   "skipped": stats.get("skipped", 0), "deduped": stats.get("deduped", 0),
                   "dedup_pre": stats.get("dedup_pre", 0),
                   "dedup_post": stats.get("dedup_post", 0),
                   "indexed": stats.get("indexed", 0),
                   "untagged": stats.get("untagged", 0),
                   "too_large": stats.get("too_large", 0),
                   "cancelled": stats.get("cancelled", 0),
                   "unfinished": (task or {}).get("unfinished", 0)}
    notify_mod.send_job_done_async(
        cfg, payload,
        library_name=(task or {}).get("library_name"),
        task_name=(task or {}).get("name"),
        started_at=(task or {}).get("started_at"),
        error=error)


def _task_set_status(task_id: str | None, status: str, message: str | None = None,
                     clear_stats: bool = False) -> None:
    """立即更新任务状态（暂停/继续/结束/出错）。"""
    if not task_id:
        return
    with _TASKS_LOCK:
        task = _task_find(task_id)
        if task is None:
            return
        task["status"] = status
        if clear_stats:
            task["stats"] = {}
            task["unfinished"] = 0
        if message is not None:
            task["message"] = message
        task["updated_at"] = _task_now()
        if status in ("done", "error"):
            task["finished_at"] = task["updated_at"]
        _tasks_save()


def _task_brief(task_id: str | None) -> dict | None:
    """取任务记录的只读副本，供通知使用（不暴露内部 _ 前缀字段）。"""
    if not task_id:
        return None
    with _TASKS_LOCK:
        task = _task_find(task_id)
        return dict(task) if task is not None else None


def _task_list(library_id: str | None = None) -> list[dict]:
    with _TASKS_LOCK:
        tasks = [_task_view(task) for task in _tasks_load()
                 if not library_id or task.get("library_id") == library_id]
    return tasks


def _latest_blacklist_task(library_id: str | None) -> dict | None:
    """最近的、带持久化黑名单的任务记录（刷新/重启后实时文件清单已清空时回退用）。"""
    with _TASKS_LOCK:
        candidates = [task for task in _tasks_load()
                      if task.get("blacklist")
                      and (not library_id or task.get("library_id") == library_id)]
    if not candidates:
        return None
    candidates.sort(key=lambda x: x.get("created_at") or "", reverse=True)
    return candidates[0]


def _task_view(task: dict) -> dict:
    view = {k: v for k, v in task.items() if not k.startswith("_")}
    view["stats"] = dict(task.get("stats") or {})
    view["params"] = dict(task.get("params") or {})
    return view


def parse_range(since_s: str | None, until_s: str | None):
    """日期区间解析（含当天整日）复用 tg_saver 的实现，保证 CLI 与网页一致。"""
    return t.parse_date_range(since_s, until_s)


def parse_job_params(params: dict, cfg: dict | None = None) -> dict:
    """统一解析任务的并发 / 停滞判定 / 尝试次数 / 失败去向。

    /api/start 用它规范化后写入任务记录，run_job 用它读取，「继续」旧任务时
    各项参数都从同一份 task["params"] 恢复，运行中改值也写回这份快照。
    """
    try:
        concurrency = max(1, min(16, int(params.get("concurrency") or t.DEFAULT_CONCURRENCY)))
    except (TypeError, ValueError):
        concurrency = t.DEFAULT_CONCURRENCY
    download = t.normalize_download_params(
        params.get("stall_timeout"), params.get("max_attempts"),
        base=cfg if cfg is not None else t.load_config())
    # 失败去向：blacklist（默认，加入黑名单）/ retry（进失败重试），二者互斥
    fail_action = str(params.get("fail_action") or "blacklist").strip().lower()
    if fail_action not in FAIL_ACTIONS:
        fail_action = "blacklist"
    return {"concurrency": concurrency, **download, "fail_action": fail_action}


def _cache_dir_info(cfg: dict) -> dict:
    """文件缓存目录的当前值与生效值（供下载页展示/编辑）。"""
    configured = ((cfg or {}).get("download") or {}).get("cache_dir") or ""
    engine = td_engine.current_engine()
    # 引擎活着时以它启动时定型的目录为准（改配置也不会影响本次运行）
    effective = str(engine.files_dir) if engine is not None else str(td_engine.cache_dir())
    return {
        "configured": configured,
        "effective": effective,
        "default": str(td_engine.TD_FILES_DIR),
        "db_dir": str(td_engine.TD_DB_DIR),
        "engine_alive": engine is not None,
    }


def _task_set_params(task_id: str | None, updates: dict) -> None:
    """运行中调整参数时写回任务快照，保证「继续」沿用改动后的值。"""
    if not task_id or not updates:
        return
    with _TASKS_LOCK:
        task = _task_find(task_id)
        if task is None:
            return
        task.setdefault("params", {}).update(updates)
        task["updated_at"] = _task_now()
        _tasks_save()


def run_pipeline_bounded(make_coro, *, shutdown_timeout: float | None = None) -> None:
    """在当前线程跑下载流水线，但保证 asyncio 收尾不会永久卡住线程。

    不用 asyncio.run()：它在收尾的 _cancel_all_tasks 里对残留 task 用裸 gather
    无限等待。只要有一个 task 收到 cancel 后在 finally 里再 await（或跨线程
    future 卡住），线程就永久停在 runners.py:63，JOB 状态再也不更新 —— 界面
    显示 running 却毫无进度，点取消/补文件也无人消费（2026-12-09 事故）。

    这里手动管理 loop：主协程结束后取消所有残留 task，用带超时的 gather 等待；
    超时则记录哪些 task 赖着不走，强制关闭 loop 返回。代价是可能有
    "Task was destroyed but it is pending" 警告，但换回线程必定退出、状态必定
    落定（error），可重启恢复 —— 远好于无声的永久卡死。

    make_coro: 无参可调用，返回 pipeline() 协程对象（每次调用新建）。
    """
    loop = asyncio.new_event_loop()
    timeout = shutdown_timeout if shutdown_timeout is not None else PIPELINE_SHUTDOWN_TIMEOUT
    result = None
    try:
        asyncio.set_event_loop(loop)
        result = loop.run_until_complete(make_coro())
    finally:
        pending = [task for task in asyncio.all_tasks(loop) if not task.done()]
        for task in pending:
            task.cancel()
        if pending:
            try:
                loop.run_until_complete(
                    asyncio.wait(pending, timeout=timeout, return_when=asyncio.ALL_COMPLETED)
                )
            except Exception:
                pass
            stuck = [task for task in pending if not task.done()]
            for task in stuck:
                coro = getattr(task, "get_coro", lambda: None)()
                name = getattr(coro, "cr_code", None)
                print(f"  ! 下载收尾：task 取消后 {timeout}s 未退出，强制放弃："
                      f"{getattr(name, 'co_name', repr(task))}", flush=True)
        try:
            loop.run_until_complete(loop.shutdown_asyncgens())
        except Exception:
            pass
        asyncio.set_event_loop(None)
        loop.close()
    return result


def run_job(params: dict, lib: dict) -> None:
    since, until = parse_range(params.get("since"), params.get("until"))
    only = set(params.get("only") or []) or None
    cfg = t.load_config()
    job_params = parse_job_params(params, cfg)
    concurrency = job_params["concurrency"]
    stall_timeout = job_params["stall_timeout"]
    max_attempts = job_params["max_attempts"]
    fail_action = job_params["fail_action"]
    out_dir = t.library_out_dir(lib)
    gate = t.ConcurrencyGate(concurrency)
    retry_ids = params.get("retry_ids")
    with JOB.lock:
        JOB.concurrency = concurrency
        JOB.stall_timeout = stall_timeout
        JOB.max_attempts = max_attempts
        JOB.gate = gate
        JOB.loop = None

    async def pipeline():
        api_id, api_hash, phone = t.resolve_credentials(cfg, interactive=False)
        proxy = t.parse_proxy(cfg.get("proxy")) or t.auto_proxy()
        with JOB.lock:  # 记下闸门所在的循环，供 HTTP 线程跨线程调整
            JOB.loop = asyncio.get_running_loop()
        engine = td_engine.get_engine(api_id, api_hash, proxy)
        if not engine.start():
            raise RuntimeError("tdlib_db 未登录，请先在命令行运行：python tg_saver.py --login")
        return await t.execute_job(
            engine, out_dir,
            since=since, until=until, only=only,
            limit=params.get("limit") or None,
            incremental=bool(params.get("incremental")),
            max_size_mb=params.get("max_size") or None,
            overwrite=bool(params.get("overwrite")),
            concurrency=concurrency, concurrency_gate=gate,
            stall_timeout=stall_timeout, max_attempts=max_attempts,
            retry_ids={int(x) for x in retry_ids} if retry_ids else None,
            fail_action=fail_action,
            control=JOB.control, emit=JOB.emit,
        )

    task_id = JOB.task_id
    retry_of, retry_id = JOB.retry_of, JOB.retry_id

    def notify_task() -> dict | None:
        """通知用的任务 brief：重试任务取父任务名并标注「黑名单转重试」。"""
        if retry_of:
            brief = _task_brief(retry_of)
            if brief is not None:
                brief["name"] = f"{brief.get('name') or '未命名任务'} · 黑名单转重试"
            return brief
        return _task_brief(task_id)

    def worker():
        JOB.started_at = datetime.now().isoformat(timespec="seconds")
        try:
            # execute_job 的返回值就是 summary 事件 payload，直接拿来发完成通知
            summary = run_pipeline_bounded(pipeline)
        except Exception as exc:  # 任务级错误直接反馈到界面
            with JOB.lock:
                JOB.status = "error"
                JOB.error = str(exc)
                JOB.message = "任务失败"
                JOB.finished_at = datetime.now().isoformat(timespec="seconds")
            _task_set_status(task_id, "error", f"任务失败：{exc}")
            _retry_set_status(retry_of, retry_id, "error", f"任务失败：{exc}")
            try:
                _notify_job_done(notify_task(), error=str(exc))
            except Exception:  # 通知绝不影响任务收尾
                pass
            return
        try:
            _notify_job_done(notify_task(), summary)
        except Exception:  # 通知绝不影响任务收尾
            pass

    thread = threading.Thread(target=worker, daemon=True)
    JOB.thread = thread
    thread.start()


def start_retry_job(ids: list[int], *, lib_id=None, parent_id: str | None = None,
                    base_params: dict | None = None) -> str | None:
    """重开一个只含指定文件的任务（黑名单移出后重新下载用）。

    参数优先级：base_params（被操作任务自己的快照）> 上一个任务的 JOB 快照 > 默认值。
    成功返回 None，失败返回错误文案。
    parent_id 非空时在对应父任务下追加一条「重试」子记录，让任务历史可见。
    """
    if CLEANUP.running:
        return "正在清理收藏，请等删除结束后再重试"
    problem = precondition_error()
    if problem:
        return problem
    lib = t.get_library(lib_id) if lib_id else None
    if lib is None:
        lib = t.active_library()
    # 沿用参数再 reset（reset 会把它们重置成默认值）
    base = dict(base_params or {})
    concurrency = base.get("concurrency") or JOB.concurrency or t.DEFAULT_CONCURRENCY
    stall_timeout = base.get("stall_timeout") or JOB.stall_timeout
    max_attempts = base.get("max_attempts") or JOB.max_attempts
    fail_action = base.get("fail_action") or "blacklist"
    JOB.control = t.JobControl()
    JOB.reset("running")
    retry_id = _retry_append(parent_id, ids) if parent_id else None
    with JOB.lock:
        JOB.library_id = lib["id"]
        JOB.library_name = lib["name"]
        JOB.retry_of = parent_id if retry_id else None
        JOB.retry_id = retry_id
    run_job({"retry_ids": ids, "concurrency": concurrency,
             "stall_timeout": stall_timeout, "max_attempts": max_attempts,
             "fail_action": fail_action}, lib)
    return None


def aggregate_blacklist_ids(lib_id: str | None = None) -> list[int]:
    """汇总某媒体库下所有任务记录遗留的黑名单消息 ID（去重、升序）。"""
    with _TASKS_LOCK:
        tasks = [x for x in _tasks_load()
                 if not lib_id or x.get("library_id") == lib_id]
        ids: set[int] = set()
        for task in tasks:
            for mid in task.get("blacklist") or []:
                try:
                    ids.add(int(mid))
                except (TypeError, ValueError):
                    continue
    return sorted(ids)


def _clear_blacklist_ids(lib_id: str | None, ids: set[int],
                         exclude_id: str | None = None) -> int:
    """把已并入汇总任务的 ID 从各任务记录的黑名单里剔除；返回受影响任务数。

    exclude_id 用于跳过新建的汇总任务本身：它可能刚好在重下时又拉黑了同一批文件。
    """
    if not ids:
        return 0
    touched = 0
    with _TASKS_LOCK:
        for task in _tasks_load():
            if lib_id and task.get("library_id") != lib_id:
                continue
            if exclude_id and task.get("id") == exclude_id:
                continue
            old = task.get("blacklist") or []
            cur: set[int] = set()
            for mid in old:
                try:
                    cur.add(int(mid))
                except (TypeError, ValueError):
                    continue
            keep = sorted(cur - ids)
            if len(keep) != len(old):
                task["blacklist"] = keep
                task["updated_at"] = _task_now()
                touched += 1
        if touched:
            _tasks_save()
    return touched


def start_aggregate_retry_job(ids: list[int], *, lib_id: str | None = None) -> str | None:
    """把所有任务遗留的黑名单合并成一个新的顶层任务重新下载。

    与单任务「黑名单转重试」不同：不挂到任何父任务下，单独成一条任务记录，
    便于在任务清单里看到它自己的统计。建任务成功后，把这些 ID 从各源任务的
    黑名单里剔除，避免「待处理」永远清不掉。
    """
    if not ids:
        return "没有可重试的黑名单文件"
    if JOB.running:
        return "已有任务在运行，请先停止"
    if CLEANUP.running:
        return "正在清理收藏，请等删除结束后再重试"
    problem = precondition_error()
    if problem:
        return problem
    lib = t.get_library(lib_id) if lib_id else None
    if lib is None:
        lib = t.active_library()
    params: dict = {"retry_ids": [int(x) for x in ids], "retry_batch": True}
    params.update(parse_job_params(params))
    JOB.control = t.JobControl()
    JOB.reset("running")
    task = _task_create(params, lib)
    with JOB.lock:
        JOB.task_id = task["id"]
        JOB.library_id = lib["id"]
        JOB.library_name = lib["name"]
    # 先剔除源任务的黑名单，再启动：新任务自己重试中重新拉黑的 ID 不会被误清
    _clear_blacklist_ids(lib["id"], {int(x) for x in ids}, exclude_id=task["id"])
    run_job(params, lib)
    return None



# --------------------------------------------------------------------------- #
# 清理收藏：预览可删消息 + 二次确认后永久删除
# 口径与下载判重一致：A 库有下载成功记录 + 媒体类型 + 未删过，不关注本地文件。
# --------------------------------------------------------------------------- #
MEDIA_KINDS = ("photo", "video", "animation", "sticker", "voice", "audio", "document")


def _watch_forwarded_ids() -> set[int]:
    """自动转发进收藏的消息 id（定时扫描资源的唯一副本，清理时默认保护）。"""
    ledger = _open_watch_ledger()
    if ledger is None:
        return set()
    try:
        return ledger.forwarded_saved_ids()
    except sqlite3.DatabaseError:
        return set()
    finally:
        ledger.close()


def cleanup_candidates(library: str | None, since_s: str | None = None,
                       until_s: str | None = None, kinds: list[str] | None = None,
                       include_forwarded: bool = False) -> dict:
    lib, is_all = resolve_library(library)
    libs = online_libraries() if is_all else ([lib] if lib else [])
    since, until = date_bounds(since_s, until_s)
    wanted = [k for k in (kinds or MEDIA_KINDS) if k in MEDIA_KINDS] or list(MEDIA_KINDS)
    # 自动转发的资源是每日唯一副本，默认排除；只有显式要求才纳入可删清单。
    protected = set() if include_forwarded else _watch_forwarded_ids()

    where = [f"f.kind IN ({','.join('?' * len(wanted))})"]
    args: list = list(wanted)
    if since:
        where.append("f.date >= ?")
        args.append(since)
    if until:
        where.append("f.date < ?")
        args.append(until)
    base_sql = (f"SELECT f.msg_id,f.path,f.name,f.size,f.kind,f.date,f.caption,f.grouped_id "
                f"FROM files f WHERE {{where}} ORDER BY f.date DESC, f.msg_id DESC")

    items: list[dict] = []
    protected_count = 0
    total_size = 0
    seen: set[int] = set()
    for l in libs:
        db_path = t.library_index_db_path(l)
        if not db_path.exists():
            continue
        out_dir = t.library_out_dir(l)
        conn = t.open_a_db(db_path)
        conn.row_factory = sqlite3.Row
        try:
            conds = list(where)
            if _has_deleted_table(conn):  # 已删过的不要再出现（老库可能还没这张表）
                conds.append("NOT EXISTS(SELECT 1 FROM deleted_messages d WHERE d.msg_id=f.msg_id)")
            rows = conn.execute(base_sql.format(where=" AND ".join(conds)), args).fetchall()
        finally:
            conn.close()
        for row in rows:
            mid = row["msg_id"]
            if mid in seen:  # 聚合模式下同一消息可能在多个库，只算一次
                continue
            if mid in protected:  # 自动转发的唯一副本，默认不允许清理
                protected_count += 1
                continue
            # 口径与下载判重一致：A 库有成功下载记录即可清理，不关注本地文件
            # 是否还在、是否被改名/移出库目录（文件可能已被搬进其它库或归档）。
            seen.add(mid)
            total_size += row["size"] or 0
            items.append({
                "msg_id": mid, "name": row["name"] or Path(row["path"]).name,
                "path": row["path"], "abs_path": str(out_dir / row["path"]),
                "size": row["size"] or 0, "kind": row["kind"],
                "date": row["date"], "caption": row["caption"] or "",
                "tags": [],
                "grouped_id": row["grouped_id"],
                "library_id": l["id"], "library_name": l["name"],
            })
    return {"library_id": lib["id"] if lib else None, "count": len(items),
            "size": total_size, "protected": protected_count, "items": items}


class Cleanup:
    """清理收藏的任务状态。删除不可恢复，单独一条状态线，不与下载任务共用。"""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.reset()

    def reset(self) -> None:
        with self.lock:
            self.status = "idle"
            self.message = ""
            self.error = None
            self.total = 0
            self.done = 0
            self.deleted = 0
            self.failed = 0
            self.skipped = 0
            self.library_id = None
            self.started_at = None
            self.finished_at = None
            self.control = t.JobControl()
            self.thread: threading.Thread | None = None

    @property
    def running(self) -> bool:
        return self.status == "running"

    def emit(self, name: str, payload: dict) -> None:
        with self.lock:
            if name == "start":
                self.status = "running"
                self.total = payload.get("total", self.total)
                self.message = f"正在删除 {self.total} 条消息..."
            elif name == "progress":
                self.done = payload.get("done", self.done)
                self.deleted = payload.get("deleted", self.deleted)
                self.failed = payload.get("failed", self.failed)
                self.skipped = payload.get("skipped", self.skipped)
                self.message = f"已删除 {self.deleted} / {self.total}"
            elif name == "notice":
                self.message = payload.get("message") or self.message

    def finish(self, result: dict) -> None:
        with self.lock:
            self.status = "done"
            self.finished_at = datetime.now().isoformat(timespec="seconds")
            self.deleted = len(result["deleted"])
            self.failed = len(result["failed"])
            self.skipped = len(result["skipped"])  # 进度已写入过同值，这里用赋值避免重复累加
            self.done = self.total if not result["stopped"] else self.done
            head = "已停止" if result["stopped"] else "完成"
            self.message = (f"{head}：删除 {self.deleted} 条，失败 {self.failed} 条，"
                            f"跳过 {self.skipped} 条（已在别处删过）")
            errors = result.get("errors") or []
            if errors:  # 失败原因必须回显，否则只剩「失败 N 条」无法排查
                self.message += f"；原因：{errors[0]}"
                if "FLOOD_PREMIUM_WAIT" in errors[0]:
                    self.message += "（Telegram 限制非会员批量删除，可稍后重试或分批删除）"

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "status": self.status, "message": self.message, "error": self.error,
                "total": self.total, "done": self.done, "deleted": self.deleted,
                "failed": self.failed, "skipped": self.skipped,
                "library_id": self.library_id,
                "started_at": self.started_at, "finished_at": self.finished_at,
            }


CLEANUP = Cleanup()



def run_cleanup(targets: list[dict], lib_id: str | None) -> None:
    with CLEANUP.lock:
        CLEANUP.status = "running"
        CLEANUP.library_id = lib_id
        CLEANUP.total = len(targets)
        CLEANUP.started_at = datetime.now().isoformat(timespec="seconds")

    async def pipeline():
        cfg = t.load_config()
        api_id, api_hash, phone = t.resolve_credentials(cfg, interactive=False)
        proxy = t.parse_proxy(cfg.get("proxy")) or t.auto_proxy()
        engine = td_engine.get_engine(api_id, api_hash, proxy)
        if not engine.start():
            raise RuntimeError("tdlib_db 未登录，请先在命令行运行：python tg_saver.py --login")
        result = await t.delete_from_saved(
            engine, targets, control=CLEANUP.control, emit=CLEANUP.emit)
        gone = result["deleted"] + result["skipped"]
        if gone:  # 删除成功与「远端已不存在」都要记账，重跑下载时不再报「消息缺失」
            t.mark_remote_deleted(gone)
        CLEANUP.finish(result)

    def worker():
        try:
            asyncio.run(pipeline())
        except Exception as exc:
            with CLEANUP.lock:
                CLEANUP.status = "error"
                CLEANUP.error = str(exc)
                CLEANUP.message = "删除失败"
                CLEANUP.finished_at = datetime.now().isoformat(timespec="seconds")

    thread = threading.Thread(target=worker, daemon=True)
    CLEANUP.thread = thread
    thread.start()


# --------------------------------------------------------------------------- #
# 优雅停服
# --------------------------------------------------------------------------- #
# 有按钮停服时不能再让用户去任务管理器硬杀：硬杀会留下 td.binlog.new 与 .engine.lock，
# 只能靠下次启动时的 start_server.bat 清理。这里复用 Ctrl+C 的同一条收尾链路：
# 先停下载任务（保留断点）与清理任务，再让 serve_forever 返回，由 main 的 finally
# 依次停通知调度、停采集监听、关 socket、关 TDLib（落 binlog）。
SHUTDOWN_CONFIRM = "shutdown"  # 请求体必须显式带上，防误触/顺手调用
STOP_GRACE_TIMEOUT = PIPELINE_SHUTDOWN_TIMEOUT + 5.0  # 等任务收尾的上限


class ShutdownState:
    """停服进度（幂等）：重复请求只重申一次，避免并发收尾互相打断。"""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.requested = False
        self.message = ""

    def begin(self) -> bool:
        with self.lock:
            if self.requested:
                return False
            self.requested = True
            self.message = "正在收尾退出..."
            return True

    def set_message(self, message: str) -> None:
        with self.lock:
            self.message = message

    def snapshot(self) -> dict:
        with self.lock:
            return {"requested": self.requested, "message": self.message}


SHUTDOWN = ShutdownState()


def _join_with_timeout(thread: threading.Thread | None, timeout: float) -> bool:
    """等线程退出；已结束或本来就没线程都算成功。"""
    if thread is None or not thread.is_alive():
        return True
    thread.join(timeout)
    return not thread.is_alive()


def _shutdown_worker(server: ThreadingHTTPServer) -> None:
    if JOB.running:
        SHUTDOWN.set_message("正在结束下载任务（保留断点）...")
        JOB.control.stop()
        if not _join_with_timeout(JOB.thread, STOP_GRACE_TIMEOUT):
            print(f"  ! 停服：下载任务 {STOP_GRACE_TIMEOUT}s 内未收尾，继续退出")
    if CLEANUP.running:
        SHUTDOWN.set_message("正在结束清理任务...")
        CLEANUP.control.stop()
        if not _join_with_timeout(CLEANUP.thread, STOP_GRACE_TIMEOUT):
            print(f"  ! 停服：清理任务 {STOP_GRACE_TIMEOUT}s 内未收尾，继续退出")
    SHUTDOWN.set_message("正在关闭服务...")
    # serve_forever 返回后由 main 的 finally 完成剩余收尾（停监听/关引擎/落盘）
    server.shutdown()


def request_shutdown(server: ThreadingHTTPServer) -> bool:
    """受理一次停服请求；返回 False 表示之前已经受理过（幂等）。"""
    if not SHUTDOWN.begin():
        return False
    threading.Thread(target=_shutdown_worker, args=(server,), daemon=True).start()
    return True


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #
class Handler(BaseHTTPRequestHandler):
    server_version = "SavedSaver/1.0"

    def log_message(self, fmt, *args):  # 安静一点
        pass

    # -- 工具方法 -------------------------------------------------------- #
    def send_json(self, data, status: int = 200) -> None:
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def send_error_json(self, message: str, status: int = 400) -> None:
        self.send_json({"ok": False, "error": message}, status)

    def redirect(self, location: str, status: int = 302) -> None:
        self.send_response(status)
        self.send_header("Location", location)
        self.end_headers()

    def read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        try:
            return json.loads(self.rfile.read(length).decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return {}

    # -- 路由 ------------------------------------------------------------ #
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = urllib.parse.unquote(parsed.path)
        query = urllib.parse.parse_qs(parsed.query)

        if path in ("/", "/index.html"):
            self.redirect("/download.html"); return
        # /download.html、/viewer.html、/app.js 等静态资源由下方统一处理

        if path == "/api/status":
            self.send_json({"ok": True, "job": JOB.snapshot()})
            return
        if path == "/api/download/params":
            cfg = t.load_config()
            current = t.normalize_download_params(base=cfg)  # 新建任务用 config 默认值
            if JOB.running:  # 有任务时回显该任务快照里的实时参数
                with JOB.lock:
                    current = {"stall_timeout": JOB.stall_timeout,
                               "max_attempts": JOB.max_attempts}
            self.send_json({"ok": True, **current,
                            "cache_dir": _cache_dir_info(cfg)})
            return
        if path == "/api/libraries":
            self.send_json({"ok": True, **library_snapshot()})
            return
        if path == "/api/tasks":
            lib_id = query.get("library", [""])[0] or None
            self.send_json({"ok": True, "tasks": _task_list(lib_id),
                            "current": JOB.task_id if JOB.running else None})
            return
        if path == "/api/cleanup/status":
            self.send_json({"ok": True, "cleanup": CLEANUP.snapshot()})
            return
        if path == "/api/watch/status":
            self.send_json({"ok": True, **watch_status()})
            return
        if path == "/api/notify/status":
            self.send_json(notify_status())
            return
        if path == "/api/proxy":
            cfg = t.load_config()
            raw = (cfg.get("proxy") or "").strip()
            try:
                parsed = t.parse_proxy(raw) if raw else t.auto_proxy()
            except SystemExit as exc:
                self.send_json({"ok": True, "configured": raw, "display": "配置有误",
                                "error": str(exc), "engine_alive": False})
                return
            self.send_json({
                "ok": True,
                "configured": raw,
                "display": t.proxy_display(parsed),
                "kind": parsed[0] if parsed else None,
                "engine_alive": td_engine.current_engine() is not None,
            })
            return
        if path == "/api/watch/chats":
            try:
                limit = max(1, min(int(query.get("limit", ["20"])[0]), 50))
            except ValueError:
                limit = 20
            self.send_json(watch_chats(query.get("q", [""])[0], limit))
            return
        if path == "/api/watch/history":
            try:
                limit = max(1, min(int(query.get("limit", ["200"])[0]), 1000))
            except ValueError:
                limit = 200
            date = query.get("date", [""])[0] or None
            self.send_json({"ok": True, **watch_history(date, limit)})
            return
        if path == "/api/watch/reconcile":
            key = query.get("key", [""])[0]
            self.send_json({"ok": True, **watch_reconcile_detail(key)})
            return
        if path == "/api/cleanup/candidates":
            include_fwd = query.get("include_forwarded", [""])[0] in ("1", "true", "yes")
            cands = cleanup_candidates(
                query.get("library", [""])[0] or None,
                query.get("since", [""])[0], query.get("until", [""])[0],
                [k for k in query.get("kinds", [""])[0].split(",") if k],
                include_forwarded=include_fwd,
            )
            items = cands["items"]
            self.send_json({
                "ok": True, "library_id": cands["library_id"], "count": cands["count"],
                "size": cands["size"], "protected": cands["protected"],
                "items": items[:500], "truncated": len(items) > 500,
            })
            return


        if path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
            return

        if path.endswith(".html") or path.endswith(".css") or path.endswith(".js"):
            target = (WEB_DIR / path.lstrip("/")).resolve()
            if target.is_relative_to(WEB_DIR) and target.is_file():
                self.serve_file(target)
                return

        self.send_error(404)

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        parts = path.strip("/").split("/")
        if (len(parts) == 4 and parts[0] == "api" and parts[1] == "tasks"
                and parts[3] == "continue"):
            task = _task_find(parts[2])
            if task is None:
                self.send_error_json("任务记录不存在")
                return
            if JOB.running:
                self.send_error_json("已有任务在运行，请先停止")
                return
            if CLEANUP.running:
                self.send_error_json("正在清理收藏，请等删除结束后再继续")
                return
            problem = precondition_error()
            if problem:
                self.send_error_json(problem)
                return
            lib = t.get_library(task.get("library_id"))
            if lib is None:
                self.send_error_json("任务所属媒体库已不在库列表中，无法继续")
                return
            if not t.library_out_dir(lib).exists():
                self.send_error_json(f"媒体库目录不存在或离线：{lib['path']}")
                return
            params = dict(task.get("params") or {})
            JOB.control = t.JobControl()
            # 恢复任务级黑名单：重启/续跑后这些文件依然不再下载
            for mid in task.get("blacklist") or []:
                try:
                    JOB.control.blacklist(int(mid))
                except (TypeError, ValueError):
                    continue
            JOB.reset("running")
            with JOB.lock:
                JOB.task_id = task["id"]
                JOB.library_id = lib["id"]
                JOB.library_name = lib["name"]
            _task_set_status(task["id"], "scanning",
                             "从任务记录继续：重新扫描收藏并跳过已下载文件...",
                             clear_stats=True)
            run_job(params, lib)
            self.send_json({"ok": True, "task_id": task["id"]})
            return
        if path == "/api/watch/test":
            self.send_json(watch_probe(self.read_json()))
            return
        if path == "/api/watch/config":
            data, status = watch_save(self.read_json())
            self.send_json(data, status)
            return
        if path == "/api/watch/restart":
            self.send_json({"ok": True, "listener": reload_watch_listener()})
            return
        if path == "/api/notify/config":
            data, status = notify_save(self.read_json())
            self.send_json(data, status)
            return
        if path == "/api/notify/test":
            data = notify_test(self.read_json())
            self.send_json(data, 200 if data.get("ok") else 400)
            return
        if path == "/api/health/check":
            data = health_check()
            self.send_json(data, 200 if data.get("ok") else 400)
            return
        if path == "/api/start":
            if JOB.running:
                self.send_error_json("已有任务在运行，请先停止")
                return
            if CLEANUP.running:
                self.send_error_json("正在清理收藏，请等删除结束后再下载")
                return
            body = self.read_json()
            # 三项参数统一规范化后写入任务快照，任务清单与「继续」都读这份
            body = dict(body)
            body.update(parse_job_params(body))
            problem = precondition_error()
            if problem:
                self.send_error_json(problem)
                return
            lib_id = body.get("library_id")
            lib = t.get_library(lib_id) if lib_id else None
            if lib_id and lib is None:
                self.send_error_json("指定的媒体库不存在")
                return
            if lib is None:
                lib = t.active_library()
            JOB.control = t.JobControl()
            JOB.reset("running")
            task = _task_create(body, lib)
            with JOB.lock:
                JOB.task_id = task["id"]
                JOB.library_id = lib["id"]
                JOB.library_name = lib["name"]
            run_job(body, lib)
            self.send_json({"ok": True, "task_id": task["id"]})
            return
        if path == "/api/cancel":
            body = self.read_json()
            try:
                msg_id = int(body.get("id"))
            except (TypeError, ValueError):
                self.send_error_json("缺少 id")
                return
            JOB.control.cancel(msg_id)
            with JOB.lock:
                item = JOB.files.get(msg_id)
                if item and item["status"] in ("pending", "downloading", "paused"):
                    item["status"] = "cancelled"
            self.send_json({"ok": True})
            return
        if path in ("/api/blacklist", "/api/blacklist/remove"):
            remove = path.endswith("/remove")
            body = self.read_json()
            raw = body.get("ids")
            if raw is None and body.get("id") is not None:
                raw = [body.get("id")]
            all_flag = raw == "all"
            fallback_task = None
            # 指定任务时只处理该任务自己的黑名单：多个历史任务可能各自遗留一批，
            # 不能都落到「最近一条任务」上。
            target_task = None
            target_id = str(body.get("task_id") or "").strip()
            if target_id:
                target_task = _task_find(target_id)
                if target_task is None:
                    self.send_error_json("指定的任务记录不存在")
                    return
                if JOB.running and JOB.task_id != target_id:
                    self.send_error_json("当前有别的任务在运行，请先停止再操作该任务的黑名单")
                    return
            if all_flag:
                live_target = JOB.running and target_task is not None and JOB.task_id == target_id
                if target_task is not None and not remove and not live_target:
                    self.send_error_json("该任务已结束，不能再新增黑名单")
                    return
                if remove and target_task is not None and not live_target:
                    # 历史任务没有实时文件清单，黑名单来自它自己持久化的记录
                    ids = [int(x) for x in (target_task.get("blacklist") or [])]
                    fallback_task = target_task
                else:
                    # 一键互转：加入=把当前所有失败文件拉黑；移出=把当前所有黑名单文件恢复
                    with JOB.lock:
                        if remove:
                            ids = [mid for mid in JOB.order
                                   if JOB.files[mid]["status"] == "blacklisted"]
                        else:
                            ids = [mid for mid in JOB.order
                                   if JOB.files[mid]["status"] in ("failed", "missing")]
                    if not ids and remove and not JOB.running:
                        # 任务已结束且实时清单已清空（刷新页面/重启服务）：回退到任务记录里
                        # 持久化的黑名单 ID，这样「黑名单转重试」在任何时候都还能用一次。
                        fallback_task = _latest_blacklist_task(JOB.library_id)
                        if fallback_task is not None:
                            ids = [int(x) for x in fallback_task.get("blacklist") or []]
                if not ids:
                    self.send_error_json("没有可转换的文件")
                    return
            else:
                if isinstance(raw, (int, str)):
                    raw = [raw]
                try:
                    ids = [int(x) for x in (raw or [])]
                except (TypeError, ValueError):
                    self.send_error_json("ids 必须是消息 ID 列表")
                    return
                if not ids:
                    self.send_error_json("缺少 ids")
                    return
            for mid in ids:
                if remove:
                    JOB.control.unblacklist(mid)
                else:
                    JOB.control.blacklist(mid)
                    JOB.control.cancel(mid)  # 中止在途下载，立即生效
            with JOB.lock:
                for mid in ids:
                    item = JOB.files.get(mid)
                    if not item:
                        continue
                    if remove:
                        item["status"] = "pending"
                    elif item["status"] in ("pending", "downloading", "paused", "failed"):
                        item["status"] = "blacklisted"
            # 写回任务记录并落盘：服务重启/续跑后依然生效（任务级，不跨任务）
            with _TASKS_LOCK:
                task = target_task or _task_find(JOB.task_id) or fallback_task
                if task is not None:
                    cur = {int(x) for x in (task.get("blacklist") or [])}
                    cur = (cur - set(ids)) if remove else (cur | set(ids))
                    task["blacklist"] = sorted(cur)
                    task["updated_at"] = _task_now()
                    _tasks_save()
            msg = None
            mode = "blacklist"
            if remove:
                if JOB.running:
                    for mid in ids:
                        JOB.control.request_retry(mid)  # 重新进队列下载
                    mode = "wake"
                else:
                    # 任务已结束：直接重开一个只含这些文件的任务，转换才有意义
                    owner = target_task or fallback_task or {}
                    lib_id = owner.get("library_id") or JOB.library_id
                    # 子记录挂到原任务下（当前任务记录，或指定/回退的黑名单任务记录）
                    parent_id = owner.get("id") or JOB.task_id
                    msg = start_retry_job(ids, lib_id=lib_id, parent_id=parent_id,
                                          base_params=owner.get("params"))
                    mode = "job"
            if msg:
                self.send_error_json(msg)
                return
            self.send_json({"ok": True, "count": len(ids), "removed": remove,
                            "all": all_flag, "mode": mode})
            return
        if path == "/api/blacklist/retry-all":
            body = self.read_json()
            lib_id = str(body.get("library_id") or "").strip() or None
            lib = t.get_library(lib_id) if lib_id else t.active_library()
            if lib is None:
                self.send_error_json("指定的媒体库不存在")
                return
            # 黑名单 ID 属于各自的库会话，只能汇总当前这一个库，不能跨库混跑
            ids = aggregate_blacklist_ids(lib["id"])
            if not ids:
                self.send_error_json("当前媒体库没有遗留的黑名单文件")
                return
            msg = start_aggregate_retry_job(ids, lib_id=lib["id"])
            if msg:
                self.send_error_json(msg)
                return
            self.send_json({"ok": True, "count": len(ids)})
            return
        if path == "/api/stop":
            JOB.control.stop()
            with JOB.lock:
                JOB.message = "正在结束本次下载..."
            _task_set_status(JOB.task_id, "stopping", "正在结束本次下载...")
            self.send_json({"ok": True})
            return
        if path in ("/api/pause", "/api/resume"):
            body = self.read_json()
            if not JOB.running:
                self.send_error_json("当前没有正在运行的下载任务")
                return
            raw_id = body.get("id")
            pausing = path == "/api/pause"
            if raw_id in (None, "", "all"):
                if pausing:
                    JOB.control.pause()
                else:
                    JOB.control.resume()
                with JOB.lock:
                    if pausing:
                        JOB.message = "已暂停下载，点「继续下载」恢复"
                    elif JOB.control.paused_ids:
                        JOB.message = f"已继续下载（仍有 {len(JOB.control.paused_ids)} 个文件单独暂停）"
                    else:
                        JOB.message = "已继续下载"
                        # 全局恢复：把暂停期间停在批处理中途的文件恢复为等待，
                        # 它们已重新入队，会尽快被重新调度。
                        for item in JOB.files.values():
                            if item["status"] == "paused":
                                item["status"] = "pending"
                if pausing:
                    _task_set_status(JOB.task_id, "paused", "已暂停下载，点「继续下载」恢复")
                else:
                    _task_set_status(
                        JOB.task_id,
                        "retrying" if JOB.status == "retrying" else "running",
                        "已继续下载")
                self.send_json({"ok": True, "id": None,
                                "paused_all": JOB.control.paused_all})
                return
            try:
                msg_id = int(raw_id)
            except (TypeError, ValueError):
                self.send_error_json("id 必须是消息 ID 或 all")
                return
            if pausing:
                JOB.control.pause(msg_id)
            else:
                JOB.control.resume(msg_id)
            with JOB.lock:
                item = JOB.files.get(msg_id)
                if item:
                    if pausing and item["status"] in ("pending", "downloading"):
                        item["status"] = "paused"
                    elif not pausing and item["status"] == "paused":
                        item["status"] = "pending"
            self.send_json({"ok": True, "id": msg_id,
                            "paused_all": JOB.control.paused_all})
            return
        if path == "/api/proxy":
            body = self.read_json()
            value = (body.get("proxy") or "").strip()
            try:
                parsed = t.parse_proxy(value) if value else t.auto_proxy()
            except SystemExit as exc:
                self.send_error_json(str(exc))
                return
            if parsed is not None and body.get("test", True):
                ok, msg = td_engine.test_proxy(parsed)
                if not ok and not body.get("force"):
                    self.send_json({"ok": False, "error": f"代理检活失败：{msg}",
                                    "display": t.proxy_display(parsed)})
                    return
            cfg = t.load_config()
            if value:
                cfg["proxy"] = value
            else:
                cfg.pop("proxy", None)  # 清空即回落到自动探测
            t.save_config(cfg)
            engine = td_engine.current_engine()
            applied = False
            if engine is not None:
                try:
                    engine.set_proxy(parsed)  # 热切换：不重启、不打断任务
                    applied = True
                except Exception as exc:
                    self.send_error_json(f"配置已保存，但热切换失败：{exc}")
                    return
            self.send_json({
                "ok": True, "applied": applied,
                "display": t.proxy_display(parsed),
                "message": "已立即生效" if applied else "任务未运行，下次启动生效",
            })
            return
        if path == "/api/download/cache":
            body = self.read_json()
            cfg = t.load_config()
            section = dict(cfg.get("download") or {})
            raw = str(body.get("cache_dir") or "").strip()
            if raw:
                try:
                    target = Path(raw).expanduser()
                    target.mkdir(parents=True, exist_ok=True)
                except OSError as exc:
                    self.send_error_json(f"目录不可用：{exc}")
                    return
                if not os.access(target, os.W_OK):
                    self.send_error_json("目录不可写，请检查权限")
                    return
                section["cache_dir"] = str(target.resolve())
            else:
                section.pop("cache_dir", None)  # 清空即回落到 tdlib_db/files
            cfg["download"] = section
            t.save_config(cfg)
            # files_directory 只在 TDLib 初始化时读取，引擎已创建就改不了；
            # 引擎还没起来时直接改运行期值，下次取引擎即用新目录。
            engine = td_engine.current_engine()
            if engine is None:
                td_engine.set_cache_dir(section.get("cache_dir"))
            self.send_json({
                "ok": True,
                "cache_dir": _cache_dir_info(cfg),
                "applied": engine is None,
                "effective_now": str(td_engine.cache_dir()),
                "message": ("已生效" if engine is None
                            else "已保存；重启服务后生效"),
            })
            return
        if path == "/api/download/params":
            body = self.read_json()
            cfg = t.load_config()
            # 字段存在但非数字时明确报错；越界值交由 normalize 钳制后落盘
            try:
                if body.get("stall_timeout") is not None:
                    float(body["stall_timeout"])
                if body.get("max_attempts") is not None:
                    int(body["max_attempts"])
            except (TypeError, ValueError):
                self.send_error_json("停滞秒数与尝试次数必须是数字")
                return
            params = t.normalize_download_params(
                body.get("stall_timeout"), body.get("max_attempts"), base=cfg)
            cfg["download"] = params  # 作为新任务的默认值
            t.save_config(cfg)
            applied = t.apply_download_params(cfg)  # 只改模块全局，HTTP 线程直接生效
            if JOB.running:  # 与并发数一样写回当前任务快照，续跑沿用改动后的值
                _task_set_params(JOB.task_id, params)
            with JOB.lock:
                JOB.stall_timeout = params["stall_timeout"]
                JOB.max_attempts = params["max_attempts"]
            self.send_json({"ok": True, "applied": True, **applied})
            return
        if path == "/api/concurrency":
            body = self.read_json()
            try:
                value = max(1, min(16, int(body.get("concurrency"))))
            except (TypeError, ValueError):
                self.send_error_json("concurrency 必须是 1~16 的整数")
                return
            with JOB.lock:
                status, gate, loop = JOB.status, JOB.gate, JOB.loop
                live = status in ("running", "scanning") and gate is not None and loop is not None
                if live:
                    JOB.concurrency = value  # 界面上即时回显
            if not live:
                self.send_json({
                    "ok": True, "applied": False, "concurrency": value,
                    "message": "任务未在下载中，将在下次任务生效",
                })
                return
            try:  # 闸门在事件循环线程里，跨线程改上限必须投递过去
                loop.call_soon_threadsafe(gate.set_limit, value)
            except RuntimeError:  # 循环已关闭（任务刚好结束）
                self.send_json({
                    "ok": True, "applied": False, "concurrency": value,
                    "message": "任务已结束，将在下次任务生效",
                })
                return
            _task_set_params(JOB.task_id, {"concurrency": value})  # 写回任务快照
            self.send_json({"ok": True, "applied": True, "concurrency": value})
            return
        if path == "/api/cleanup":
            if JOB.running:
                self.send_error_json("下载任务进行中，请先结束再清理收藏")
                return
            if CLEANUP.running:
                self.send_error_json("已有清理任务在运行")
                return
            problem = precondition_error()
            if problem:
                self.send_error_json(problem)
                return
            body = self.read_json()
            if (body.get("confirm") or "").strip() != "删除":
                self.send_error_json("二次确认未通过：请在确认框输入「删除」")
                return
            cands = cleanup_candidates(body.get("library_id"), body.get("since"),
                                       body.get("until"), body.get("kinds") or None,
                                       include_forwarded=bool(body.get("include_forwarded")))
            allowed = cands["items"]
            if body.get("all"):
                chosen = allowed
            else:
                try:
                    ids = {int(x) for x in (body.get("ids") or [])}
                except (TypeError, ValueError):
                    self.send_error_json("ids 必须是消息 ID 数组")
                    return
                chosen = [it for it in allowed if it["msg_id"] in ids]
            if not chosen:
                self.send_error_json("没有可删除的消息：请先下载成功且此前未删除过")
                return
            targets = [{"id": it["msg_id"], "path": it["abs_path"], "size": it["size"]}
                       for it in chosen]
            run_cleanup(targets, cands["library_id"])
            self.send_json({"ok": True, "count": len(targets),
                            "size": sum(it["size"] for it in chosen)})
            return
        if path == "/api/cleanup/stop":
            CLEANUP.control.stop()
            with CLEANUP.lock:
                CLEANUP.message = "正在停止删除..."
            self.send_json({"ok": True})
            return
        if path == "/api/shutdown":
            body = self.read_json()
            if body.get("confirm") != SHUTDOWN_CONFIRM:
                self.send_error_json(
                    f"缺少确认字段：请在请求体里带上 confirm=\"{SHUTDOWN_CONFIRM}\"", 400)
                return
            first = request_shutdown(self.server)
            self.send_json({"ok": True, "accepted": first,
                            "message": "正在收尾退出，稍后服务将停止"})
            return
        self.send_error_json("未知接口", 404)

    def do_DELETE(self):
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/api/tasks/"):
            task_id = path[len("/api/tasks/"):]
            if JOB.running and JOB.task_id == task_id:
                self.send_error_json("该任务正在运行，请先结束再删除记录")
                return
            with _TASKS_LOCK:
                tasks = _tasks_load()
                keep = [x for x in tasks if x.get("id") != task_id]
                if len(keep) == len(tasks):
                    self.send_error_json("任务记录不存在")
                    return
                _TASKS[:] = keep
                _tasks_save()
            self.send_json({"ok": True})
            return
        self.send_error_json("未知接口", 404)


    # -- 文件输出（支持 Range，视频可拖动进度） --------------------------- #
    def serve_file(self, path: Path) -> None:
        try:
            size = path.stat().st_size
        except OSError:
            self.send_error(404)
            return
        ctype = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        if ctype.startswith("text/") or ctype in ("application/javascript",):
            ctype += "; charset=utf-8"

        start, end = 0, size - 1
        partial = False
        header = self.headers.get("Range", "")
        if header.startswith("bytes="):
            spec = header[6:].split(",")[0].strip()
            first, _, last = spec.partition("-")
            try:
                if first:
                    start = int(first)
                    end = int(last) if last else size - 1
                elif last:
                    start = max(0, size - int(last))
                partial = True
            except ValueError:
                partial = False
        start = max(0, min(start, max(size - 1, 0)))
        end = max(start, min(end, size - 1))
        length = end - start + 1 if size else 0

        self.send_response(206 if partial else 200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(length))
        self.send_header("Accept-Ranges", "bytes")
        # 前端代码走 no-cache：改完重启后浏览器立刻拿到新脚本，不会被 1 小时缓存挡住
        self.send_header("Cache-Control", "no-cache" if path.suffix.lower() in
                         (".html", ".css", ".js") else "public, max-age=3600")
        if partial:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.end_headers()

        try:
            with path.open("rb") as fh:
                fh.seek(start)
                remaining = length
                while remaining > 0:
                    chunk = fh.read(min(256 * 1024, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="收藏下载器 Web 界面")
    parser.add_argument("--host", default="0.0.0.0",
                        help="监听地址，默认 0.0.0.0（局域网可访问）；仅本机访问用 127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--no-browser", action="store_true", help="启动后不自动打开浏览器")
    parser.add_argument("--library", default=os.environ.get("TARGET_LIBRARY"),
                        help="下载目标库目录（也可用环境变量 TARGET_LIBRARY）；"
                             "缺省回退首个本地库")
    return parser


def main() -> None:
    global TARGET_LIB
    args = _build_arg_parser().parse_args()

    # 目标库来源（方案 §10.3 阶段 0 第 4 步）：显式 --library / TARGET_LIBRARY 优先，
    # 不再由媒体端 libraries.json 的活跃库决定；两者都缺省才回退首个本地库并告警。
    if not args.library:
        print("  ! 未指定 --library / TARGET_LIBRARY，回退首个本地库")
    target_lib = ml.set_target_library(args.library)
    TARGET_LIB = target_lib

    # 文件缓存目录必须在任何 TDLib 实例创建之前定下来（files_directory 只在
    # setTdlibParameters 时读取，运行中改不了，需重启服务）。
    try:
        print(f"文件缓存目录：{t.apply_cache_dir()}")
    except OSError as exc:
        print(f"  ! 文件缓存目录不可用（{exc}），回落到默认目录")

    # 首次启动种子默认库（把现有 ./downloads 注册进来）。离线库（移动盘已拔掉）
    # 只告警不创建，否则 FileNotFoundError 会让整个服务起不来。
    libs, _ = t.load_libraries()
    for lib in libs:
        try:
            t.library_out_dir(lib).mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            print(f"  ! 库「{lib['name']}」当前不可用（{exc}），按离线处理")

    # Windows 的 SO_REUSEADDR 允许两个进程同时绑定同一端口，请求会随机命中旧进程，
    # 表现为改了代码却仍返回旧结果。启动前探测一次，占用则直接退出。
    # 监听 0.0.0.0 时用 127.0.0.1 探测，避免把通配地址当目标去连。
    probe_host = "127.0.0.1" if args.host in ("0.0.0.0", "") else args.host
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.settimeout(0.3)
        if probe.connect_ex((probe_host, args.port)) == 0:
            raise SystemExit(
                f"端口 {args.port} 已被占用：请先停止已有的 server 进程后再启动")
    finally:
        probe.close()

    # 启动时统一升级各库索引结构（如新增 duration 列），避免读到旧表。
    # 下载端负责 A（index.sqlite）升级；B（media.sqlite）由媒体端启动时升级。
    for lib in t.load_libraries()[0]:
        db_path = t.library_index_db_path(lib)
        if db_path.exists():
            try:
                t.open_a_db(db_path).close()
            except Exception as exc:
                print(f"  ! 库「{lib['name']}」索引升级失败：{exc}")

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    # 0.0.0.0 不能直接当浏览器地址，本机用 127.0.0.1，另列出局域网地址供其他设备访问。
    local_host = "127.0.0.1" if args.host in ("0.0.0.0", "") else args.host
    url = f"http://{local_host}:{args.port}/download.html"
    print(f"服务已启动: {url}")
    lan_ips = lan_addresses() if args.host in ("0.0.0.0", "") else []
    for ip in lan_ips:
        print(f"  局域网访问: http://{ip}:{args.port}/download.html")
    # 钉钉通知发到手机上，127.0.0.1 打不开，优先用局域网地址（没有则回退本机地址）。
    notify_url = (f"http://{lan_ips[0]}:{args.port}/download.html"
                  if lan_ips else url)
    print("  /download.html  下载管理（默认首页）")
    print(f"下载目标库：{target_lib['name']} → {target_lib['path']}")
    print("下载/清理/采集三页可通过左侧栏互相切换。左下「退出服务」或 Ctrl+C 停止")

    # 采集监听与 Web 同进程：tdlib_db 只允许一个进程持有，分成两个进程会互相抢锁。
    # 监听器只把资源转发进收藏；入库由对账回调在每次对账后跑一次增量扫描。
    start_watch_listener()
    start_notify_scheduler()
    notify_startup(notify_url, target_lib)

    if not args.no_browser:
        threading.Timer(0.8, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n已停止")
    finally:
        stop_notify_scheduler()
        stop_watch_listener()
        server.server_close()
        td_engine.close_engine()  # 正常退出时让 TDLib 落盘（binlog flush）
        if SHUTDOWN.snapshot()["requested"]:
            print("\n服务已停止（面板「退出服务」）")


if __name__ == "__main__":
    main()
