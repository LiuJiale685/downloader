#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""启动后健康自检：代理/网络连通、TDLib 连接、目录可写与磁盘空间、采集配置、
采集目标群可访问与白名单成员在群内。

背景见 docs/开机自启采集零命中排查报告.md：开机自启时服务比用户级代理先起来，
TDLib 连不上 Telegram 却仍能从本地缓存应答 getChat，日志里的「采集监听已启动」
是假阳性。这里补一次真实联网校验，并顺带检查目录/空间等，结果打进钉钉启动通知。

结果结构：
    {"status": "ok|warn|fail",
     "checks": [{"name": str, "status": "ok|warn|fail", "detail": str}, ...]}
"""

from __future__ import annotations

import asyncio
import os
import shutil
import socket
import time
from pathlib import Path

import tg_saver as t
import td_engine
import watch as watch_mod

OK, WARN, FAIL = "ok", "warn", "fail"
LABELS = {OK: "正常", WARN: "注意", FAIL: "异常"}

# 文件缓存所在磁盘剩余空间低于该值时记一条「注意」（不判异常，只是提前预警）
MIN_FREE_BYTES = 2 * 1024 ** 3

# 采集接入检测（getChat / getChatMember 一组只读请求）整体超时
WATCH_PROBE_TIMEOUT = 20.0

STATE_LABELS = {
    "connectionStateReady": ("已连接", OK),
    "connectionStateUpdating": ("连接中/同步中", WARN),
    "connectionStateConnecting": ("正在连接", FAIL),
    "connectionStateConnectingToProxy": ("正在连接代理", FAIL),
    "connectionStateWaitingForNetwork": ("等待网络", FAIL),
}


def _check(name: str, status: str, detail: str) -> dict:
    return {"name": name, "status": status, "detail": detail}


def _probe_tcp(host: str, port: int, timeout: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _dir_writable(path: Path) -> tuple[bool, str]:
    """目录能否创建并写入；返回 (是否可用, 说明文字)。"""
    try:
        path.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        return False, f"无法创建（{exc}）"
    probe = path / f".health_{os.getpid()}.tmp"
    try:
        probe.write_text("ok", encoding="utf-8")
        return True, "可写"
    except OSError as exc:
        return False, f"不可写（{exc}）"
    finally:
        try:
            probe.unlink()
        except OSError:
            pass


# --------------------------------------------------------------------------- #
# 各项检查
# --------------------------------------------------------------------------- #
def _proxy_target(cfg: dict) -> tuple[tuple | None, str | None]:
    """配置里的代理优先；未配置则按常见端口自动探测。返回 (代理元组, 解析错误)。"""
    raw = str((cfg or {}).get("proxy") or "").strip()
    if raw:
        try:
            return t.parse_proxy(raw), None
        except SystemExit as exc:
            return None, str(exc)
    return t.auto_proxy(), None


def _check_proxy(proxy: tuple | None, err: str | None,
                 retries: int, retry_wait: float) -> dict:
    """代理端口是否有人监听：开机自启最常见的故障点，等一会儿再判失败。"""
    if err:
        return _check("代理", FAIL, f"config.proxy 无法解析：{err}")
    if proxy is None:
        return _check("代理", OK, "直连（未配置代理，也未探测到本机代理端口）")
    display = t.proxy_display(proxy)
    for attempt in range(retries + 1):
        if _probe_tcp(proxy[1], proxy[2]):
            return _check("代理", OK, f"{display} 端口可连接")
        if attempt < retries:
            time.sleep(retry_wait)
    return _check("代理", FAIL,
                  f"{display} 连不上（开机自启时 Clash 等用户级代理往往还没起来）")


def _check_network(proxy: tuple | None, err: str | None, timeout: float = 8.0) -> dict:
    """真实联网校验：经代理 testProxy 打到 Telegram DC，不读本地缓存。"""
    if err:
        return _check("网络", FAIL, "代理配置无法解析，跳过联网校验")
    if proxy is None:
        return _check("网络", WARN, "未使用代理，联网状态见「TDLib 连接」")
    try:
        ok, msg = td_engine.test_proxy(proxy, timeout=timeout)
    except Exception as exc:
        return _check("网络", FAIL, f"testProxy 异常：{exc}")
    return _check("网络", OK if ok else FAIL,
                  f"经 {t.proxy_display(proxy)} 到 Telegram：{msg}")


def _check_connection(engine) -> dict:
    """TDLib 网络连接状态：进程活着但断网时这里会直接暴露。"""
    if engine is None:
        return _check("TDLib 连接", WARN, "引擎未启动（未登录或采集/下载都还没用到）")
    state: dict = {}
    try:
        state = asyncio.run(engine.get_connection_state(timeout=5.0))
    except Exception as exc:
        state = engine.connection_state
        if not state:
            return _check("TDLib 连接", WARN, f"读取连接状态失败：{exc}")
    kind = str((state or {}).get("@type") or "")
    label, status = STATE_LABELS.get(kind, (kind or "未知", WARN))
    return _check("TDLib 连接", status, label)


def _check_dirs() -> list[dict]:
    """下载记录目录 / TDLib 数据目录 / 文件缓存（含剩余空间）。"""
    checks: list[dict] = []

    downloads = t.BASE_DIR / "downloads"
    ok, detail = _dir_writable(downloads)
    checks.append(_check("记录目录", OK if ok else FAIL, f"{downloads} {detail}"))

    db_dir = td_engine.TD_DB_DIR
    if not (db_dir / "td.binlog").exists():
        checks.append(_check("TDLib 数据", FAIL,
                             f"{db_dir} 缺少 td.binlog（未登录？先运行 python tg_saver.py --login）"))
    else:
        ok, detail = _dir_writable(db_dir)
        checks.append(_check("TDLib 数据", OK if ok else FAIL, f"{db_dir} {detail}"))

    cache = td_engine.cache_dir()
    ok, detail = _dir_writable(cache)
    if not ok:
        checks.append(_check("文件缓存", FAIL, f"{cache} {detail}"))
    else:
        try:
            free = shutil.disk_usage(cache).free
        except OSError as exc:
            checks.append(_check("文件缓存", WARN, f"{cache} 可写，剩余空间未知（{exc}）"))
        else:
            checks.append(_check("文件缓存", OK if free >= MIN_FREE_BYTES else WARN,
                                 f"{cache} 可写，剩余 {t.human(free)}"))
    return checks


def _check_library(target_lib: dict | None) -> dict:
    """目标媒体库目录可写（移动盘没插、盘符变了都能直接看出来）。"""
    if not target_lib:
        return _check("媒体库", WARN, "未指定目标媒体库")
    name = target_lib.get("name") or "?"
    try:
        path = t.library_out_dir(target_lib)
    except Exception as exc:
        return _check("媒体库", FAIL, f"{name} 目录无法解析：{exc}")
    ok, detail = _dir_writable(path)
    if not ok:
        return _check("媒体库", FAIL, f"{name} → {path} {detail}（移动盘未插？）")
    return _check("媒体库", OK, f"{name} → {path} 可写")


def _check_watch(cfg: dict) -> dict:
    """采集配置是否完整；未启用时只做提示。"""
    try:
        w = watch_mod.normalize_config((cfg or {}).get("watch"))
    except Exception as exc:
        return _check("采集配置", FAIL, f"watch 配置非法：{exc}")
    if not w.get("enabled"):
        return _check("采集配置", OK, "未启用（watch.enabled=false）")
    if not w.get("target_chat_id"):
        return _check("采集配置", FAIL, "已启用但 target_chat_id 为空")
    windows = ",".join(str(x) for x in (w.get("windows") or []))
    title = w.get("target_title") or w["target_chat_id"]
    return _check("采集配置", OK, f"群 {title}，窗口 {windows}")


async def _probe_watch(engine, chat_ref, sender_ids, labels=None) -> list[dict]:
    """只读接入检测：群可访问且是超级群、白名单成员是否在群内。

    口径与页面「检测接入」一致（复用 watch.check_member_in_chat）：
    在群内是必须项；是否管理员只是提示，不判异常。
    """
    labels = labels or {}
    checks: list[dict] = []
    try:
        chat = await watch_mod.resolve_chat(engine, chat_ref)
    except Exception as exc:
        return [_check("采集目标群", FAIL, f"无法访问群组 {chat_ref}：{exc}")]

    cid = int(chat.get("id") or 0)
    ctype = (chat.get("type") or {}).get("@type") or ""
    title = chat.get("title") or "(无标题)"
    if ctype != "chatTypeSupergroup":
        checks.append(_check("采集目标群", FAIL,
                             f"{title} 类型是 {ctype or '未知'}，采集只支持超级群"))
    else:
        checks.append(_check("采集目标群", OK, f"{title} 可访问"))

    if not sender_ids:
        checks.append(_check("采集白名单", FAIL, "没有配置可采的成员"))
        return checks

    for uid in sender_ids:
        label = labels.get(str(uid))
        if not label:
            try:
                _, user = await watch_mod.resolve_user(engine, int(uid))
                label = watch_mod.user_display_name(user) or f"用户{uid}"
            except Exception:
                label = f"用户{uid}"
        name = f"采集账号 {label}"
        try:
            member = await engine.request({
                "@type": "getChatMember", "chat_id": cid,
                "member_id": {"@type": "messageSenderUser", "user_id": int(uid)}})
        except Exception as exc:
            hint, query_limited = watch_mod.member_query_error(exc)
            checks.append(_check(name, WARN if query_limited else FAIL,
                                 "不是群管理员" if query_limited else hint))
            continue
        verdict = watch_mod.check_member_in_chat(member)
        v = verdict["verdict"]
        if verdict["in_chat"] is False:
            checks.append(_check(name, FAIL, "不在群内"))
        elif verdict["in_chat"] is None:
            checks.append(_check(name, WARN, "无法判定是否在群内"))
        elif not v["is_admin"]:
            checks.append(_check(name, WARN, "不是管理员"))
        elif v["can_delete_messages"]:
            checks.append(_check(name, OK, "管理员，可删他人消息"))
        else:
            checks.append(_check(name, WARN, "管理员，但不能删他人消息"))
    return checks


def _check_watch_access(cfg: dict, engine) -> list[dict]:
    """采集目标群可访问 + 白名单成员在群内（需要联网；未启用时跳过）。"""
    try:
        w = watch_mod.normalize_config((cfg or {}).get("watch"))
    except Exception:
        return []  # 配置本身非法已由「采集配置」项报出，不再重复
    if not w.get("enabled") or not w.get("target_chat_id"):
        return []
    if engine is None or not getattr(engine, "ready", False):
        return [_check("采集目标群", WARN, "TDLib 未就绪，跳过群/白名单检测")]
    chat_ref = int(w["target_chat_id"])
    sender_ids = [int(x) for x in (w.get("sender_allow") or [])]
    labels = w.get("sender_labels") or {}
    try:
        return asyncio.run(asyncio.wait_for(
            _probe_watch(engine, chat_ref, sender_ids, labels),
            WATCH_PROBE_TIMEOUT))
    except asyncio.TimeoutError:
        return [_check("采集目标群", WARN,
                       f"检测超时（>{WATCH_PROBE_TIMEOUT:.0f} 秒）")]
    except Exception as exc:
        return [_check("采集目标群", WARN, f"检测失败：{exc}")]


# --------------------------------------------------------------------------- #
# 汇总
# --------------------------------------------------------------------------- #
def run_startup_checks(*, cfg: dict | None = None, engine=None,
                       target_lib: dict | None = None,
                       retries: int = 2, retry_wait: float = 3.0) -> dict:
    """跑一轮启动自检；代理不可用时按 retries/retry_wait 重试，仍失败才判异常。"""
    if cfg is None:
        cfg = t.load_config()
    if engine is None:
        engine = td_engine.current_engine()
    proxy, proxy_err = _proxy_target(cfg)
    checks = [_check_proxy(proxy, proxy_err, retries, retry_wait),
              _check_network(proxy, proxy_err),
              _check_connection(engine)]
    checks.extend(_check_dirs())
    checks.append(_check_library(target_lib))
    checks.append(_check_watch(cfg))
    checks.extend(_check_watch_access(cfg, engine))
    statuses = [c["status"] for c in checks]
    status = FAIL if FAIL in statuses else (WARN if WARN in statuses else OK)
    return {"status": status, "checks": checks,
            "proxy": t.proxy_display(proxy) if proxy else "直连"}


def summary(result: dict) -> str:
    """一行摘要：5 项正常，1 项异常。"""
    checks = (result or {}).get("checks") or []
    counts = {s: sum(1 for c in checks if c["status"] == s) for s in (OK, WARN, FAIL)}
    parts = [f"{counts[s]} 项{LABELS[s]}" for s in (FAIL, WARN, OK) if counts[s]]
    return "，".join(parts) or "无检查项"
