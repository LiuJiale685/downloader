#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""钉钉通知：小时下载进度、任务完成、采集对账、服务启动四条线。

挂在 server.py 的常驻线程里跑（与采集监听、增量扫描同进程），配置在 config.json
的 notify 段。优先级约定：
  ① 静默时段（如 20:00–07:00，支持跨零点）优先级最高，期间一律不发，
     包括「发送测试消息」与「服务启动通知」（起止相同表示不设静默）；
  ② 小时进度通知只在有活动（任务在跑或有新增内容）时发，间隔可配；
  ③ 每个下载任务结束都发一条完成通知（总计 / 跳过 / 判重跳过 / 下载后 hash
     判重 / 黑名单 / 有效）；
  ④ 每个采集对账窗口发一条对账通知（命中 / 重复）；
  ⑤ 服务启动就绪时发一条启动通知（机器名 / 访问地址 / 媒体库 / 采集监听 /
     待继续任务 / 可黑名单转重试的文件数 / 启动健康自检结果）；
  ⑥ 启动自检总体异常时，每 5 分钟复检一次直到恢复正常，每轮结果都发钉钉
     （含最后恢复的那一轮；静默时段内仍不发）。

统计口径：
- 下载进度按「内容」去重：files 表按 sha256 聚合，同一内容多条消息只算一次；
- 时段按本地时区，取每个 sha256 最早入库时间（indexed_at）判断落在哪个窗口。

手动验证：
    python notify.py --dry-run     # 只打印小时通知
    python notify.py --send        # 真发一条
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import logging
import sqlite3
import sys
import threading
import time
import urllib.parse
from datetime import datetime, timedelta
from pathlib import Path

import tg_saver as t

try:
    import requests
except ImportError:  # 只在真正发送时才需要
    requests = None

logger = logging.getLogger("notify")
if not logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
    logger.addHandler(_handler)
    logger.setLevel(logging.INFO)

# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #
DEFAULTS = {
    "enabled": False,
    "webhook_url": "",
    "secret": "",
    "at_mobiles": [],
    "at_all": False,
    # 静默时段（支持跨零点，如 20:00–07:00）：优先级最高，期间一律不发（含测试/启动通知）
    "quiet_start": "20:00",
    "quiet_end": "07:00",
    "hourly_interval_h": 1,           # 小时进度通知的间隔（小时）
    "hourly_only_when_active": True,  # 只在有任务或有新增内容时发小时通知
    "slack_min": 5,                   # 整点后多少分钟内仍补发（服务重启/短抖动）
    "on_job_done": True,              # 每个下载任务结束时发一条完成通知
    "on_reconcile": True,             # 每个采集对账窗口发一条「命中/重复」通知
    "on_startup": True,               # 服务启动就绪时发一条启动通知
    "state_path": "",                 # 已发记录，缺省 downloads/notify_state.json
}

KIND_ORDER = ("video", "photo", "animation", "document", "audio", "voice",
              "sticker", "text")
KIND_LABELS = {"video": "视频", "photo": "图片", "animation": "动图",
               "document": "文档", "audio": "音频", "voice": "语音",
               "sticker": "贴纸", "text": "文本"}


def _parse_hhmm(value, default: str) -> str:
    """把 'HH:MM' 规范成 'HH:MM'；非法值静默回退默认。"""
    try:
        hh, mm = (int(x) for x in str(value).strip().split(":"))
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            return f"{hh:02d}:{mm:02d}"
    except (TypeError, ValueError):
        pass
    return default


def _minutes_of(value: str) -> int:
    hh, mm = (int(x) for x in str(value).split(":"))
    return hh * 60 + mm


def in_quiet_hours(cfg: dict, now: datetime) -> bool:
    """now 是否落在静默时段内；起止相同表示不设静默。"""
    start = _minutes_of(cfg.get("quiet_start") or DEFAULTS["quiet_start"])
    end = _minutes_of(cfg.get("quiet_end") or DEFAULTS["quiet_end"])
    if start == end:
        return False
    cur = now.hour * 60 + now.minute
    if start < end:
        return start <= cur < end
    return cur >= start or cur < end  # 跨零点，如 20:00–07:00


def normalize_config(raw: dict | None) -> dict:
    """补全 notify 配置并做上下限钳制；非法值静默回退默认，不阻断服务启动。"""
    cfg = dict(DEFAULTS)
    cfg.update(raw or {})
    cfg["webhook_url"] = str(cfg.get("webhook_url") or "").strip()
    cfg["secret"] = str(cfg.get("secret") or "").strip()
    mobiles = cfg.get("at_mobiles") or []
    cfg["at_mobiles"] = [str(x) for x in mobiles] if isinstance(mobiles, list) else []
    cfg["at_all"] = bool(cfg.get("at_all"))
    cfg["quiet_start"] = _parse_hhmm(cfg.get("quiet_start"), DEFAULTS["quiet_start"])
    cfg["quiet_end"] = _parse_hhmm(cfg.get("quiet_end"), DEFAULTS["quiet_end"])
    try:
        cfg["hourly_interval_h"] = min(max(int(cfg.get("hourly_interval_h")), 1), 24)
    except (TypeError, ValueError):
        cfg["hourly_interval_h"] = DEFAULTS["hourly_interval_h"]
    cfg["hourly_only_when_active"] = bool(cfg.get("hourly_only_when_active", True))
    try:
        cfg["slack_min"] = min(max(int(cfg.get("slack_min")), 1), 30)
    except (TypeError, ValueError):
        cfg["slack_min"] = DEFAULTS["slack_min"]
    cfg["enabled"] = bool(cfg.get("enabled"))
    cfg["on_job_done"] = bool(cfg.get("on_job_done", True))
    cfg["on_reconcile"] = bool(cfg.get("on_reconcile", True))
    cfg["on_startup"] = bool(cfg.get("on_startup", True))
    cfg["state_path"] = str(cfg.get("state_path") or "").strip()
    return cfg


# --------------------------------------------------------------------------- #
# 钉钉机器人
# --------------------------------------------------------------------------- #
class DingTalkBot:
    """钉钉群机器人客户端（加签 + 重试），失败只返回 False，不抛异常。"""

    def __init__(self, webhook_url: str, secret: str = "", at_mobiles=None,
                 at_all: bool = False, timeout: int = 10, retries: int = 3) -> None:
        self.webhook_url = webhook_url
        self.secret = secret or ""
        self.at_mobiles = list(at_mobiles or [])
        self.at_all = bool(at_all)
        self.timeout = timeout
        self.retries = max(1, retries)

    def _signed_url(self) -> str:
        if not self.secret:
            return self.webhook_url
        timestamp = str(int(time.time() * 1000))
        string_to_sign = f"{timestamp}\n{self.secret}"
        digest = hmac.new(self.secret.encode("utf-8"),
                          string_to_sign.encode("utf-8"),
                          digestmod=hashlib.sha256).digest()
        sign = urllib.parse.quote_plus(base64.b64encode(digest))
        sep = "&" if "?" in self.webhook_url else "?"
        return f"{self.webhook_url}{sep}timestamp={timestamp}&sign={sign}"

    def send_markdown(self, title: str, text: str) -> bool:
        if requests is None:
            logger.error("缺少依赖 requests，请先 pip install requests")
            return False
        message = {
            "msgtype": "markdown",
            "markdown": {"title": title, "text": text},
            "at": {"atMobiles": self.at_mobiles, "isAtAll": self.at_all},
        }
        url = self._signed_url()
        last_err = ""
        for attempt in range(1, self.retries + 1):
            try:
                resp = requests.post(url, json=message,
                                     headers={"Content-Type": "application/json"},
                                     timeout=self.timeout)
                data = resp.json() if resp.status_code == 200 else {}
                if data.get("errcode", -1) == 0:
                    logger.info("钉钉消息发送成功（%s）", title)
                    return True
                last_err = f"errcode={data.get('errcode')}, errmsg={data.get('errmsg', '')}"
            except Exception as exc:  # 超时 / 连接失败 / 解析异常
                last_err = f"{type(exc).__name__}: {exc}"
            logger.warning("钉钉发送失败（第 %d 次）：%s", attempt, last_err)
            if attempt < self.retries:
                time.sleep(1)
        logger.error("钉钉消息最终发送失败：%s", last_err)
        return False


# --------------------------------------------------------------------------- #
# 下载统计（按 sha256 去重）
# --------------------------------------------------------------------------- #
def _parse_iso(value) -> datetime | None:
    """把库里的 ISO 时间统一成「本地时区的 naive datetime」，方便与 now 比较。"""
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone().replace(tzinfo=None)
    return dt


def content_snapshot(sections: dict[str, tuple[datetime | None, datetime | None]]) -> dict:
    """统计各时段新增内容（去重口径）。

    sections：名称 → (起, 止)，None 表示该侧不限。按 sha256 跨库取最早入库时间，
    只有最早入库落在窗口内的才算「该时段新增」，重复消息/判重跳过不会重复计数。
    """
    first: dict[str, tuple[datetime | None, str | None, int]] = {}
    for lib in t.load_libraries()[0]:
        db = t.library_index_db_path(lib)
        if not db.exists():
            continue
        try:
            conn = sqlite3.connect(str(db), timeout=5)
        except sqlite3.Error:
            continue
        try:
            rows = conn.execute(
                "SELECT sha256, kind, size, indexed_at FROM files").fetchall()
        except sqlite3.DatabaseError:
            rows = []
        finally:
            conn.close()
        for sha, kind, size, indexed_at in rows:
            if not sha:
                continue
            dt = _parse_iso(indexed_at)
            old = first.get(sha)
            if old is None:
                first[sha] = (dt, kind, int(size or 0))
            else:
                earliest = old[0]
                if dt is not None and (earliest is None or dt < earliest):
                    earliest = dt
                first[sha] = (earliest, old[1] or kind,
                              max(old[2], int(size or 0)))

    out: dict[str, dict] = {}
    for name, (start, end) in sections.items():
        count = total = 0
        kinds: dict[str, int] = {}
        for dt, kind, size in first.values():
            if start is not None and (dt is None or dt < start):
                continue
            if end is not None and (dt is None or dt >= end):
                continue
            count += 1
            total += size
            key = kind or "?"
            kinds[key] = kinds.get(key, 0) + 1
        out[name] = {"files": count, "bytes": total, "kinds": kinds}
    return out


def _kind_line(kinds: dict) -> str:
    parts = [f"{KIND_LABELS.get(k, k)} {n:,}"
             for k in KIND_ORDER for n in (kinds.get(k, 0),) if n]
    return " · ".join(parts)


def _fmt_volume(stat: dict) -> str:
    return f"{stat['files']:,} 个 / {t.human(stat['bytes'])}"


def _fmt_eta(seconds) -> str:
    try:
        seconds = int(seconds)
    except (TypeError, ValueError):
        return "?"
    if seconds < 60:
        return f"{seconds} 秒"
    if seconds < 3600:
        return f"{seconds // 60} 分钟"
    return f"{seconds // 3600} 小时 {seconds % 3600 // 60} 分"


# --------------------------------------------------------------------------- #
# 消息构造
# --------------------------------------------------------------------------- #
ACTIVE_JOB_STATES = {"scanning", "running", "retrying", "paused"}


def _job_lines(job: dict | None) -> list[str]:
    if not job or job.get("status") not in ACTIVE_JOB_STATES:
        return ["- 空闲"]
    counters = job.get("counters") or {}
    parts = [f"进度 {job.get('checked', 0):,}/{job.get('total', 0):,}",
             f"下载 {counters.get('downloaded', 0):,}",
             f"跳过 {counters.get('skipped', 0):,}"]
    if counters.get("blacklisted"):
        parts.append(f"拉黑 {counters['blacklisted']:,}")
    if counters.get("failed"):
        parts.append(f"失败 {counters['failed']:,}")
    if counters.get("too_large"):
        parts.append(f"超大跳过 {counters['too_large']:,}")
    lines = ["- " + "，".join(parts)]
    tail = f"速度 {t.human(job.get('speed') or 0)}/s"
    if job.get("eta"):
        tail += f"，约剩 {_fmt_eta(job['eta'])}"
    lines.append("- " + tail)
    return lines


def build_hourly(now: datetime, stats: dict, job: dict | None,
                 window_start: datetime | None = None) -> tuple[str, str]:
    """小时通知：总体进度 + 本间隔内新增 + 当前任务。"""
    window_start = window_start or (now - timedelta(hours=1))
    title = f"下载进度 {now:%m-%d %H:%M}"
    total = stats["total"]
    recent = stats["recent"]
    lines = [f"### {title}", "", "**总体**", f"- 内容 {_fmt_volume(total)}"]
    kind_text = _kind_line(total["kinds"])
    if kind_text:
        lines.append(f"- {kind_text}")
    lines += ["", f"**最近新增（{window_start:%m-%d %H:%M}–{now:%H:%M}）**",
              f"- 新增 {_fmt_volume(recent)}"]
    recent_kinds = _kind_line(recent["kinds"])
    if recent_kinds:
        lines.append(f"- {recent_kinds}")
    lines += ["", "**当前任务**"] + _job_lines(job)
    return title, "\n".join(lines)


# --------------------------------------------------------------------------- #
# 任务完成通知（每个下载任务结束时单独发一条）
# --------------------------------------------------------------------------- #
def job_counts(summary: dict) -> dict:
    """把任务 summary 折成「总计 / 跳过 / 判重跳过 / 下载后 hash 判重 / 黑名单 / 有效」。

    口径：summary 的 skipped 已不含黑名单；判重是 skipped 的子集，拆成
    dedup_pre（下载前命中：已有记录/克隆/归档）与 dedup_post（下载完算 sha
    才发现重复）两段；plain_skip 是剩下的普通跳过。有效 = 总计 - 跳过 - 黑名单。
    """
    total = int(summary.get("files") or summary.get("total") or 0)
    skipped = int(summary.get("skipped") or 0)
    dedup_pre = int(summary.get("dedup_pre") or 0)
    dedup_post = int(summary.get("dedup_post") or 0)
    if not (dedup_pre or dedup_post):  # 旧记录只有合并口径，整体算下载前命中
        dedup_pre = min(int(summary.get("deduped") or 0), skipped)
    dedup_pre = min(dedup_pre, skipped)
    dedup_post = min(dedup_post, max(0, skipped - dedup_pre))
    blacklisted = int(summary.get("blacklisted") or 0)
    plain_skip = max(0, skipped - dedup_pre - dedup_post)
    return {
        "total": total,
        "skipped": plain_skip,
        "dedup_pre": dedup_pre,
        "dedup_post": dedup_post,
        "deduped": dedup_pre + dedup_post,
        "blacklisted": blacklisted,
        "effective": max(0, total - skipped - blacklisted),
    }


def build_job_done(now: datetime, summary: dict, *, library_name: str | None = None,
                   task_name: str | None = None,
                   started_at: str | None = None,
                   error: str | None = None) -> tuple[str, str]:
    """把任务 summary 事件打成一条完成通知（error 非空时标题为「任务失败」）。"""
    by_user = bool(summary.get("by_user"))
    head_word = "失败" if error else ("已结束" if by_user else "完成")
    title = f"任务{head_word} {now:%m-%d %H:%M}"
    lines = [f"### {title}"]
    head = []
    if library_name:
        head.append(f"- 媒体库 {library_name}")
    if task_name:
        head.append(f"- 任务 {task_name}")
    start = _parse_iso(started_at) if started_at else None
    if start is not None:
        head.append(f"- 耗时 {_fmt_eta((now - start).total_seconds())}")
    if head:
        lines += ["", "**任务**"] + head
    if error:
        lines += ["", "**错误**", f"- {error}"]

    c = job_counts(summary)
    lines += ["", "**统计**",
              f"- 总计 {c['total']:,} 个，跳过 {c['skipped']:,} 个，"
              f"判重跳过 {c['dedup_pre']:,} 个，"
              f"下载后 hash 判重 {c['dedup_post']:,} 个，"
              f"黑名单 {c['blacklisted']:,} 个",
              f"- 有效 {c['effective']:,} 个"]

    parts = [f"下载 {int(summary.get('downloaded', 0)):,}",
             f"失败 {int(summary.get('failed', 0)):,}"]
    if summary.get("too_large"):
        parts.append(f"超大跳过 {int(summary['too_large']):,}")
    if summary.get("cancelled"):
        parts.append(f"取消 {int(summary['cancelled']):,}")
    if summary.get("unfinished"):
        parts.append(f"未处理 {int(summary['unfinished']):,}")
    lines += ["", "**明细**", "- " + " · ".join(parts)]

    tail = [f"入库 {int(summary.get('indexed', 0)):,}",
            f"无标签 {int(summary.get('untagged', 0)):,}"]
    if summary.get("retry_rounds"):
        tail.append(f"重试 {summary['retry_rounds']} 轮补回 "
                    f"{int(summary.get('recovered', 0)):,}")
    lines.append("- " + " · ".join(tail))
    return title, "\n".join(lines)


# --------------------------------------------------------------------------- #
# 采集对账通知（每个窗口一条：命中 / 重复）
# --------------------------------------------------------------------------- #
def build_reconcile(now: datetime, rows: list[dict]) -> tuple[str, str]:
    """rows 每项：{label, hits, duplicates, failed, missed}（已按窗口顺序排好）。"""
    title = f"采集对账 {now:%m-%d %H:%M}"
    hits = sum(int(r.get("hits") or 0) for r in rows)
    dups = sum(int(r.get("duplicates") or 0) for r in rows)
    lines = [f"### {title}", "", f"- 命中 {hits:,} 个，重复 {dups:,} 个"]
    if len(rows) > 1:
        lines += ["", "**分窗口**"]
        for r in rows:
            detail = (f"{r.get('label') or '?'}：命中 {int(r.get('hits') or 0):,}，"
                      f"重复 {int(r.get('duplicates') or 0):,}")
            extra = []
            if r.get("failed"):
                extra.append(f"转发失败 {int(r['failed']):,}")
            if r.get("missed"):
                extra.append(f"错过 {int(r['missed']):,}")
            if extra:
                detail += "，" + "，".join(extra)
            lines.append(f"- {detail}")
    else:
        r = rows[0]
        extra = []
        if r.get("failed"):
            extra.append(f"转发失败 {int(r['failed']):,}")
        if r.get("missed"):
            extra.append(f"错过 {int(r['missed']):,}")
        if extra:
            lines.append(f"- {r.get('label') or '?'} 窗口：" + "，".join(extra))
    return title, "\n".join(lines)


def job_done_enabled(cfg: dict) -> bool:
    return bool(cfg.get("enabled") and cfg.get("on_job_done") and cfg.get("webhook_url"))


def reconcile_enabled(cfg: dict) -> bool:
    return bool(cfg.get("enabled") and cfg.get("on_reconcile") and cfg.get("webhook_url"))


def startup_enabled(cfg: dict) -> bool:
    return bool(cfg.get("enabled") and cfg.get("on_startup") and cfg.get("webhook_url"))


# --------------------------------------------------------------------------- #
# 启动通知（服务启动就绪时发一条）
# --------------------------------------------------------------------------- #
HEALTH_LABELS = {"ok": "正常", "warn": "注意", "fail": "异常"}


def _health_item(c: dict) -> str:
    """单条自检的文案；采集账号类直接连写（采集账号 @abc不是群管理员）。"""
    name = str(c.get("name") or "")
    detail = str(c.get("detail") or "")
    if not detail:
        return name
    if name.startswith("采集账号"):
        return f"{name}{detail}"
    return f"{name} —— {detail}"


def _health_lines(health: dict) -> list[str]:
    """把健康自检结果折成通知里的几行；异常项排在前面，通过的只列名字。"""
    checks = list(health.get("checks") or [])
    status = health.get("status") or "ok"
    parts = []
    for s in ("fail", "warn", "ok"):
        n = sum(1 for c in checks if c.get("status") == s)
        if n:
            parts.append(f"{n} 项{HEALTH_LABELS[s]}")
    head = f"- 总体 {HEALTH_LABELS.get(status, status)}"
    if parts:
        head += f"（{'，'.join(parts)}）"
    lines = [head]
    for c in checks:
        if c.get("status") == "ok":
            continue
        lines.append(f"- {HEALTH_LABELS.get(c.get('status'), '?')}："
                     f"{_health_item(c)}")
    good = [str(c.get("name")) for c in checks if c.get("status") == "ok"]
    if good:
        lines.append("- 通过 " + "、".join(good))
    return lines


def build_startup(now: datetime, *, url: str | None = None,
                  library_name: str | None = None,
                  library_path: str | None = None,
                  watch_state: str | None = None,
                  host_name: str | None = None,
                  resume: dict | None = None,
                  blacklist: dict | None = None,
                  health: dict | None = None,
                  cfg: dict | None = None) -> tuple[str, str]:
    """启动通知：机器名 + 访问地址 + 目标媒体库 + 采集监听 + 健康自检 +
    待继续任务 + 可转重试黑名单。"""
    title = f"服务已启动 {now:%m-%d %H:%M}"
    lines = [f"### {title}", ""]
    if host_name:
        lines.append(f"- 机器 {host_name}")
    if url:
        lines.append(f"- 访问地址 {url}")
    if library_name:
        lib = f"- 媒体库 {library_name}"
        if library_path:
            lib += f"（{library_path}）"
        lines.append(lib)
    if watch_state:
        lines.append(f"- 采集监听 {watch_state}")
    if health is not None:
        lines += ["", "**启动自检**"] + _health_lines(health)
    if resume is not None:
        tasks_n = int(resume.get("resume_tasks") or 0)
        pending = int(resume.get("pending_files") or 0)
        if tasks_n or pending:
            lines.append(f"- 待继续 {tasks_n:,} 个任务，待下载 {pending:,} 个文件")
        else:
            lines.append("- 待继续：无（没有暂停/中断的任务）")
    if blacklist is not None:
        files_n = int(blacklist.get("files") or 0)
        tasks_n = int(blacklist.get("tasks") or 0)
        if files_n:
            lines.append(f"- 可黑名单转重试 {files_n:,} 个文件"
                         f"（来自 {tasks_n:,} 条任务）")
        else:
            lines.append("- 可黑名单转重试：无")
    if cfg:
        lines += ["", "**通知设置**",
                  f"- 小时进度 每 {cfg.get('hourly_interval_h')} 小时"
                  f"{'（有任务/新增才发）' if cfg.get('hourly_only_when_active') else ''}",
                  f"- 静默 {cfg.get('quiet_start')}–{cfg.get('quiet_end')}",
                  f"- 任务完成通知：{'开启' if cfg.get('on_job_done') else '关闭'}；"
                  f"采集对账通知：{'开启' if cfg.get('on_reconcile') else '关闭'}"]
    return title, "\n".join(lines)


def send_startup_async(cfg: dict, **kwargs) -> bool:
    """启动通知：服务启动就绪即发，但静默时段内不发（静默优先级最高）。"""
    if not startup_enabled(cfg):
        return False
    if in_quiet_hours(cfg, datetime.now()):
        logger.info("静默时段，跳过启动通知")
        return False
    return _send_async("notify-startup", cfg,
                       lambda: build_startup(datetime.now(), cfg=cfg, **kwargs))


def build_health_recheck(now: datetime, health: dict,
                         delay_min: int = 5, round_no: int = 1) -> tuple[str, str]:
    """启动自检异常后的复检通知：每轮一条，异常项单独列出，通过时标题改为「已恢复」。"""
    status = (health or {}).get("status") or "ok"
    passed = status != "fail"
    head = "启动自检复检通过" if passed else "启动自检复检仍异常"
    title = f"{head} {now:%m-%d %H:%M}"
    lines = [f"### {title}", "",
             f"- 第 {round_no} 轮复检（首次自检异常，每 {delay_min} 分钟复检一次）",
             "- 状态：已恢复正常，复检结束" if passed else
             f"- 状态：仍异常，{delay_min} 分钟后继续复检",
             "", "**复检结果**"]
    lines += _health_lines(health)
    return title, "\n".join(lines)


def send_health_recheck_async(cfg: dict, health: dict,
                             delay_min: int = 5, round_no: int = 1) -> bool:
    """自检复检通知：静默时段内不发（与其它通知口径一致）。"""
    if not startup_enabled(cfg):
        return False
    if in_quiet_hours(cfg, datetime.now()):
        logger.info("静默时段，跳过自检复检通知")
        return False
    return _send_async("notify-health-recheck", cfg, lambda: build_health_recheck(
        datetime.now(), health, delay_min, round_no))


def _bot_of(cfg: dict) -> DingTalkBot:
    return DingTalkBot(cfg["webhook_url"], cfg.get("secret") or "",
                       at_mobiles=cfg.get("at_mobiles"), at_all=cfg.get("at_all"))


def _send_async(name: str, cfg: dict, builder) -> bool:
    """后台线程发一条通知（不阻塞调用方）；builder 返回 (title, text)。"""
    def worker() -> None:
        try:
            title, text = builder()
            _bot_of(cfg).send_markdown(title, text)
        except Exception as exc:  # 通知失败绝不影响主流程
            logger.warning("%s 发送异常：%s", name, exc)

    threading.Thread(target=worker, daemon=True, name=name).start()
    return True


def send_job_done_async(cfg: dict, summary: dict, *,
                        library_name: str | None = None,
                        task_name: str | None = None,
                        started_at: str | None = None,
                        error: str | None = None) -> bool:
    """任务完成通知：静默时段内不发。"""
    if not job_done_enabled(cfg):
        return False
    if in_quiet_hours(cfg, datetime.now()):
        logger.info("静默时段，跳过任务完成通知")
        return False
    return _send_async("notify-job-done", cfg, lambda: build_job_done(
        datetime.now(), summary, library_name=library_name,
        task_name=task_name, started_at=started_at, error=error))


def send_reconcile_async(cfg: dict, rows: list[dict], prepare=None) -> bool:
    """采集对账通知：静默时段内不发。prepare(rows) 在后台线程里补算重复数。"""
    if not reconcile_enabled(cfg) or not rows:
        return False
    if in_quiet_hours(cfg, datetime.now()):
        logger.info("静默时段，跳过采集对账通知")
        return False

    def build():
        if prepare is not None:
            prepare(rows)
        return build_reconcile(datetime.now(), rows)

    return _send_async("notify-reconcile", cfg, build)


# --------------------------------------------------------------------------- #
# 定时调度
# --------------------------------------------------------------------------- #
class NotifyScheduler:
    """常驻线程：按间隔发小时进度通知，已发记录落盘防重启重复。"""

    TICK_SECONDS = 20

    def __init__(self, cfg: dict, *, job_provider=None,
                 clock=datetime.now, bot: DingTalkBot | None = None,
                 state_path: Path | str | None = None) -> None:
        self.cfg = cfg
        self.job_provider = job_provider or (lambda: None)
        self.clock = clock
        self.bot = bot or _bot_of(cfg)
        self.state_path = Path(state_path or cfg.get("state_path")
                               or (t.BASE_DIR / "downloads" / "notify_state.json"))
        self._sent = self._load_state()
        self._fails: dict[str, int] = {}
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.last_error: str | None = None

    # -- 状态文件 -------------------------------------------------------- #
    def _load_state(self) -> set[str]:
        try:
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
            return set(data.get("sent") or [])
        except (OSError, ValueError):
            return set()

    def _save_state(self) -> None:
        keys = sorted(self._sent)[-200:]
        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.state_path.with_name(self.state_path.name + ".tmp")
            tmp.write_text(json.dumps({"sent": keys}, ensure_ascii=False),
                           encoding="utf-8")
            tmp.replace(self.state_path)
        except OSError:
            pass

    # -- 调度 ------------------------------------------------------------ #
    def _sent_hours(self) -> list[datetime]:
        """已发过的整点通知时刻列表（key 形如 2026-12-15@09）。"""
        out: list[datetime] = []
        for key in self._sent:
            date_part, _, hh = key.partition("@")
            if len(hh) != 2 or not hh.isdigit():
                continue
            try:
                out.append(datetime.fromisoformat(date_part).replace(hour=int(hh)))
            except ValueError:
                continue
        return out

    def _due_key(self, now: datetime) -> str | None:
        """距上一个整点不足 slack 分钟且不在静默时段时，返回本整点的 key。"""
        cfg = self.cfg
        if in_quiet_hours(cfg, now):
            return None
        if now.minute >= int(cfg.get("slack_min") or 5):
            return None
        key = f"{now.date()}@{now.hour:02d}"
        if key in self._sent:
            return None
        history = self._sent_hours()
        if history:
            last = max(history)
            if now - last < timedelta(hours=int(cfg.get("hourly_interval_h") or 1)):
                return None
        return key

    def build(self, now: datetime, window_start: datetime,
              stats: dict | None = None) -> tuple[str, str]:
        stats = stats or content_snapshot({
            "total": (None, None),
            "recent": (window_start, now),
        })
        return build_hourly(now, stats, self.job_provider(), window_start)

    def tick(self) -> None:
        """检查一次是否该发；发送成功记入状态文件，失败在 slack 内重试。"""
        now = self.clock()
        key = self._due_key(now)
        if key is None:
            return
        # 只保留当天的重试计数，避免长期运行时 dict 无限增长
        today = str(now.date())
        self._fails = {k: v for k, v in self._fails.items() if k.startswith(today)}
        if self._fails.get(key, 0) >= 3:
            return
        window_start = now - timedelta(hours=int(self.cfg.get("hourly_interval_h") or 1))
        try:
            stats = content_snapshot({"total": (None, None),
                                      "recent": (window_start, now)})
        except Exception as exc:
            self.last_error = f"生成通知失败：{exc}"
            logger.warning(self.last_error)
            self._fails[key] = self._fails.get(key, 0) + 1
            return
        job = self.job_provider()
        active = bool(job and job.get("status") in ACTIVE_JOB_STATES)
        if self.cfg.get("hourly_only_when_active", True) and not active:
            if not stats["recent"]["files"]:
                return  # 没任务也没新增内容：不打扰（不计已发，下个整点再看）
        try:
            title, text = build_hourly(now, stats, job, window_start)
        except Exception as exc:
            self.last_error = f"生成通知失败：{exc}"
            logger.warning(self.last_error)
            self._fails[key] = self._fails.get(key, 0) + 1
            return
        if self.bot.send_markdown(title, text):
            self._sent.add(key)
            self._save_state()
            self.last_error = None
        else:
            self.last_error = f"钉钉发送失败：{title}"
            self._fails[key] = self._fails.get(key, 0) + 1

    # -- 线程 ------------------------------------------------------------ #
    def start(self) -> None:
        if self._thread is not None:
            return
        self._stop.clear()

        def loop() -> None:
            while not self._stop.wait(self.TICK_SECONDS):
                try:
                    self.tick()
                except Exception as exc:  # 调度线程不能因单次失败退出
                    self.last_error = f"通知调度异常：{exc}"
                    logger.warning(self.last_error)

        self._thread = threading.Thread(target=loop, daemon=True,
                                        name="notify-scheduler")
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None


# --------------------------------------------------------------------------- #
# 页面配置读写
# --------------------------------------------------------------------------- #
def status_payload(cfg: dict | None = None, *, running: bool = False,
                   last_error: str | None = None) -> dict:
    """给配置页用的只读视图：secret 不回传明文，只告诉页面是否已设置。"""
    cfg = cfg or normalize_config(t.load_config().get("notify"))
    return {
        "config": {
            "enabled": bool(cfg.get("enabled")),
            "webhook_url": cfg.get("webhook_url") or "",
            "secret_set": bool(cfg.get("secret")),
            "at_mobiles": list(cfg.get("at_mobiles") or []),
            "at_all": bool(cfg.get("at_all")),
            "quiet_start": cfg.get("quiet_start"),
            "quiet_end": cfg.get("quiet_end"),
            "hourly_interval_h": cfg.get("hourly_interval_h"),
            "hourly_only_when_active": bool(cfg.get("hourly_only_when_active")),
            "slack_min": cfg.get("slack_min"),
            "on_job_done": bool(cfg.get("on_job_done")),
            "on_reconcile": bool(cfg.get("on_reconcile")),
            "on_startup": bool(cfg.get("on_startup")),
        },
        "running": bool(running),
        "last_error": last_error,
        "next": _next_hint(cfg, datetime.now()),
    }


def _next_hint(cfg: dict, now: datetime) -> str:
    """粗略提示下一次小时通知的时间，配置页展示用。"""
    if not (cfg.get("enabled") and cfg.get("webhook_url")):
        return "未启用"
    interval = int(cfg.get("hourly_interval_h") or 1)
    at = (now + timedelta(minutes=1)).replace(minute=0, second=0, microsecond=0)
    at += timedelta(hours=interval)
    for _ in range(48):
        if not in_quiet_hours(cfg, at):
            break
        at += timedelta(hours=interval)
    note = "（静默时段内不打扰）" if in_quiet_hours(cfg, now) else ""
    return f"{at:%m-%d %H:%M} 小时进度{note}"


def merge_config_patch(body: dict, current: dict | None = None) -> dict:
    """把页面提交的字段合并进现有 notify 配置；secret 留空表示保持不变。

    返回 normalize 后的完整配置。webhook/密钥等非法值这里不做阻断（与
    normalize_config 的容错一致），只有字段类型明显不对时才回退默认。
    """
    section = dict(current or t.load_config().get("notify") or {})
    if "enabled" in body:
        section["enabled"] = bool(body["enabled"])
    if "webhook_url" in body:
        section["webhook_url"] = str(body.get("webhook_url") or "").strip()
    if body.get("secret"):  # 留空 = 不改动已保存的密钥
        section["secret"] = str(body["secret"]).strip()
    if "clear_secret" in body and body["clear_secret"]:
        section["secret"] = ""
    if "at_mobiles" in body:
        raw = body.get("at_mobiles")
        if isinstance(raw, str):
            raw = [x.strip() for x in raw.replace("，", ",").split(",") if x.strip()]
        section["at_mobiles"] = [str(x) for x in raw] if isinstance(raw, list) else []
    if "at_all" in body:
        section["at_all"] = bool(body["at_all"])
    for key in ("quiet_start", "quiet_end"):
        if key in body:
            section[key] = body[key]
    for key in ("hourly_interval_h", "slack_min"):
        if key in body:
            section[key] = body[key]
    for key in ("on_job_done", "on_reconcile", "on_startup", "hourly_only_when_active"):
        if key in body:
            section[key] = bool(body[key])
    return normalize_config(section)


def send_test(cfg: dict) -> bool:
    """配置页「发送测试消息」：用当前提交的配置真发一条（静默时段内不发）。"""
    if in_quiet_hours(cfg, datetime.now()):
        logger.info("静默时段，跳过测试消息")
        return False
    bot = _bot_of(cfg)
    now = datetime.now()
    title = f"钉钉通知测试 {now:%m-%d %H:%M}"
    text = "\n".join([
        f"### {title}", "",
        "- 通知配置已生效，能收到这条说明 Webhook（及加签密钥）可用。",
        f"- 静默时段 {cfg['quiet_start']}–{cfg['quiet_end']} 优先级最高，期间任何通知（含测试消息与启动通知）都不发送。",
        f"- 小时进度：每 {cfg['hourly_interval_h']} 小时"
        f"{'，仅有任务/新增时发' if cfg.get('hourly_only_when_active') else ''}。",
        f"- 任务完成通知：{'开启' if cfg.get('on_job_done') else '关闭'}；"
        f"采集对账通知：{'开启' if cfg.get('on_reconcile') else '关闭'}",
        f"- 启动通知：{'开启' if cfg.get('on_startup') else '关闭'}（启动即发，静默时段内同样不发）",
    ])
    return bot.send_markdown(title, text)


# --------------------------------------------------------------------------- #
# 命令行
# --------------------------------------------------------------------------- #
def main() -> None:
    parser = argparse.ArgumentParser(description="钉钉下载/采集通知（手动验证用）")
    parser.add_argument("--send", action="store_true", help="真实发送（默认只打印）")
    parser.add_argument("--dry-run", action="store_true",
                        help="只打印不发送（默认行为，保留此参数便于脚本显式声明）")
    parser.add_argument("--webhook-url", default="", help="覆盖配置里的 Webhook")
    parser.add_argument("--secret", default="", help="覆盖配置里的加签密钥")
    args = parser.parse_args()

    cfg = normalize_config(t.load_config().get("notify"))
    if args.webhook_url:
        cfg["webhook_url"] = args.webhook_url
    if args.secret:
        cfg["secret"] = args.secret

    scheduler = NotifyScheduler(cfg)
    now = datetime.now()
    window_start = now - timedelta(hours=int(cfg.get("hourly_interval_h") or 1))
    title, text = scheduler.build(now, window_start)
    print(f"----- {title} -----")
    print(text)
    print("----- END -----")
    if in_quiet_hours(cfg, now):
        print("提示：当前处于静默时段，调度线程不会真发这条。", file=sys.stderr)
    if not args.send:
        return
    if not cfg["webhook_url"]:
        print("ERROR: 未配置 webhook_url", file=sys.stderr)
        sys.exit(2)
    sys.exit(0 if scheduler.bot.send_markdown(title, text) else 1)


if __name__ == "__main__":
    main()
