#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""钉钉通知：白天每小时下载进度，早上总结夜间下载 + 采集窗口情况，
以及每个下载任务结束时的一条「任务完成」通知。

挂在 server.py 的常驻线程里跑（与采集监听、增量扫描同进程），配置在 config.json
的 notify 段；晚上按 hourly_to 之后到次日 hourly_from 之前不发小时通知。
配置可在「通知」页面（/notify.html）里改，保存后热重启调度线程。

统计口径：
- 下载进度按「内容」去重：files 表按 sha256 聚合，同一内容多条消息只算一次；
- 时段按本地时区，取每个 sha256 最早入库时间（indexed_at）判断落在哪个窗口；
- 采集情况来自 watch 台账（downloads/watch.sqlite），每个窗口取
  [窗口起点, 窗口起点 + reconcile_delay_min]，与对账口径一致。

手动验证：
    python notify.py --hourly --dry-run     # 只打印小时通知
    python notify.py --morning --dry-run    # 只打印早间总结
    python notify.py --hourly --send        # 真发一条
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
import watch as watch_mod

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
    "hourly_from": 8,      # 每小时通知的起止整点（含），其余时段不打扰
    "hourly_to": 21,
    "morning_hour": 7,     # 早上总结的整点
    "slack_min": 5,        # 整点后多少分钟内仍补发（服务重启/短抖动）
    "on_job_done": True,   # 每个下载任务结束时另发一条通知
    "state_path": "",      # 已发记录，缺省 downloads/notify_state.json
}

KIND_ORDER = ("video", "photo", "animation", "document", "audio", "voice",
              "sticker", "text")
KIND_LABELS = {"video": "视频", "photo": "图片", "animation": "动图",
               "document": "文档", "audio": "音频", "voice": "语音",
               "sticker": "贴纸", "text": "文本"}

WATCH_LEDGER_PATH = t.BASE_DIR / "downloads" / "watch.sqlite"


def normalize_config(raw: dict | None) -> dict:
    """补全 notify 配置并做上下限钳制；非法值静默回退默认，不阻断服务启动。"""
    cfg = dict(DEFAULTS)
    cfg.update(raw or {})
    cfg["webhook_url"] = str(cfg.get("webhook_url") or "").strip()
    cfg["secret"] = str(cfg.get("secret") or "").strip()
    mobiles = cfg.get("at_mobiles") or []
    cfg["at_mobiles"] = [str(x) for x in mobiles] if isinstance(mobiles, list) else []
    cfg["at_all"] = bool(cfg.get("at_all"))
    for key in ("hourly_from", "hourly_to", "morning_hour"):
        try:
            cfg[key] = min(max(int(cfg.get(key)), 0), 23)
        except (TypeError, ValueError):
            cfg[key] = DEFAULTS[key]
    try:
        cfg["slack_min"] = min(max(int(cfg.get("slack_min")), 1), 30)
    except (TypeError, ValueError):
        cfg["slack_min"] = DEFAULTS["slack_min"]
    cfg["enabled"] = bool(cfg.get("enabled"))
    cfg["on_job_done"] = bool(cfg.get("on_job_done", True))
    cfg["state_path"] = str(cfg.get("state_path") or "").strip()
    if cfg["hourly_from"] > cfg["hourly_to"]:
        cfg["hourly_from"], cfg["hourly_to"] = cfg["hourly_to"], cfg["hourly_from"]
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


def build_hourly(now: datetime, stats: dict, job: dict | None) -> tuple[str, str]:
    """小时通知：总体进度 + 最近一小时新增 + 当前任务。"""
    title = f"下载进度 {now:%m-%d %H:%M}"
    total = stats["total"]
    recent = stats["recent"]
    hour_start = now - timedelta(hours=1)
    lines = [f"### {title}", "", "**总体**", f"- 内容 {_fmt_volume(total)}"]
    kind_text = _kind_line(total["kinds"])
    if kind_text:
        lines.append(f"- {kind_text}")
    lines += ["", f"**最近一小时（{hour_start:%H:%M}–{now:%H:%M}）**",
              f"- 新增 {_fmt_volume(recent)}"]
    recent_kinds = _kind_line(recent["kinds"])
    if recent_kinds:
        lines.append(f"- {recent_kinds}")
    lines += ["", "**当前任务**"] + _job_lines(job)
    return title, "\n".join(lines)


def _night_windows(now: datetime, watch_cfg: dict) -> list[tuple[str, datetime, datetime]]:
    """取过去 12 小时内已发生的采集窗口（早 7 点时正是 19:30/21:00/23:00/00:00/01:00）。"""
    delay = int(watch_cfg.get("reconcile_delay_min") or 30)
    out: list[tuple[str, datetime, datetime]] = []
    for label in watch_cfg.get("windows") or []:
        try:
            hh, mm = (int(x) for x in str(label).split(":"))
        except (TypeError, ValueError):
            continue
        start = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if start > now:
            start -= timedelta(days=1)
        if now - start > timedelta(hours=12):
            continue
        out.append((str(label), start, start + timedelta(minutes=delay)))
    return sorted(out, key=lambda item: item[1])


def collect_watch_stats(windows: list[tuple[str, datetime, datetime]]) -> list[dict] | None:
    """逐窗口统计采集情况；台账不存在返回 None（采集未启用）。"""
    if not WATCH_LEDGER_PATH.exists():
        return None
    ledger = watch_mod.WatchLedger(WATCH_LEDGER_PATH)
    try:
        out = []
        for label, start, end in windows:
            out.append({"label": label, "start": start,
                        "stats": ledger.window_stats(start, end)})
        return out
    except sqlite3.DatabaseError:
        return None
    finally:
        ledger.close()


def build_morning(now: datetime, stats: dict, job: dict | None, *,
                  night_start: datetime, night_end: datetime,
                  watch_cfg: dict) -> tuple[str, str]:
    """早间总结：总体 + 夜间下载 + 采集窗口汇总。"""
    total = stats["total"]
    night = stats["night"]
    title = f"夜间总结 {now:%m-%d %H:%M}"
    lines = [f"### {title}", "", "**总体**", f"- 内容 {_fmt_volume(total)}"]
    kind_text = _kind_line(total["kinds"])
    if kind_text:
        lines.append(f"- {kind_text}")
    lines += ["", f"**夜间下载（{night_start:%m-%d %H:%M} → {night_end:%m-%d %H:%M}）**",
              f"- 新增 {_fmt_volume(night)}"]
    night_kinds = _kind_line(night["kinds"])
    if night_kinds:
        lines.append(f"- {night_kinds}")
    lines += ["", "**当前任务**"] + _job_lines(job)

    windows = _night_windows(now, watch_cfg)
    if windows:
        lines += ["", f"**采集（{windows[0][1]:%m-%d %H:%M} → "
                      f"{windows[-1][2]:%m-%d %H:%M}）**"]
        collected = collect_watch_stats(windows)
        if collected is None:
            lines.append("- 台账不存在（采集未启用或尚未产生记录）")
        else:
            agg = {"hits": 0, "forwarded": 0, "failed": 0, "missed": 0}
            for row in collected:
                st = row["stats"]
                agg["hits"] += st["hits"]
                agg["forwarded"] += st["forwarded"]
                agg["failed"] += st["failed"]
                agg["missed"] += st["missed"]
                detail = f"命中 {st['hits']}，转发 {st['forwarded']}"
                if st["failed"]:
                    detail += f"，失败 {st['failed']}"
                if st["missed"]:
                    detail += f"，错过 {st['missed']}"
                lines.append(f"- {row['label']}：{detail}")
            summary = (f"- 合计 命中 {agg['hits']}，转发 {agg['forwarded']}，"
                       f"失败 {agg['failed']}，错过 {agg['missed']}")
            lines += ["", summary]
    return title, "\n".join(lines)


# --------------------------------------------------------------------------- #
# 任务完成通知（下载任务结束时单独发一条）
# --------------------------------------------------------------------------- #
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

    parts = [f"下载 {summary.get('downloaded', 0):,}",
             f"跳过 {summary.get('skipped', 0):,}"]
    if summary.get("blacklisted"):
        parts.append(f"拉黑 {summary['blacklisted']:,}")
    parts.append(f"失败 {summary.get('failed', 0):,}")
    if summary.get("too_large"):
        parts.append(f"超大跳过 {summary['too_large']:,}")
    if summary.get("cancelled"):
        parts.append(f"取消 {summary['cancelled']:,}")
    lines += ["", "**结果**", "- " + " · ".join(parts)]

    tail = [f"入库 {summary.get('indexed', 0):,}",
            f"无标签 {summary.get('untagged', 0):,}"]
    if summary.get("retry_rounds"):
        tail.append(f"重试 {summary['retry_rounds']} 轮补回 {summary.get('recovered', 0):,}")
    if summary.get("unfinished"):
        tail.append(f"未处理 {summary['unfinished']:,}")
    lines.append("- " + " · ".join(tail))
    return title, "\n".join(lines)


def job_done_enabled(cfg: dict) -> bool:
    return bool(cfg.get("enabled") and cfg.get("on_job_done")
                and cfg.get("webhook_url"))


def send_job_done_async(cfg: dict, summary: dict, *,
                        library_name: str | None = None,
                        task_name: str | None = None,
                        started_at: str | None = None,
                        error: str | None = None) -> bool:
    """后台线程发任务完成通知（不阻塞下载收尾）；未启用时直接返回 False。"""
    if not job_done_enabled(cfg):
        return False
    bot = DingTalkBot(cfg["webhook_url"], cfg.get("secret") or "",
                      at_mobiles=cfg.get("at_mobiles"), at_all=cfg.get("at_all"))

    def worker() -> None:
        try:
            title, text = build_job_done(
                datetime.now(), summary, library_name=library_name,
                task_name=task_name, started_at=started_at, error=error)
            bot.send_markdown(title, text)
        except Exception as exc:  # 通知失败绝不影响下载线程
            logger.warning("任务完成通知发送异常：%s", exc)

    threading.Thread(target=worker, daemon=True, name="notify-job-done").start()
    return True


# --------------------------------------------------------------------------- #
# 定时调度
# --------------------------------------------------------------------------- #
class NotifyScheduler:
    """常驻线程：整点检查是否该发小时通知 / 早间总结，已发记录落盘防重启重复。"""

    TICK_SECONDS = 20

    def __init__(self, cfg: dict, *, job_provider=None, watch_cfg_provider=None,
                 clock=datetime.now, bot: DingTalkBot | None = None,
                 state_path: Path | str | None = None) -> None:
        self.cfg = cfg
        self.job_provider = job_provider or (lambda: None)
        self.watch_cfg_provider = watch_cfg_provider or (
            lambda: watch_mod.normalize_config(t.load_config().get("watch")))
        self.clock = clock
        self.bot = bot or DingTalkBot(
            cfg["webhook_url"], cfg["secret"],
            at_mobiles=cfg.get("at_mobiles"), at_all=cfg.get("at_all"))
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
    def _due_key(self, now: datetime) -> tuple[str, str] | None:
        cfg = self.cfg
        slack = int(cfg.get("slack_min") or 5)
        if now.minute >= slack:
            return None
        if now.hour == int(cfg["morning_hour"]):
            return "morning", f"{now.date()}@morning"
        if int(cfg["hourly_from"]) <= now.hour <= int(cfg["hourly_to"]):
            return "hourly", f"{now.date()}@{now.hour:02d}"
        return None

    def build(self, kind: str, now: datetime) -> tuple[str, str]:
        job = self.job_provider()
        if kind == "morning":
            night_end = now.replace(minute=0, second=0, microsecond=0)
            if int(self.cfg["hourly_to"]) >= 23:
                night_start = night_end.replace(hour=0)  # 白天通知到 23 点，夜间从 0 点算
            else:
                night_start = (night_end - timedelta(days=1)).replace(
                    hour=int(self.cfg["hourly_to"]) + 1)
            stats = content_snapshot({
                "total": (None, None),
                "night": (night_start, night_end),
            })
            return build_morning(now, stats, job, night_start=night_start,
                                 night_end=night_end,
                                 watch_cfg=self.watch_cfg_provider())
        stats = content_snapshot({
            "total": (None, None),
            "recent": (now - timedelta(hours=1), now),
        })
        return build_hourly(now, stats, job)

    def tick(self) -> None:
        """检查一次是否该发；发送成功记入状态文件，失败在 slack 内重试。"""
        now = self.clock()
        due = self._due_key(now)
        if due is None:
            return
        kind, key = due
        if key in self._sent:
            return
        # 只保留当天的重试计数，避免长期运行时 dict 无限增长
        today = str(now.date())
        self._fails = {k: v for k, v in self._fails.items() if k.startswith(today)}
        if self._fails.get(key, 0) >= 3:
            return
        try:
            title, text = self.build(kind, now)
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
            "hourly_from": cfg.get("hourly_from"),
            "hourly_to": cfg.get("hourly_to"),
            "morning_hour": cfg.get("morning_hour"),
            "slack_min": cfg.get("slack_min"),
            "on_job_done": bool(cfg.get("on_job_done")),
        },
        "running": bool(running),
        "last_error": last_error,
        "next": _next_hint(cfg, datetime.now()),
    }


def _next_hint(cfg: dict, now: datetime) -> str:
    """粗略提示下一次定时通知的时间，配置页展示用。"""
    if not (cfg.get("enabled") and cfg.get("webhook_url")):
        return "未启用"
    candidates = []
    for hour, label in ((int(cfg["morning_hour"]), "早间总结"),):
        at = now.replace(hour=hour, minute=0, second=0, microsecond=0)
        if at <= now:
            at += timedelta(days=1)
        candidates.append((at, label))
    lo, hi = int(cfg["hourly_from"]), int(cfg["hourly_to"])
    for hour in range(lo, hi + 1):
        at = now.replace(hour=hour, minute=0, second=0, microsecond=0)
        if at <= now:
            at += timedelta(days=1)
        candidates.append((at, "小时进度"))
    at, label = min(candidates, key=lambda x: x[0])
    return f"{at:%m-%d %H:%M} {label}"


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
    for key in ("hourly_from", "hourly_to", "morning_hour", "slack_min"):
        if key in body:
            section[key] = body[key]
    if "on_job_done" in body:
        section["on_job_done"] = bool(body["on_job_done"])
    return normalize_config(section)


def send_test(cfg: dict) -> bool:
    """配置页「发送测试消息」：用当前提交的配置真发一条。"""
    bot = DingTalkBot(cfg["webhook_url"], cfg.get("secret") or "",
                      at_mobiles=cfg.get("at_mobiles"), at_all=cfg.get("at_all"))
    now = datetime.now()
    title = f"钉钉通知测试 {now:%m-%d %H:%M}"
    text = "\n".join([
        f"### {title}", "",
        "- 通知配置已生效，能收到这条说明 Webhook（及加签密钥）可用。",
        f"- 小时通知 {cfg['hourly_from']}:00–{cfg['hourly_to']}:00，"
        f"早间总结 {cfg['morning_hour']}:00。",
        f"- 任务完成通知：{'开启' if cfg.get('on_job_done') else '关闭'}",
    ])
    return bot.send_markdown(title, text)


# --------------------------------------------------------------------------- #
# 命令行
# --------------------------------------------------------------------------- #
def main() -> None:
    parser = argparse.ArgumentParser(description="钉钉下载/采集通知（手动验证用）")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--hourly", action="store_true", help="生成小时通知（默认）")
    group.add_argument("--morning", action="store_true", help="生成早间总结")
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
    kind = "morning" if args.morning else "hourly"
    now = datetime.now()
    title, text = scheduler.build(kind, now)
    print(f"----- {title} -----")
    print(text)
    print("----- END -----")
    if not args.send:
        return
    if not cfg["webhook_url"]:
        print("ERROR: 未配置 webhook_url", file=sys.stderr)
        sys.exit(2)
    sys.exit(0 if scheduler.bot.send_markdown(title, text) else 1)


if __name__ == "__main__":
    main()
