"""watch.py 离线单测：注入假 update / 假 engine，不连网、不开 TDLib。

    python -m unittest tests.test_watch -v
"""

import asyncio
import sys
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import tg_saver as t
import watch as w
from td_engine import TdError, TdFloodWait, sender_user_id

CHAT = -1001234567890
ADMIN = 100123456
OTHER = 100987654


# --------------------------------------------------------------------------- #
# 测试替身
# --------------------------------------------------------------------------- #
class FakeClock:
    """可控时钟：毫秒单调递增，wall 也一起推进。"""

    def __init__(self, start_ms=0.0, wall=None):
        self.ms = float(start_ms)
        self.wall = wall or datetime(2026, 12, 8, 19, 29, 0)

    def ms_fn(self):
        return self.ms

    def wall_fn(self):
        return self.wall

    def advance(self, ms):
        self.ms += ms
        self.wall += timedelta(milliseconds=ms)


class FakeEngine:
    """记录所有 request；可配置 getChat 结果与 forwardMessages 行为。"""

    def __init__(self, *, chat_type="chatTypeSupergroup", get_chat_error=None,
                 forward_error=None, forward_error_times=0, saved_chat=7):
        self.calls = []
        self.chat_type = chat_type
        self.get_chat_error = get_chat_error
        self.forward_error = forward_error
        self.forward_error_times = forward_error_times
        self.saved_chat = saved_chat
        self.forward_calls = []
        self.subs = {}
        self._seq = 0
        self._next_msg_id = 90000

    async def request(self, obj, timeout=60.0):
        self.calls.append(obj)
        ttype = obj.get("@type")
        if ttype == "getChat":
            if self.get_chat_error:
                raise self.get_chat_error
            return {"id": obj["chat_id"], "type": {"@type": self.chat_type}}
        if ttype == "forwardMessages":
            self.forward_calls.append(obj)
            if self.forward_error_times > 0:
                self.forward_error_times -= 1
                raise self.forward_error
            out = []
            for _ in obj["message_ids"]:
                self._next_msg_id += 1
                out.append({"id": self._next_msg_id})
            return {"messages": out}
        return {}

    async def saved_chat_id(self):
        return self.saved_chat

    def subscribe_updates(self, types, loop, callback):
        self._seq += 1
        self.subs[self._seq] = (tuple(types), callback)
        return self._seq

    def unsubscribe_updates(self, token):
        self.subs.pop(token, None)


def make_msg(msg_id, *, chat=CHAT, sender=ADMIN, album=0, size=100_000_000,
             content=None, file_id=None):
    """构造一条 TDLib 形状的消息 JSON。"""
    if content is None:
        content = {
            "@type": "messageVideo",
            "video": {"video": {"id": file_id or msg_id * 10, "size": size,
                                "expected_size": size},
                      "duration": 30},
        }
    m = {
        "id": msg_id,
        "chat_id": chat,
        "date": 1796700000,
        "content": content,
        "media_album_id": album,
    }
    if sender is not None:
        m["sender_id"] = {"@type": "messageSenderUser", "user_id": sender}
    return m


def base_cfg(**over):
    cfg = w.normalize_config({
        "enabled": True,
        "target_chat_id": CHAT,
        "sender_allow": [ADMIN],
        "dry_run": False,
        "album_strategy": "slide",
        "album_window_ms": 2000,
        "album_hard_cap_ms": 10000,
        "forward_gap_ms": 0,
        "max_forwards_per_minute": 1000,
        "retry_delays_s": [0, 0],
        "windows": ["19:30"],
        "reconcile_delay_min": 30,
    })
    cfg.update(over)
    return cfg


class TestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.clock = FakeClock()
        # 台账与 Watcher 共用同一可注入时钟，保证 created_at 与对账区间同源
        self.ledger = w.WatchLedger(self.dir / "watch.sqlite", clock=self.clock.wall_fn)
        self.engine = FakeEngine()

    def tearDown(self):
        try:
            self.ledger.close()
        finally:
            self.tmp.cleanup()

    def make_watcher(self, cfg=None, engine=None, ledger=None, alarms=None):
        alarms = alarms if alarms is not None else []
        cfg = cfg or base_cfg()
        clock = self.clock

        class NoSleepGate(w.ForwardGate):
            def __init__(self):
                super().__init__(gap_ms=0, max_per_min=1000,
                                 clock_ms=clock.ms_fn,
                                 sleeper=_noop_sleep)

        wr = w.Watcher(engine or self.engine, cfg, ledger or self.ledger,
                       out_dir=self.dir, clock_ms=clock.ms_fn,
                       wall_clock=clock.wall_fn, gate=NoSleepGate(),
                       on_alarm=alarms.append, log=False)
        return wr, alarms

    def run_async(self, coro):
        return asyncio.run(coro)


async def _noop_sleep(_seconds):
    return None


# --------------------------------------------------------------------------- #
# 1-3 闸门
# --------------------------------------------------------------------------- #
class GateTest(TestBase):
    def test_other_chat_ignored_no_trace_no_request(self):
        """闸门①：非目标群完全不留痕、不发请求。"""
        wr, _ = self.make_watcher()

        async def go():
            await wr.handle_new_message(-1009999, make_msg(1))
            await wr.flush()

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 0)
        self.assertEqual(self.ledger.count_hits(datetime(2000, 1, 1),
                                                datetime(2100, 1, 1)), 0)

    def test_sender_not_allowed_blocked(self):
        """闸门②：非白名单发送者被静默丢弃（不入库），无转发。"""
        wr, _ = self.make_watcher()

        async def go():
            await wr.handle_new_message(CHAT, make_msg(2, sender=OTHER))
            await wr.flush()

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 0)
        rows = self.ledger.hits_between(datetime(2000, 1, 1), datetime(2100, 1, 1))
        self.assertEqual(rows, [])

    def test_text_message_blocked_kind(self):
        """闸门③：文字/表情被静默丢弃（不入库），无转发。"""
        wr, _ = self.make_watcher()

        async def go():
            await wr.handle_new_message(CHAT, make_msg(3, content={
                "@type": "messageText", "text": {"text": "收到8条"}}))
            await wr.flush()

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 0)
        rows = self.ledger.hits_between(datetime(2000, 1, 1), datetime(2100, 1, 1))
        self.assertEqual(rows, [])


# --------------------------------------------------------------------------- #
# 4 相册整组
# --------------------------------------------------------------------------- #
class AlbumTest(TestBase):
    def test_album_batched_into_single_sorted_forward(self):
        """同一 media_album_id 的 5 条 → 一次 forwardMessages、升序 id。"""
        wr, _ = self.make_watcher()

        async def go():
            album = 7788
            for mid in (10, 12, 11, 14, 13):
                await wr.handle_new_message(CHAT, make_msg(mid, album=album))
            self.assertEqual(len(self.engine.forward_calls), 0)  # 还在攒
            self.clock.advance(2001)                              # 组尾静默满窗口
            await wr.tick()

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 1)
        self.assertEqual(self.engine.forward_calls[0]["message_ids"],
                         [10, 11, 12, 13, 14])
        rows = self.ledger.hits_between(datetime(2000, 1, 1), datetime(2100, 1, 1))
        self.assertTrue(all(r["status"] == w.STATUS_FORWARDED for r in rows))
        self.assertEqual(len(rows), 5)

    def test_non_album_forwarded_immediately(self):
        """无相册消息不等待窗口。"""
        wr, _ = self.make_watcher()

        async def go():
            await wr.handle_new_message(CHAT, make_msg(20))

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 1)

    def test_slide_hard_cap_flushes_partial_group(self):
        """slide 硬上限：3 条到达后 10s 无后续 → 强制 flush 3 条。"""
        wr, _ = self.make_watcher()

        async def go():
            for mid in (30, 31, 32):
                await wr.handle_new_message(CHAT, make_msg(mid, album=5555))
                self.clock.advance(100)
            self.clock.advance(12000)
            await wr.tick()

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 1)
        self.assertEqual(self.engine.forward_calls[0]["message_ids"], [30, 31, 32])

    def test_eager_forwards_each_message(self):
        """eager：同 album 3 条 → 3 次单条转发。"""
        wr, _ = self.make_watcher(cfg=base_cfg(album_strategy="eager"))

        async def go():
            for mid in (40, 41, 42):
                await wr.handle_new_message(CHAT, make_msg(mid, album=6666))

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 3)
        self.assertEqual([c["message_ids"] for c in self.engine.forward_calls],
                         [[40], [41], [42]])


# --------------------------------------------------------------------------- #
# 5-7 去重 / dry-run / 重试
# --------------------------------------------------------------------------- #
class DedupTest(TestBase):
    def test_duplicate_update_forwarded_once(self):
        """同一消息重复投递 3 次 → 只转发 1 次、账本 1 行（I2）。"""
        wr, _ = self.make_watcher()

        async def go():
            for _ in range(3):
                await wr.handle_new_message(CHAT, make_msg(50))

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 1)
        with self.ledger._lock:
            n = self.ledger.conn.execute(
                "SELECT COUNT(*) FROM watch_forwards").fetchone()[0]
        self.assertEqual(n, 1)

    def test_dry_run_never_sends(self):
        """dry_run=true：有 hit 记录但 forwardMessages 调用 0 次（I4）。"""
        wr, _ = self.make_watcher(cfg=base_cfg(dry_run=True))

        async def go():
            await wr.handle_new_message(CHAT, make_msg(60))
            self.clock.advance(2001)
            await wr.tick()
            await wr.flush()

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 0)
        rows = self.ledger.hits_between(datetime(2000, 1, 1), datetime(2100, 1, 1))
        self.assertEqual([r["status"] for r in rows], [w.STATUS_DRY_RUN])

    def test_flood_wait_retry_then_success(self):
        """TdFloodWait → 退避重试后成功。"""
        self.engine.forward_error = TdFloodWait(1)
        self.engine.forward_error_times = 1
        wr, alarms = self.make_watcher()

        async def go():
            await wr.handle_new_message(CHAT, make_msg(70))

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 2)
        self.assertEqual(alarms, [])
        with self.ledger._lock:
            row = self.ledger.conn.execute(
                "SELECT status FROM watch_forwards").fetchone()
        self.assertEqual(row["status"], w.STATUS_FORWARDED)

    def test_retry_exhausted_marks_failed_and_alarms(self):
        """三次都失败 → status=failed 且告警。"""
        self.engine.forward_error = TdError(400, "boom")
        self.engine.forward_error_times = 99
        wr, alarms = self.make_watcher()

        async def go():
            await wr.handle_new_message(CHAT, make_msg(80))

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 3)
        self.assertEqual(len(alarms), 1)
        with self.ledger._lock:
            row = self.ledger.conn.execute(
                "SELECT status FROM watch_forwards").fetchone()
        self.assertEqual(row["status"], w.STATUS_FAILED)


# --------------------------------------------------------------------------- #
# 8 撤回：记 missed，不补偿
# --------------------------------------------------------------------------- #
class DeleteTest(TestBase):
    def test_delete_marks_pending_as_missed_without_retry(self):
        """撤回到达且条目 pending → 记 missed，不产生任何补偿请求。"""
        wr, alarms = self.make_watcher()

        async def go():
            # 先让它 pending：相册攒着，窗口到期前撤回
            await wr.handle_new_message(CHAT, make_msg(90, album=4444))
            await wr.handle_delete(CHAT, [90], True)
            await wr.flush()

        self.run_async(go())
        self.assertEqual(len(self.engine.forward_calls), 0)  # 无任何转发请求
        rows = self.ledger.hits_between(datetime(2000, 1, 1), datetime(2100, 1, 1))
        self.assertEqual(rows[0]["status"], w.STATUS_MISSED)
        self.assertEqual(len(alarms), 1)

    def test_delete_other_chat_ignored(self):
        wr, _ = self.make_watcher()

        async def go():
            await wr.handle_delete(-1009999, [90], True)

        self.run_async(go())
        rows = self.ledger.hits_between(datetime(2000, 1, 1), datetime(2100, 1, 1))
        self.assertEqual(rows, [])


# --------------------------------------------------------------------------- #
# 9 限速
# --------------------------------------------------------------------------- #
class GateRateTest(unittest.TestCase):
    def test_gap_enforced_between_forwards(self):
        """forward_gap_ms 生效：相邻两次 acquire 之间至少间隔配置值。"""
        slept = []
        now = [0.0]

        def clock():
            return now[0]

        async def sleeper(sec):
            slept.append(sec)
            now[0] += sec * 1000

        gate = w.ForwardGate(gap_ms=1000, max_per_min=1000,
                             clock_ms=clock, sleeper=sleeper)

        async def go():
            await gate.acquire()
            await gate.acquire()
            await gate.acquire()

        asyncio.run(go())
        self.assertEqual(len(slept), 2)
        self.assertTrue(all(s >= 0.99 for s in slept))

    def test_per_minute_cap(self):
        """每分钟上限触发额外等待。"""
        slept = []
        now = [0.0]

        def clock():
            return now[0]

        async def sleeper(sec):
            slept.append(sec)
            now[0] += sec * 1000

        gate = w.ForwardGate(gap_ms=0, max_per_min=3,
                             clock_ms=clock, sleeper=sleeper)

        async def go():
            for _ in range(4):
                await gate.acquire()

        asyncio.run(go())
        self.assertTrue(slept)  # 第 4 次被限速等过一次


# --------------------------------------------------------------------------- #
# 10-11 对账排程（含跨日）
# --------------------------------------------------------------------------- #
class ReconcileTest(TestBase):
    def _watcher_started_before(self, cfg, started_at):
        """构造一个「早已在监听」的 watcher：把启动时间设到窗口之前。"""
        self.clock.wall = started_at
        wr, alarms = self.make_watcher(cfg=cfg)
        return wr, alarms

    def test_zero_hit_alarm_in_window(self):
        """窗口 +30min 内零命中 → 告警。"""
        cfg = base_cfg(windows=["19:30"], reconcile_delay_min=30)
        wr, alarms = self._watcher_started_before(cfg, datetime(2026, 12, 8, 19, 0, 0))
        self.clock.wall = datetime(2026, 12, 8, 20, 1, 0)
        alerts = wr.reconcile()
        self.assertEqual(len(alerts), 1)
        self.assertIn("零命中", alerts[0])

    def test_window_not_due_before_delay(self):
        """窗口未满 30min 不对账（不能每天误报）。"""
        cfg = base_cfg(windows=["19:30"], reconcile_delay_min=30)
        wr, _ = self._watcher_started_before(cfg, datetime(2026, 12, 8, 19, 0, 0))
        self.clock.wall = datetime(2026, 12, 8, 19, 40, 0)
        self.assertEqual(wr.reconcile(), [])

    def test_uses_today_window_not_stale_yesterday(self):
        """今天 19:30 已开始但未满 30min：不能退回去对昨天的 19:30（否则每天误报）。"""
        cfg = base_cfg(windows=["19:30"], reconcile_delay_min=30)
        wr, _ = self._watcher_started_before(cfg, datetime(2026, 12, 7, 19, 0, 0))
        self.clock.wall = datetime(2026, 12, 8, 19, 40, 0)
        self.assertEqual(wr.reconcile(), [])

    def test_hit_in_window_suppresses_alarm_and_is_recorded_once(self):
        """有命中则告警消失，且同一窗口只对账一次。"""
        cfg = base_cfg(windows=["19:30"], reconcile_delay_min=30)
        wr, alarms = self._watcher_started_before(cfg, datetime(2026, 12, 8, 19, 0, 0))

        async def go():
            self.clock.wall = datetime(2026, 12, 8, 19, 30, 5)
            await wr.handle_new_message(CHAT, make_msg(100))

        self.run_async(go())
        self.clock.wall = datetime(2026, 12, 8, 20, 1, 0)
        self.assertEqual(wr.reconcile(), [])
        self.assertEqual(wr.reconcile(), [])  # 幂等：已对账过
        self.assertEqual(alarms, [])

    def test_window_before_started_at_skipped(self):
        """监听启动之前的窗口不判零命中（启动即误报是必须避免的坑）。"""
        cfg = base_cfg(windows=["19:30"], reconcile_delay_min=30)
        wr, _ = self._watcher_started_before(cfg, datetime(2026, 12, 8, 20, 30, 0))
        self.clock.wall = datetime(2026, 12, 8, 21, 0, 0)
        self.assertEqual(wr.reconcile(), [])

    def test_window_before_started_at_with_hits_still_reconciled(self):
        """重启场景：窗口早于启动时间但已有命中 → 仍要对账（不能永久漏账）。"""
        cfg = base_cfg(windows=["23:00"], reconcile_delay_min=30)
        self.clock.wall = datetime(2026, 12, 15, 23, 4, 0)
        wr1, _ = self.make_watcher(cfg=cfg)

        async def go():
            await wr1.handle_new_message(CHAT, make_msg(300))
            await wr1.flush()

        self.run_async(go())

        # 进程重启：新 Watcher 的 _started_at 是 23:26，晚于 23:00 窗口起点
        self.clock.wall = datetime(2026, 12, 15, 23, 26, 46)
        wr2, alarms = self.make_watcher(cfg=cfg)
        self.assertEqual(alarms, [])

        self.clock.wall = datetime(2026, 12, 15, 23, 31, 0)
        self.assertEqual(wr2.reconcile(), [])
        self.assertEqual(alarms, [])
        with self.ledger._lock:
            row = self.ledger.conn.execute(
                "SELECT key FROM watch_reconcile").fetchone()
        self.assertEqual(row["key"], "2026-12-15@23:00")

    def test_cross_midnight_window(self):
        """00:00 窗口跨日：次日 00:31 应能对账当天的 00:00。"""
        cfg = base_cfg(windows=["00:00"], reconcile_delay_min=30)
        wr, _ = self._watcher_started_before(cfg, datetime(2026, 12, 8, 23, 0, 0))
        self.clock.wall = datetime(2026, 12, 9, 0, 31, 0)
        alerts = wr.reconcile()
        self.assertEqual(len(alerts), 1)
        with self.ledger._lock:
            row = self.ledger.conn.execute(
                "SELECT key FROM watch_reconcile").fetchone()
        self.assertEqual(row["key"], "2026-12-09@00:00")

    def test_report_lists_hits(self):
        """观察期报告：只列命中，被闸门挡下的不再出现。"""
        cfg = base_cfg(dry_run=True, windows=["19:30"])
        wr, _ = self.make_watcher(cfg=cfg)

        async def go():
            self.clock.wall = datetime(2026, 12, 8, 19, 30, 3)
            await wr.handle_new_message(CHAT, make_msg(200, album=1))
            await wr.handle_new_message(CHAT, make_msg(201, album=1))
            await wr.handle_new_message(CHAT, make_msg(202, sender=OTHER))

        self.run_async(go())
        report = w.format_report(self.ledger, "2026-12-08")
        self.assertIn("dry-run 未执行", report)
        self.assertIn("命中 2 条", report)
        self.assertNotIn("拦截", report)

    def _watcher_with_reconcile_cb(self, cfg, started_at, cb):
        self.clock.wall = started_at
        wr = w.Watcher(self.engine, cfg, self.ledger, out_dir=self.dir,
                       clock_ms=self.clock.ms_fn, wall_clock=self.clock.wall_fn,
                       on_alarm=lambda m: None, on_reconcile=cb, log=False)
        return wr

    def test_reconcile_triggers_callback_once_per_real_check(self):
        """真实对账一个窗口 → 回调一次，参数为该轮对账窗口数。"""
        cfg = base_cfg(windows=["19:30"], reconcile_delay_min=30)
        calls = []
        wr = self._watcher_with_reconcile_cb(
            cfg, datetime(2026, 12, 8, 19, 0, 0), calls.append)
        self.clock.wall = datetime(2026, 12, 8, 20, 1, 0)
        wr.reconcile()
        self.assertEqual(calls, [1])

    def test_reconcile_no_due_window_no_callback(self):
        """没有到期窗口时不回调，避免每轮空转触发增量。"""
        cfg = base_cfg(windows=["19:30"], reconcile_delay_min=30)
        calls = []
        wr = self._watcher_with_reconcile_cb(
            cfg, datetime(2026, 12, 8, 19, 0, 0), calls.append)
        self.clock.wall = datetime(2026, 12, 8, 19, 10, 0)
        wr.reconcile()
        self.assertEqual(calls, [])

    def test_reconcile_callback_error_does_not_break_alarm(self):
        """回调抛错不能影响对账与告警本身。"""
        cfg = base_cfg(windows=["19:30"], reconcile_delay_min=30)
        alarms = []

        def boom(_n):
            raise RuntimeError("incremental failed")

        self.clock.wall = datetime(2026, 12, 8, 19, 0, 0)
        wr = w.Watcher(self.engine, cfg, self.ledger, out_dir=self.dir,
                       clock_ms=self.clock.ms_fn, wall_clock=self.clock.wall_fn,
                       on_alarm=alarms.append, on_reconcile=boom, log=False)
        self.clock.wall = datetime(2026, 12, 8, 20, 1, 0)
        alerts = wr.reconcile()
        self.assertEqual(len(alerts), 1)
        self.assertTrue(any("零命中" in a for a in alerts))


# --------------------------------------------------------------------------- #
# 12 启动自检
# --------------------------------------------------------------------------- #
class StartupCheckTest(TestBase):
    def test_get_chat_error_raises_config_error(self):
        """getChat 报错 → 启动失败并给出配置错误（而非静默运行）。"""
        engine = FakeEngine(get_chat_error=TdError(400, "chat not found"))
        wr, _ = self.make_watcher(engine=engine)
        with self.assertRaises(w.WatchConfigError):
            asyncio.run(wr.startup_check())

    def test_non_supergroup_rejected(self):
        engine = FakeEngine(chat_type="chatTypePrivate")
        wr, _ = self.make_watcher(engine=engine)
        with self.assertRaises(w.WatchConfigError):
            asyncio.run(wr.startup_check())

    def test_supergroup_ok(self):
        wr, _ = self.make_watcher()
        chat = asyncio.run(wr.startup_check())
        self.assertEqual(chat["type"]["@type"], "chatTypeSupergroup")


# --------------------------------------------------------------------------- #
# 13 订阅注册表 & sender_user_id
# --------------------------------------------------------------------------- #
class SubscribeTest(unittest.TestCase):
    def test_subscribe_dispatch_unsubscribe(self):
        """订阅表：有订阅者才投递，退订后不再投递。"""
        eng = w.WatchService.__new__(w.WatchService)  # 仅借用方法所在类，不实例化
        from td_engine import TDEngine
        e = TDEngine.__new__(TDEngine)
        e._update_subs = {}
        e._update_subs_lock = __import__("threading").Lock()
        e._update_seq = 0

        got = []

        class Loop:
            def call_soon_threadsafe(self, fn):
                fn()

        token = e.subscribe_updates(["updateNewMessage"], Loop(),
                                    lambda u: got.append(u))
        e._dispatch_update("updateNewMessage", {"@type": "updateNewMessage", "x": 1})
        e._dispatch_update("updateDeleteMessages", {"@type": "updateDeleteMessages"})
        self.assertEqual(len(got), 1)
        e.unsubscribe_updates(token)
        e._dispatch_update("updateNewMessage", {"@type": "updateNewMessage", "x": 2})
        self.assertEqual(len(got), 1)

    def test_sender_user_id_variants(self):
        self.assertEqual(sender_user_id(
            {"sender_id": {"@type": "messageSenderUser", "user_id": 5}}), 5)
        self.assertEqual(sender_user_id({"sender_user_id": 6}), 6)
        self.assertIsNone(sender_user_id(
            {"sender_id": {"@type": "messageSenderChat", "chat_id": 7}}))
        self.assertIsNone(sender_user_id({}))


class ForwardedSavedIdsTest(TestBase):
    """清理页保护：forwarded_saved_ids 只返回状态为 forwarded 且有 saved_msg_id 的项。"""

    def test_collects_only_forwarded_with_saved_id(self):
        self.ledger.record_forward(CHAT, 1, album_id=None, batch_id="b1",
                                   status=w.STATUS_FORWARDED, saved_msg_id=101)
        self.ledger.record_forward(CHAT, 2, album_id=None, batch_id="b1",
                                   status=w.STATUS_FORWARDED, saved_msg_id=102)
        # 失败的、无 saved_msg_id 的都不该被保护
        self.ledger.record_forward(CHAT, 3, album_id=None, batch_id="b1",
                                   status=w.STATUS_FAILED, saved_msg_id=None)
        self.ledger.record_forward(CHAT, 4, album_id=None, batch_id="b1",
                                   status=w.STATUS_FORWARDED, saved_msg_id=None)
        self.assertEqual(self.ledger.forwarded_saved_ids(), {101, 102})

    def test_empty_ledger_returns_empty_set(self):
        self.assertEqual(self.ledger.forwarded_saved_ids(), set())


class LedgerThreadTest(TestBase):
    """台账连接要能跨线程用：CLI --watch 在主线程建台账、在监听线程读写。

    回归背景：sqlite3 默认 check_same_thread=True，主线程建的连接
    在监听线程里一写就抛 ProgrammingError，导致跑 --watch 时一条记录都落不了盘，
    告警只显示「处理 update 异常」。
    """

    def test_write_from_watch_thread(self):
        import threading

        errors = []

        def work():
            try:
                self.ledger.record_hit(CHAT, 9001, status=w.STATUS_PENDING,
                                       sender_id=ADMIN, kind="video", file_size=1024)
                self.ledger.set_hit_status(CHAT, 9001, w.STATUS_FORWARDED)
                self.ledger.record_forward(CHAT, 9001, album_id=None, batch_id="b1",
                                           status="forwarded", saved_msg_id=1)
                self.assertEqual(self.ledger.pending_msg_ids(CHAT, [9001]), [])
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        th = threading.Thread(target=work, name="watch-loop-fake")
        th.start()
        th.join()
        self.assertEqual(errors, [], f"跨线程写台账失败：{errors}")
        now = self.clock.wall_fn()
        self.assertEqual(self.ledger.count_hits(now - timedelta(days=1),
                                                now + timedelta(days=1)), 1)
        self.assertTrue(self.ledger.already_forwarded(CHAT, 9001))


class ProbeEngine:
    """接入检测专用的假 engine：只实现 getChat / searchPublicChat / getSupergroup /
    getSupergroupFullInfo / getChatHistory / getUser / getChatMember。"""

    def __init__(self, *, chat=None, supergroup=None, full_info=None,
                 history=None, users=None, members=None,
                 chat_error=None, member_error=None):
        self.chat = chat if chat is not None else {
            "id": CHAT, "title": "班级",
            "type": {"@type": "chatTypeSupergroup", "supergroup_id": 55},
            "has_protected_content": False,
        }
        self.supergroup = supergroup if supergroup is not None else {
            "id": 55, "member_count": 42, "is_all_history_available": True,
            "is_forum": False, "usernames": {"editable_username": "banji_group"},
        }
        self.full_info = full_info if full_info is not None else {
            "description": "四班通知群"}
        self.history = history if history is not None else [make_msg(1001)]
        self.users = users if users is not None else {
            ADMIN: {"id": ADMIN, "first_name": "Banji",
                    "usernames": {"editable_username": "Banji8"}},
        }
        self.members = members if members is not None else {
            ADMIN: {"status": {"@type": "chatMemberStatusAdministrator",
                               "is_anonymous": False,
                               "rights": {"can_delete_messages": True,
                                          "can_post_messages": True}}},
        }
        self.chat_error = chat_error
        self.member_error = member_error
        self.calls = []

    async def request(self, obj, timeout=60.0):
        self.calls.append(obj)
        ttype = obj.get("@type")
        if ttype == "getChat":
            if self.chat_error:
                raise self.chat_error
            return self.chat
        if ttype == "searchPublicChat":
            username = str(obj.get("username") or "").lower()
            if username == "banji_group":
                return self.chat
            if username == "banji8":
                return {"id": ADMIN, "type": {"@type": "chatTypePrivate"}}
            raise TdError(400, "Username not found")
        if ttype == "getSupergroup":
            return self.supergroup
        if ttype == "getSupergroupFullInfo":
            return self.full_info
        if ttype == "getChatHistory":
            return {"messages": list(self.history)}
        if ttype == "getUser":
            uid = int(obj.get("user_id") or 0)
            if uid in self.users:
                return self.users[uid]
            raise TdError(400, "User not found")
        if ttype == "getChatMember":
            if self.member_error:
                raise self.member_error
            uid = int((obj.get("member_id") or {}).get("user_id") or 0)
            if uid in self.members:
                return {"member_id": obj.get("member_id"),
                        "status": self.members[uid]["status"]}
            raise TdError(400, "Participant not found")
        raise TdError(404, f"unexpected request {ttype}")


class RefParseTest(unittest.TestCase):
    """群的 chat_id / @用户名 / t.me 链接，管理员的 user_id / @用户名 都要能解析。"""

    def test_chat_ref_forms(self):
        self.assertEqual(w.parse_chat_ref("-1003858027234"), -1003858027234)
        self.assertEqual(w.parse_chat_ref(" -1003858027234 "), -1003858027234)
        self.assertEqual(w.parse_chat_ref("@banji_group"), "@banji_group")
        self.assertEqual(w.parse_chat_ref("banji_group"), "@banji_group")
        self.assertEqual(w.parse_chat_ref("https://t.me/banji_group"),
                         "@banji_group")
        self.assertEqual(w.parse_chat_ref("https://t.me/banji_group/128"),
                         "@banji_group")
        # t.me/c/<内部 id> 对应的超级群 chat_id 是 -100<内部 id>
        self.assertEqual(w.parse_chat_ref("https://t.me/c/3858027234/128"),
                         -1003858027234)

    def test_chat_ref_rejects_garbage_and_invites(self):
        for bad in ("", "   ", "https://t.me/+AbCdEfGh", "https://t.me/joinchat/xyz",
                    "不是群"):
            with self.assertRaises(w.WatchConfigError):
                w.parse_chat_ref(bad)

    def test_user_ref_forms(self):
        self.assertEqual(w.parse_user_ref("5755908675"), 5755908675)
        self.assertEqual(w.parse_user_ref("@Banji8"), "@Banji8")
        self.assertEqual(w.parse_user_ref("Banji8"), "@Banji8")
        self.assertEqual(w.parse_user_ref("https://t.me/Banji8"), "@Banji8")
        with self.assertRaises(w.WatchConfigError):
            w.parse_user_ref("-1003858027234")  # 群 ID 不是 user_id

    def test_split_refs_mixed_separators(self):
        self.assertEqual(w.split_refs("1, 2，3;4\n5"), ["1", "2", "3", "4", "5"])
        self.assertEqual(w.split_refs(["@a", " @b "]), ["@a", "@b"])
        self.assertEqual(w.split_refs(None), [])


class InspectTargetTest(unittest.TestCase):
    """保存配置前的接入检测：群 + 最新一条消息 + 管理员权限。"""

    def run_probe(self, engine, target=-1001234567890, senders=(ADMIN,)):
        return asyncio.run(w.inspect_target(engine, target, senders))

    def test_happy_path(self):
        d = self.run_probe(ProbeEngine())
        self.assertTrue(d["ok"], d)
        self.assertEqual(d["chat"]["title"], "班级")
        self.assertEqual(d["chat"]["member_count"], 42)
        self.assertTrue(d["chat"]["is_supergroup"])
        self.assertEqual(d["latest"]["id"], 1001)
        self.assertEqual(d["latest"]["kind"], "video")
        self.assertEqual(d["latest"]["sender_id"], ADMIN)
        self.assertEqual(d["senders"][0]["status"], "管理员")
        self.assertTrue(d["senders"][0]["can_delete_messages"])
        self.assertEqual(d["warnings"], [])

    def test_basic_group_rejected(self):
        engine = ProbeEngine(chat={"id": -1, "title": "普通群",
                                   "type": {"@type": "chatTypeBasicGroup",
                                            "basic_group_id": 9}})
        d = self.run_probe(engine)
        self.assertFalse(d["ok"])
        self.assertIn("超级群", d["error"])

    def test_unreachable_chat_reports_reason(self):
        engine = ProbeEngine(chat_error=TdError(400, "Chat not found"))
        d = self.run_probe(engine)
        self.assertFalse(d["ok"])
        self.assertIn("无法访问群组", d["error"])

    def test_non_admin_sender_is_warning_not_blocking(self):
        """在群内是必检项，管理员身份只是提示：普通成员 ok=true 且带提示。"""
        engine = ProbeEngine(members={ADMIN: {"status": {"@type": "chatMemberStatusMember"}}})
        d = self.run_probe(engine)
        self.assertTrue(d["ok"], d)
        self.assertTrue(d["senders"][0]["in_chat"])
        self.assertFalse(d["senders"][0]["is_admin"])
        self.assertTrue(any("不是管理员" in x for x in d["warnings"]))

    def test_restricted_in_chat_is_warning_not_blocking(self):
        engine = ProbeEngine(members={ADMIN: {"status": {
            "@type": "chatMemberStatusRestricted", "is_member": True,
            "permissions": {"can_send_media_messages": True}}}})
        d = self.run_probe(engine)
        self.assertTrue(d["ok"], d)
        self.assertTrue(d["senders"][0]["in_chat"])
        self.assertTrue(any("不是管理员" in x for x in d["warnings"]))

    def test_restricted_not_member_blocks_save(self):
        engine = ProbeEngine(members={ADMIN: {"status": {
            "@type": "chatMemberStatusRestricted", "is_member": False,
            "permissions": {}}}})
        d = self.run_probe(engine)
        self.assertFalse(d["ok"])
        self.assertIn("不在群内", d["error"])

    def test_banned_blocks_save(self):
        engine = ProbeEngine(members={ADMIN: {"status": {"@type": "chatMemberStatusBanned"}}})
        d = self.run_probe(engine)
        self.assertFalse(d["ok"])
        self.assertIn("不在群内", d["error"])

    def test_sender_not_in_chat_blocks_save(self):
        engine = ProbeEngine(members={})
        d = self.run_probe(engine)
        self.assertFalse(d["ok"])
        self.assertIn("不在群内", d["error"])

    def test_admin_without_delete_right_is_warning_only(self):
        engine = ProbeEngine(members={ADMIN: {"status": {
            "@type": "chatMemberStatusAdministrator",
            "rights": {"can_delete_messages": False, "can_post_messages": True}}}})
        d = self.run_probe(engine)
        self.assertTrue(d["ok"], d)          # 只提示，不拦保存
        self.assertTrue(any("删除他人消息" in x for x in d["warnings"]))

    def test_protected_content_is_warning(self):
        chat = {"id": CHAT, "title": "班级",
                "type": {"@type": "chatTypeSupergroup", "supergroup_id": 55},
                "has_protected_content": True}
        d = self.run_probe(ProbeEngine(chat=chat))
        self.assertTrue(d["ok"])
        self.assertTrue(any("禁止" in x for x in d["warnings"]))

    def test_anonymous_sender_is_warning(self):
        msg = make_msg(1001, sender=None)  # 没有 sender_id → 匿名/以群身份发言
        d = self.run_probe(ProbeEngine(history=[msg]))
        self.assertTrue(d["ok"])
        self.assertTrue(any("匿名" in x for x in d["warnings"]))

    def test_username_forms_resolve(self):
        d = self.run_probe(ProbeEngine(), target="@banji_group", senders=("@Banji8",))
        self.assertTrue(d["ok"], d)
        self.assertEqual(d["chat"]["id"], CHAT)
        self.assertEqual(d["senders"][0]["user_id"], ADMIN)

    def test_chat_admin_required_is_warning_not_blocking(self):
        """采集账号非群管理员时，getChatMember 报 CHAT_ADMIN_REQUIRED：只提示，不拦保存。"""
        engine = ProbeEngine(member_error=TdError(400, "CHAT_ADMIN_REQUIRED"))
        d = self.run_probe(engine)
        self.assertTrue(d["ok"], d)
        self.assertTrue(d["senders"][0]["query_limited"])
        self.assertTrue(any("采集账号不是该群管理员" in x for x in d["warnings"]))
        self.assertFalse(any("不在群内" in x for x in d["warnings"]))

    def test_empty_history_warns_not_blocks(self):
        d = self.run_probe(ProbeEngine(history=[]))
        self.assertTrue(d["ok"], d)
        self.assertTrue(any("没有可读消息" in x for x in d["warnings"]))

    def test_user_not_participant_error_blocks_save(self):
        engine = ProbeEngine(member_error=TdError(400, "USER_NOT_PARTICIPANT"))
        d = self.run_probe(engine)
        self.assertFalse(d["ok"])
        self.assertIn("不在群内", d["error"])

    def test_member_verdict_in_chat_matrix(self):
        cases = {
            "chatMemberStatusCreator": True,
            "chatMemberStatusAdministrator": True,
            "chatMemberStatusMember": True,
            "chatMemberStatusLeft": False,
            "chatMemberStatusBanned": False,
        }
        for stype, expected in cases.items():
            with self.subTest(stype=stype):
                v = w.check_member_in_chat({"status": {"@type": stype}})
                self.assertEqual(v["in_chat"], expected)
                self.assertEqual(v["fatal"], expected is False)
        v = w.check_member_in_chat({"status": {
            "@type": "chatMemberStatusRestricted", "is_member": True}})
        self.assertTrue(v["in_chat"])
        v = w.check_member_in_chat({"status": {
            "@type": "chatMemberStatusRestricted", "is_member": False}})
        self.assertFalse(v["in_chat"])


class HealthProbeTest(unittest.TestCase):
    """通知服务自检的采集检查与页面检测同口径：非管理员/无法查询不判 fail。"""

    def probe(self, engine):
        import health
        return asyncio.run(health._probe_watch(engine, CHAT, [ADMIN]))

    def test_admin_ok(self):
        checks = self.probe(ProbeEngine())
        self.assertTrue(all(c["status"] != "fail" for c in checks), checks)

    def test_non_admin_is_warn(self):
        engine = ProbeEngine(members={ADMIN: {"status": {"@type": "chatMemberStatusMember"}}})
        checks = self.probe(engine)
        self.assertTrue(all(c["status"] != "fail" for c in checks), checks)
        self.assertTrue(any(c["status"] == "warn" for c in checks), checks)

    def test_chat_admin_required_is_warn(self):
        engine = ProbeEngine(member_error=TdError(400, "CHAT_ADMIN_REQUIRED"))
        checks = self.probe(engine)
        self.assertTrue(all(c["status"] != "fail" for c in checks), checks)

    def test_user_not_in_chat_is_fail(self):
        checks = self.probe(ProbeEngine(members={}))
        self.assertTrue(any(c["status"] == "fail" for c in checks), checks)
        self.assertTrue(any("不在群内" in c["detail"] for c in checks), checks)


if __name__ == "__main__":
    unittest.main()
