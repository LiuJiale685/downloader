"""下载端单测（server / tg_saver / td_engine / watch）。"""


import asyncio
import gzip
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import tg_saver as t
import td_engine as td
import dl_store as mlib


class ThumbnailPickTest(unittest.TestCase):
    @staticmethod
    def _sizes(*widths):
        return [{"width": w, "photo": {"id": 100 + i}} for i, w in enumerate(widths)]

    def test_picks_smallest_size_at_least_320(self):
        s = td._pick_thumb_size(self._sizes(100, 800, 320))
        self.assertEqual(s["width"], 320)

    def test_falls_back_to_largest_below_target(self):
        s = td._pick_thumb_size(self._sizes(90, 200, 160))
        self.assertEqual(s["width"], 200)

    def test_ignores_sizes_without_file(self):
        sizes = [{"width": 800, "photo": {}}, {"width": 320, "photo": {"id": 7}}]
        self.assertEqual(td._pick_thumb_size(sizes)["width"], 320)

    def test_thumb_file_id_for_video_and_photo(self):
        # 视频/文档的 thumbnail 是 thumbnail 类型，直接带 file；图片是 photo.sizes
        video = {"@type": "messageVideo",
                 "video": {"thumbnail": {"@type": "thumbnail", "file": {"id": 7}}}}
        photo = {"@type": "messagePhoto", "photo": {"sizes": self._sizes(640)}}
        self.assertEqual(td.thumb_file_id(video), 7)
        self.assertEqual(td.thumb_file_id(photo), 100)
        self.assertIsNone(td.thumb_file_id({"@type": "messageText"}))

    def test_thumb_naming_single_source(self):
        # 写入端（td_engine.thumb_file）与读取端（tg_saver.thumb_path）必须是同一路径，
        # 否则会出现"下载落盘了但浏览页 has_thumb=false"的静默错位
        sha = "a" * 64
        lib = Path("X:/lib")
        self.assertEqual(t.thumb_path(lib, sha), lib / ".thumbs" / f"{sha}.thumb")
        self.assertEqual(t.thumb_path(lib, sha), td.thumb_file(t.thumbs_dir_of(lib), sha))
        self.assertEqual(t.thumb_path(lib, sha).suffix, td.THUMB_SUFFIX)
        self.assertFalse(t.has_thumb(lib, sha), "磁盘上没有文件就不算有")


class ProxyTest(unittest.TestCase):
    def test_parse(self):
        self.assertEqual(t.parse_proxy("127.0.0.1:7890"), ("socks5", "127.0.0.1", 7890))
        self.assertEqual(t.parse_proxy("http://127.0.0.1:8080"), ("http", "127.0.0.1", 8080))
        self.assertIsNone(t.parse_proxy(None))

    def test_unsupported_scheme_rejected(self):
        for bad in ("mtproto://" + "ab" * 16 + "@1.2.3.4:443",
                    "tg://proxy?server=1.2.3.4&port=443&secret=" + "ab" * 16):
            with self.assertRaises(SystemExit):
                t.parse_proxy(bad)
        self.assertEqual(t.parse_proxy("socks4://1.2.3.4:1080")[0], "socks4")

    def test_proxy_request_shape(self):
        self.assertEqual(td._proxy_request(("socks5", "h", 1))["proxy"]["type"]["@type"],
                         "proxyTypeSocks5")
        self.assertEqual(td._proxy_request(("http", "h", 1))["proxy"]["type"]["@type"],
                         "proxyTypeHttp")
        self.assertIsNone(td._proxy_request(None))
        with self.assertRaises(SystemExit):
            td._proxy_request(("socks4", "h", 1))

    def test_probe_uses_engine_channel(self):
        """有引擎时必须借它的接收线程，不许另开客户端（否则 TDLib 直接崩进程）。"""
        class FakeEngine:
            def __init__(self):
                self.calls = []

            async def request(self, obj, timeout=60.0):
                self.calls.append(obj)
                return {"@type": "ok"}

        fake = FakeEngine()
        with mock.patch.object(td, "current_engine", return_value=fake), \
                mock.patch.object(td.tdjson, "td_create_client_id",
                                  side_effect=AssertionError("不该另开客户端")):
            ok, msg = td.test_proxy(("socks5", "1.2.3.4", 443))
        self.assertTrue(ok, msg)
        sent = fake.calls[0]
        self.assertEqual(sent["@type"], "testProxy")
        self.assertEqual(sent["proxy"]["type"],
                         {"@type": "proxyTypeSocks5", "username": "", "password": ""})

    def test_probe_reports_engine_error(self):
        class BadEngine:
            async def request(self, obj, timeout=60.0):
                raise td.TdError(400, "Timeout expired")

        with mock.patch.object(td, "current_engine", return_value=BadEngine()):
            ok, msg = td.test_proxy(("socks5", "1.2.3.4", 443))
        self.assertFalse(ok)
        self.assertIn("Timeout", msg)

    def test_set_proxy_bumps_generation(self):
        sent = []
        eng = object.__new__(td.TDEngine)   # 绕过 __init__，避免抢 tdlib_db 锁
        eng._proxy, eng._proxy_gen = None, 0
        eng._send_raw = sent.append
        eng.set_proxy(("socks5", "1.2.3.4", 443))
        self.assertEqual(eng.proxy[0], "socks5")
        self.assertEqual(eng._proxy_gen, 1, "换代号要 +1，在传的下载据此重试")
        self.assertEqual(sent[-1]["@type"], "addProxy")
        eng.set_proxy(None)
        self.assertEqual(eng._proxy_gen, 2)
        self.assertEqual(sent[-1], {"@type": "disableProxy"})


class TransientErrorTest(unittest.TestCase):
    def test_classification(self):
        self.assertTrue(t._is_transient(ConnectionError("x")))
        self.assertTrue(t._is_transient(OSError("x")))
        self.assertFalse(t._is_transient(RuntimeError("session 未登录")))


class CleanupForwardedProtectionTest(unittest.TestCase):
    """§7.3：自动转发进收藏的消息默认排除在可删清单外，需显式 include_forwarded 才纳入。"""

    def _seed_lib(self, td: str) -> None:
        conn = t.open_a_db(Path(td) / t.DB_NAME)
        for path, msg_id in (("media/1.jpg", 101), ("media/2.jpg", 102)):
            full = Path(td) / path
            full.parent.mkdir(parents=True, exist_ok=True)
            full.write_bytes(b"x" * 10)
            conn.execute(
                "INSERT INTO files(sha256,path,name,size,mime,kind,msg_id,grouped_id,"
                "caption,date,mtime,indexed_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                ("abc", path, "a.jpg", 10, "image/jpeg", "photo", msg_id, None,
                 "", "2026-01-01T00:00:00+00:00", 0, "2026-01-01T00:00:00+00:00"),
            )
        conn.commit()
        conn.close()

    def test_forwarded_excluded_by_default(self):
        import server as srv

        with tempfile.TemporaryDirectory() as td:
            self._seed_lib(td)
            lib = {"id": "tmp", "name": "临时", "path": td}
            with mock.patch.object(mlib, "load_libraries", lambda: ([lib], "tmp")), \
                 mock.patch.object(srv, "_watch_forwarded_ids", lambda: {101}):
                allowed = srv.cleanup_candidates("tmp")
                self.assertEqual([it["msg_id"] for it in allowed["items"]], [102])
                self.assertEqual(allowed["protected"], 1)

                all_items = srv.cleanup_candidates("tmp", include_forwarded=True)
                self.assertEqual(sorted(it["msg_id"] for it in all_items["items"]),
                                 [101, 102])
                self.assertEqual(all_items["protected"], 0)


class CleanupIgnoresLocalFileTest(unittest.TestCase):
    """清理只认 A 库的下载成功记录：本地文件缺失/大小不符也照样可清理。"""

    def test_missing_or_mismatched_files_are_still_cleanable(self):
        import server as srv

        conn = t.open_a_db(Path(self.td) / t.DB_NAME)
        for path, msg_id, size in (("media/ok.jpg", 201, 10),
                                    ("media/gone.jpg", 202, 10),
                                    ("media/small.jpg", 203, 10)):
            (Path(self.td) / path).parent.mkdir(parents=True, exist_ok=True)
            conn.execute(
                "INSERT INTO files(sha256,path,name,size,mime,kind,msg_id,grouped_id,"
                "caption,date,mtime,indexed_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                ("abc", path, Path(path).name, size, "image/jpeg", "photo", msg_id, None,
                 "", "2026-01-01T00:00:00+00:00", 0, "2026-01-01T00:00:00+00:00"),
            )
        conn.commit()
        conn.close()
        (Path(self.td) / "media/ok.jpg").write_bytes(b"x" * 10)
        (Path(self.td) / "media/small.jpg").write_bytes(b"x" * 5)  # 大小不符
        # media/gone.jpg 干脆不写：文件已被移出库目录

        lib = {"id": "tmp", "name": "临时", "path": self.td}
        with mock.patch.object(mlib, "load_libraries", lambda: ([lib], "tmp")), \
             mock.patch.object(srv, "_watch_forwarded_ids", lambda: set()):
            cands = srv.cleanup_candidates("tmp", include_forwarded=True)
        self.assertEqual(sorted(it["msg_id"] for it in cands["items"]),
                         [201, 202, 203])
        self.assertEqual(cands["count"], 3)

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.td = self._tmp.name

    def tearDown(self):
        self._tmp.cleanup()


class DurationTest(unittest.TestCase):
    """音视频时长：TDLib 提取、老库补列、列表返回、存量回填。"""

    def test_td_message_duration(self):
        msg = td.TdMessage({
            "id": 1, "date": 0,
            "content": {"@type": "messageVideo",
                        "video": {"duration": 125, "video": None,
                                  "file_name": "a.mp4", "mime_type": "video/mp4"}},
        })
        self.assertEqual(msg.duration, 125)

    def test_backfill_durations(self):
        class FakeEngine:
            async def get_messages(self, ids):
                return {9: td.TdMessage({
                    "id": 9, "date": 0,
                    "content": {"@type": "messageVideo",
                                "video": {"duration": 88, "video": None,
                                          "file_name": "v.mp4", "mime_type": "video/mp4"}},
                })}

        with tempfile.TemporaryDirectory() as tmpdir:
            conn = t.open_a_db(Path(tmpdir) / t.DB_NAME)
            conn.execute(
                "INSERT INTO files(sha256,path,name,size,duration,mime,kind,msg_id,"
                "grouped_id,caption,date,mtime,indexed_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("c" * 64, "media/v.mp4", "v.mp4", 500, None, "video/mp4", "video",
                 9, None, "", "2026-01-01T00:00:00+00:00", 0, "x"))
            conn.commit()
            conn.close()
            t.save_records(Path(tmpdir) / t.MESSAGES_NAME,
                           {9: {"id": 9, "kind": "video", "date": "", "caption": "",
                                "tags": [], "grouped_id": None, "file": None}})

            summary = asyncio.run(t.backfill_durations(FakeEngine(), Path(tmpdir)))
            self.assertEqual(summary["done"], 1)
            conn = sqlite3.connect(Path(tmpdir) / "index.sqlite")
            self.assertEqual(
                conn.execute("SELECT duration FROM files WHERE msg_id=9").fetchone()[0], 88)
            conn.close()
            self.assertEqual(t.load_records(Path(tmpdir) / t.MESSAGES_NAME)[9]["duration"], 88)


class MetadataTest(unittest.TestCase):
    """新增元数据：宽高、转发来源、音频信息与 kind 细分。"""

    def test_photo_size_and_channel_forward(self):
        msg = td.TdMessage({
            "id": 1, "date": 0,
            "forward_info": {
                "date": 1600000000,
                "origin": {"@type": "messageOriginChannel",
                           "chat_id": -100123, "author_signature": "编辑"},
            },
            "content": {"@type": "messagePhoto", "photo": {"sizes": [
                {"width": 90, "height": 60, "photo": {"id": 5}},
                {"width": 1280, "height": 720, "photo": {"id": 6}},
            ]}},
        })
        self.assertEqual((msg.width, msg.height), (1280, 720))
        self.assertEqual(msg.forward_from, "编辑")
        self.assertEqual(msg.forward_from_id, -100123)
        self.assertTrue(msg.forward_date)
        self.assertEqual(msg.content_type, "messagePhoto")

    def test_hidden_forward_marked(self):
        msg = td.TdMessage({
            "id": 2, "date": 0,
            "forward_info": {"origin": {"@type": "messageOriginHiddenUser",
                                        "sender_name": ""}},
            "content": {"@type": "messageText", "text": {"text": "hi"}},
        })
        self.assertEqual(msg.forward_from, "Hidden")
        self.assertIsNone(msg.forward_from_id)

    def test_video_size_and_audio_metadata(self):
        video = td.TdMessage({
            "id": 3, "date": 0,
            "content": {"@type": "messageVideo", "video": {
                "video": {"id": 7}, "mime_type": "video/mp4",
                "file_name": "a.mp4", "width": 640, "height": 360}},
        })
        self.assertEqual((video.width, video.height), (640, 360))
        audio = td.TdMessage({
            "id": 4, "date": 0,
            "content": {"@type": "messageAudio", "audio": {
                "audio": {"id": 8}, "mime_type": "audio/mpeg",
                "file_name": "a.mp3", "title": "歌名", "performer": "歌手"}},
        })
        self.assertEqual((audio.title, audio.performer), ("歌名", "歌手"))

    def test_classify_animation_and_sticker(self):
        anim = td.TdMessage({
            "id": 5, "date": 0,
            "content": {"@type": "messageAnimation", "animation": {
                "animation": {"id": 9}, "mime_type": "video/mp4",
                "file_name": "a.mp4"}},
        })
        self.assertEqual(t.classify(anim)[0], "animation")
        sticker = td.TdMessage({
            "id": 6, "date": 0,
            "content": {"@type": "messageSticker", "sticker": {
                "sticker": {"id": 10}, "mime_type": "image/webp"}},
        })
        self.assertEqual(t.classify(sticker)[0], "sticker")

    def test_old_db_gets_metadata_columns(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "index.sqlite"
            conn = sqlite3.connect(db)
            conn.execute(
                "CREATE TABLE files(path TEXT PRIMARY KEY, sha256 TEXT NOT NULL, name TEXT, "
                "size INTEGER, mime TEXT, kind TEXT, msg_id INTEGER, grouped_id INTEGER, "
                "caption TEXT, tags TEXT, date TEXT, mtime REAL, indexed_at TEXT)")
            conn.commit()
            conn.close()
            conn = t.open_a_db(db)
            cols = {r[1] for r in conn.execute("PRAGMA table_info(files)")}
            conn.close()
        for col in ("duration", "width", "height", "forward_from",
                    "forward_from_id", "forward_date", "performer", "title"):
            self.assertIn(col, cols)

    def test_backfill_metadata(self):
        class FakeEngine:
            async def get_messages(self, ids):
                return {9: td.TdMessage({
                    "id": 9, "date": 0,
                    "forward_info": {"origin": {"@type": "messageOriginUser",
                                                "sender_user_id": 42}},
                    "content": {"@type": "messageVideo", "video": {
                        "video": {"id": 7}, "mime_type": "video/mp4",
                        "file_name": "v.mp4", "width": 800, "height": 450}},
                })}

        with tempfile.TemporaryDirectory() as tmpdir:
            conn = t.open_a_db(Path(tmpdir) / t.DB_NAME)
            conn.execute(
                "INSERT INTO files(sha256,path,name,size,mime,kind,msg_id,grouped_id,"
                "caption,date,mtime,indexed_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                ("c" * 64, "media/v.mp4", "v.mp4", 500, "video/mp4", "video",
                 9, None, "", "2026-01-01T00:00:00+00:00", 0, "x"))
            conn.commit()
            conn.close()
            t.save_records(Path(tmpdir) / t.MESSAGES_NAME,
                           {9: {"id": 9, "kind": "video", "date": "", "caption": "",
                                "tags": [], "grouped_id": None, "file": None}})

            summary = asyncio.run(t.backfill_metadata(FakeEngine(), Path(tmpdir)))
            self.assertEqual(summary["done"], 1)
            conn = sqlite3.connect(Path(tmpdir) / "index.sqlite")
            row = conn.execute(
                "SELECT width,height,forward_from_id FROM files WHERE msg_id=9").fetchone()
            conn.close()
            self.assertEqual(row, (800, 450, 42))
            self.assertEqual(
                t.load_records(Path(tmpdir) / t.MESSAGES_NAME)[9]["width"], 800)
            with gzip.open(Path(tmpdir) / t.RAW_MESSAGES_NAME, "rt", encoding="utf-8") as fh:
                self.assertIn('"id": 9', fh.read())


class EstimateTest(unittest.TestCase):
    """开始下载前的空间/数量估算：A 库有下载记录即不计入待下载量（§2.1 规则 1）。"""

    def test_estimate_skips_a_recorded(self):
        with tempfile.TemporaryDirectory() as d:
            out = Path(d)
            media = out / "media"
            media.mkdir()
            conn = t.open_a_db(out / t.DB_NAME)
            conn.execute(
                "INSERT INTO files(path, sha256, name, size, kind, msg_id) "
                "VALUES(?,?,?,?,?,?)",
                (str(Path("media/1.jpg")), "a" * 64, "1.jpg", 10, "photo", 1))
            conn.commit()
            targets = [{"id": 1, "name": "1.jpg", "size": 10, "rel_path": "media/1.jpg"},
                       {"id": 2, "name": "2.jpg", "size": 20, "rel_path": "media/2.jpg"},
                       {"id": 3, "name": "big.mp4", "size": 100,
                        "rel_path": "media/big.mp4"}]

            e = t.estimate_download(targets, media, max_size_mb=0.00005, conn=conn)
            self.assertEqual((e["pending_files"], e["pending_bytes"]), (1, 20))
            self.assertEqual((e["skipped_files"], e["skipped_bytes"]), (1, 10))
            self.assertEqual((e["too_large_files"], e["too_large_bytes"]), (1, 100))
            self.assertIsNotNone(e["disk_free"])

            e2 = t.estimate_download(targets, media, overwrite=True, conn=conn)
            self.assertEqual((e2["pending_files"], e2["pending_bytes"]), (3, 130))
            self.assertEqual(e2["skipped_files"], 0)

            e3 = t.estimate_download(targets, media, no_media=True, conn=conn)
            self.assertEqual((e3["pending_files"], e3["skipped_files"]), (0, 3))
            conn.close()


class MediaBucketTest(unittest.TestCase):
    """media 按消息月份分桶，以及归档字段/冷文件跳过逻辑。"""

    def test_rel_path_uses_message_month(self):
        rel = t.media_rel_path("2026-01-31T23:00:00+00:00", "1.jpg")
        self.assertEqual(Path(rel), Path("media") / "2026" / "01" / "1.jpg")
        self.assertEqual(Path(t.media_rel_path(None, "1.jpg")),
                         Path("media") / "unknown" / "1.jpg")

    def test_estimate_skips_archived_by_a_record(self):
        # 归档后 A 记录仍在（删除本地文件也不删 A 记录）→ 下载端「有记录即跳过」，
        # 无需 state 回写 A，也不需要 archived 参数（§2.1 规则 1/2）。
        with tempfile.TemporaryDirectory() as d:
            out = Path(d)
            media = out / "media"
            media.mkdir()
            rel = t.media_rel_path("2026-02-01T00:00:00+00:00", "1.jpg")
            conn = t.open_a_db(out / t.DB_NAME)
            conn.execute(
                "INSERT INTO files(path, sha256, name, size, kind, msg_id) "
                "VALUES(?,?,?,?,?,?)",
                (str(Path(rel)), "a" * 64, "1.jpg", 10, "photo", 1))
            conn.commit()
            targets = [{
                "id": 1, "name": "1.jpg", "size": 10, "rel_path": rel,
            }]
            e = t.estimate_download(targets, media, conn=conn)
            self.assertEqual(e["pending_files"], 0)
            self.assertEqual(e["skipped_files"], 1)
            # 强制覆盖时仍要重新下载
            e2 = t.estimate_download(targets, media, overwrite=True, conn=conn)
            self.assertEqual(e2["pending_files"], 1)
            conn.close()

    def test_rebucket_moves_files_and_updates_records(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td)
            (out / "media").mkdir()
            old_rel = str(Path("media") / "7_a.jpg")
            (out / old_rel).write_bytes(b"abc")
            conn = t.open_a_db(out / t.DB_NAME)
            conn.execute(
                "INSERT INTO files(sha256,path,name,size,mime,kind,msg_id,grouped_id,"
                "caption,date,mtime,indexed_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                ("b" * 64, old_rel, "a.jpg", 3, "image/jpeg", "photo", 7, None, "",
                 "2026-03-05T00:00:00+00:00", 0, "x"))
            conn.commit()
            conn.close()
            t.save_records(out / t.MESSAGES_NAME, {7: {
                "id": 7, "kind": "photo", "date": "2026-03-05T00:00:00+00:00",
                "caption": "", "tags": [], "grouped_id": None,
                "file": {"path": old_rel, "size": 3}}})

            summary = t.rebucket_media(out)
            new_rel = t.media_rel_path("2026-03-05T00:00:00+00:00", Path(old_rel).name)
            self.assertEqual(summary["moved"], 1)
            self.assertFalse((out / old_rel).exists())
            self.assertEqual((out / new_rel).read_bytes(), b"abc")

            conn = sqlite3.connect(out / t.DB_NAME)
            path = conn.execute("SELECT path FROM files WHERE msg_id=7").fetchone()[0]
            conn.close()
            self.assertEqual(path, new_rel)
            self.assertEqual(t.load_records(out / t.MESSAGES_NAME)[7]["file"]["path"], new_rel)

            again = t.rebucket_media(out)  # 可重复执行
            self.assertEqual((again["moved"], again["skipped"]), (0, 1))


class ConcurrencyGateTest(unittest.IsolatedAsyncioTestCase):
    """运行中调整并发上限：调大立刻放行，调小不打断在途任务。"""

    async def test_raise_limit_wakes_waiters(self):
        gate = t.ConcurrencyGate(1)
        peak = 0

        async def worker():
            nonlocal peak
            async with gate:
                peak = max(peak, gate.active)
                await asyncio.sleep(0.05)

        tasks = [asyncio.create_task(worker()) for _ in range(4)]
        await asyncio.sleep(0.01)
        self.assertEqual(gate.active, 1)  # 初始上限 1

        gate.set_limit(3)
        await asyncio.sleep(0.01)
        self.assertEqual(gate.active, 3)  # 调大后立刻补到 3

        await asyncio.gather(*tasks)
        self.assertEqual(gate.active, 0)
        self.assertLessEqual(peak, 3)

    async def test_lower_limit_keeps_active_tasks(self):
        gate = t.ConcurrencyGate(3)
        started = 0

        async def worker():
            nonlocal started
            async with gate:
                started += 1
                await asyncio.sleep(0.05)

        tasks = [asyncio.create_task(worker()) for _ in range(3)]
        await asyncio.sleep(0.01)
        self.assertEqual(started, 3)

        gate.set_limit(1)  # 调小：在途的 3 个继续跑，只是不再放行新的
        self.assertEqual(gate.active, 3)

        extra = asyncio.create_task(worker())
        await asyncio.sleep(0.01)
        self.assertEqual(started, 3)  # 新任务排队
        await asyncio.gather(*tasks)
        await extra  # 老任务结束后才轮到它
        self.assertEqual(started, 4)


class JobControlPauseTest(unittest.TestCase):
    """暂停 / 继续：全局与单条互斥关系，以及中止原因的优先级。"""

    def test_pause_all_and_single(self):
        c = t.JobControl()
        self.assertFalse(c.is_paused(1))
        c.pause(1)
        self.assertTrue(c.is_paused(1))
        self.assertFalse(c.is_paused(2))
        self.assertEqual(c.paused_ids, [1])
        c.pause()  # 全局暂停会清掉单条记录，避免恢复后残留
        self.assertTrue(c.paused_all)
        self.assertEqual(c.paused_ids, [])
        self.assertTrue(c.is_paused(2))
        c.resume()
        self.assertFalse(c.is_paused(2))

    def test_abort_reason_priority(self):
        c = t.JobControl()
        self.assertIsNone(c.abort_reason(1))
        c.pause(1)
        self.assertEqual(c.abort_reason(1), "pause")
        c.cancel(1)
        self.assertEqual(c.abort_reason(1), "cancel")  # 取消优先于暂停
        c.stop()
        self.assertEqual(c.abort_reason(1), "finish")  # 结束优先于取消

    def test_resume_single_keeps_others_paused(self):
        c = t.JobControl()
        c.pause(1)
        c.pause(2)
        c.resume(1)
        self.assertFalse(c.is_paused(1))
        self.assertTrue(c.is_paused(2))

    def test_request_retry_is_one_shot(self):
        c = t.JobControl()
        self.assertFalse(c.consume_retry())
        c.request_retry()
        self.assertTrue(c.consume_retry())
        self.assertFalse(c.consume_retry())


class ConnectionCountTest(unittest.TestCase):
    """下载连接数收敛到 1~MAX_CONNECTIONS。"""

    def test_clamp(self):
        self.assertEqual(t.connection_count(4), 4)
        self.assertEqual(t.connection_count("6"), 6)
        self.assertEqual(t.connection_count(0), 1)
        self.assertEqual(t.connection_count(99), t.MAX_CONNECTIONS)
        self.assertEqual(t.connection_count(None), t.DEFAULT_CONNECTIONS)
        self.assertEqual(t.connection_count("abc"), t.DEFAULT_CONNECTIONS)


class RetryDelayTest(unittest.IsolatedAsyncioTestCase):
    """重试轮间等待：立即重试可提前结束，结束任务返回 False。"""

    async def test_wake_ends_wait_early(self):
        c = t.JobControl()
        c.request_retry()
        started = time.monotonic()
        self.assertTrue(await t._wait_retry_delay(10, c))
        self.assertLess(time.monotonic() - started, 1)

    async def test_stop_returns_false(self):
        c = t.JobControl()
        c.stop()
        self.assertFalse(await t._wait_retry_delay(10, c))


class BuildRetryItemsTest(unittest.TestCase):
    """按失败记录重建重试条目：只取有落盘路径的文件，按时间升序。"""

    def test_rebuild_from_records(self):
        records = {
            2: {"id": 2, "date": "2026-12-02T00:00:00+00:00", "kind": "photo",
                "text": "", "grouped_id": None, "caption": "#b", "tags": ["b"],
                "file": {"path": "media/2.jpg", "name": "2.jpg", "mime": "image/jpeg",
                         "size": 20, "status": "failed"}},
            1: {"id": 1, "date": "2026-12-01T00:00:00+00:00", "kind": "video",
                "text": "", "grouped_id": None, "caption": "", "tags": [],
                "file": {"path": "media/1.mp4", "size": 10, "status": "failed"}},
            3: {"id": 3, "date": "2026-12-03T00:00:00+00:00", "kind": "text",
                "text": "hello", "grouped_id": None, "caption": "", "tags": [],
                "file": None},
        }
        items = t.build_retry_items(records, {1, 2, 3})
        self.assertEqual([it["id"] for it in items], [1, 2])  # 文本消息没有落盘路径，跳过
        self.assertEqual(items[0]["name"], "1.mp4")
        self.assertEqual(items[0]["rel_path"], "media/1.mp4")
        self.assertTrue(items[0]["keep"])
        self.assertEqual(items[1]["tags"], ["b"])
        self.assertEqual(items[1]["size"], 20)


class JobSpeedSnapshotTest(unittest.TestCase):
    """任务快照按 received 增量估算单项 / 总体速度与预计剩余时间。"""

    def test_speed_and_eta(self):
        import server

        job = server.Job()
        job.emit("plan", {"items": [
            {"id": 1, "name": "a.jpg", "kind": "photo", "size": 2000,
             "tags": [], "caption": "", "date": "2026-12-05T00:00:00+00:00",
             "rel_path": "media/a.jpg"},
            {"id": 2, "name": "b.jpg", "kind": "photo", "size": 1000,
             "tags": [], "caption": "", "date": "2026-12-05T00:00:01+00:00",
             "rel_path": "media/b.jpg"},
        ]})
        job.emit("file_start", {"id": 1})
        with mock.patch("server.time.monotonic", return_value=100.0):
            job.snapshot()  # 第一次快照只建立采样基准
        with mock.patch("server.time.monotonic", return_value=101.0):
            job.emit("file_progress", {"id": 1, "received": 500, "total": 2000})
            snap = job.snapshot()

        files = {f["id"]: f for f in snap["files"]}
        self.assertEqual(files[1]["speed"], 500)      # 1 秒下了 500B
        self.assertEqual(files[1]["eta"], 3)          # 剩余 1500B / 500B/s
        self.assertEqual(files[2]["speed"], 0)        # 未开始的文件没有速度
        self.assertIsNone(files[2]["eta"])
        self.assertEqual(snap["speed"], 500)
        self.assertEqual(snap["eta"], 5)              # 剩余 1500 + 1000 / 500
        self.assertEqual(snap["remaining"], 2)        # 一个下载中、一个等待

    def test_speed_decays_gradually_when_stalled(self):
        import server

        job = server.Job()
        job.emit("plan", {"items": [
            {"id": 1, "name": "a.jpg", "kind": "photo", "size": 2000,
             "tags": [], "caption": "", "date": "2026-12-05T00:00:00+00:00",
             "rel_path": "media/a.jpg"},
        ]})
        job.emit("file_start", {"id": 1})
        with mock.patch("server.time.monotonic", return_value=100.0):
            job.snapshot()
        with mock.patch("server.time.monotonic", return_value=101.0):
            job.emit("file_progress", {"id": 1, "received": 500, "total": 2000})
            job.snapshot()
        # 没有新数据：窗口平均下降，但不会一个快照就掉到 0
        with mock.patch("server.time.monotonic", return_value=102.0):
            snap = job.snapshot()
        speed = snap["files"][0]["speed"]
        self.assertGreater(speed, 0)
        self.assertLess(speed, 500)


class BackfillThumbsBoundaryTest(unittest.IsolatedAsyncioTestCase):
    """阶段 0 第 2 步边界：补图候选只读 A 库，且不得写 B 库任何列/文件。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.out = Path(self.tmp.name)
        (self.out / t.MEDIA_DIR_NAME).mkdir(parents=True, exist_ok=True)
        conn = t.open_a_db(self.out / t.DB_NAME)
        try:
            conn.execute(
                "INSERT INTO files(path, sha256, name, size, kind, msg_id, date) "
                "VALUES(?,?,?,?,?,?,?)",
                ("media/2026/01/v.mp4", "b" * 64, "v.mp4", 10, "video", 42,
                 "2026-01-01T00:00:00+00:00"))
            conn.commit()
        finally:
            conn.close()

    async def test_backfill_reads_a_only_and_never_creates_b(self):
        class _ThumbEngine:
            def __init__(self):
                self.calls = 0
                self.written = []

            async def get_messages(self, ids):
                return {}

            async def download_thumbnail(self, msg, thumbs_dir, sha, overwrite=False):
                self.calls += 1
                return False

        engine = _ThumbEngine()
        summary = await t.backfill_thumbs(engine, self.out)
        self.assertEqual(summary["total"], 1)
        self.assertEqual(summary["failed"], 1, "消息取不到且无本地文件 → 计失败")
        # 下载端补图不产生 B 库：媒体端才会创建 media.sqlite
        self.assertFalse((self.out / t.MEDIA_DB_NAME).exists(),
                         "下载端补图不得创建 media.sqlite")
        # A 库仍是身份表结构（无 thumb_state 等业务列）
        conn = sqlite3.connect(self.out / t.DB_NAME)
        try:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(files)")}
        finally:
            conn.close()
        self.assertNotIn("thumb_state", cols)


class TargetLibraryTest(unittest.TestCase):
    """阶段 0 第 4 步：下载端目标库由 --library / TARGET_LIBRARY 指定，
    不再由媒体端 libraries.json 的活跃库决定。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self._orig = mlib._TARGET_LIB
        self.addCleanup(setattr, mlib, "_TARGET_LIB", self._orig)

    def test_explicit_path_wins_without_reading_registry(self):
        mlib._TARGET_LIB = None
        target = Path(self.tmp.name) / "mylib"
        with mock.patch.object(mlib, "_load_registry",
                               side_effect=AssertionError("不应读 libraries.json")):
            lib = mlib.set_target_library(str(target))
        self.assertEqual(Path(lib["path"]), target.resolve())
        self.assertEqual(lib["id"], target.resolve().name)

        # 设定后 load_libraries / active_library 都只看这一个库
        libs, active = mlib.load_libraries()
        self.assertEqual(len(libs), 1)
        self.assertEqual(Path(libs[0]["path"]), target.resolve())
        self.assertEqual(active, lib["id"])
        self.assertEqual(Path(mlib.active_library()["path"]), target.resolve())

    def test_env_var_is_honoured(self):
        # server.main 用 os.environ.get("TARGET_LIBRARY") 作为 --library 默认值
        mlib._TARGET_LIB = None
        target = Path(self.tmp.name) / "envlib"
        with mock.patch.dict(os.environ, {"TARGET_LIBRARY": str(target)}):
            import server as srv
            args = srv._build_arg_parser().parse_args([])
        self.assertEqual(Path(args.library), target)

    def test_missing_spec_falls_back_with_warning(self):
        mlib._TARGET_LIB = None
        fake = [{"id": "x", "name": "某库", "path": str(Path(self.tmp.name) / "nope")}]
        with mock.patch.object(mlib, "_load_registry", return_value=(fake, "x")):
            lib = mlib.set_target_library(None)
        self.assertEqual(lib["name"], mlib.DEFAULT_LIBRARY_NAME)


class TaskStoreTest(unittest.TestCase):
    """下载任务持久化：创建、统计、重启后标记中断。"""

    def test_create_persist_and_mark_interrupted(self):
        import server as srv

        with tempfile.TemporaryDirectory() as td:
            orig_path, orig_tasks = srv.TASKS_PATH, srv._TASKS
            srv.TASKS_PATH = Path(td) / "tasks.json"
            srv._TASKS = None
            try:
                lib = {"id": "l1", "name": "测试库", "path": td}
                task = srv._task_create(
                    {"since": "2025-12-06", "until": "2026-12-06",
                     "only": ["photo", "video"], "concurrency": 4}, lib)
                self.assertIn("2025-12-06", task["name"])
                self.assertIn("2026-12-06", task["name"])

                srv._task_event(task["id"], "plan", {"items": [{}, {}]})
                srv._task_event(task["id"], "progress",
                                {"checked": 1, "total": 2, "downloaded": 1})
                views = srv._task_list("l1")
                self.assertEqual(views[0]["stats"]["total"], 2)
                self.assertEqual(views[0]["stats"]["checked"], 1)
                self.assertEqual(srv._task_list("other"), [])

                # 模拟进程重启：运行中的任务应变为「已中断」，且仍可读取
                srv._task_set_status(task["id"], "running")
                srv._TASKS = None
                views = srv._task_list()
                self.assertEqual(len(views), 1)
                self.assertEqual(views[0]["status"], "interrupted")
                self.assertEqual(views[0]["params"]["since"], "2025-12-06")
            finally:
                srv.TASKS_PATH, srv._TASKS = orig_path, orig_tasks

    def test_summary_updates_stats(self):
        import server as srv

        with tempfile.TemporaryDirectory() as td:
            orig_path, orig_tasks = srv.TASKS_PATH, srv._TASKS
            srv.TASKS_PATH = Path(td) / "tasks.json"
            srv._TASKS = None
            try:
                lib = {"id": "l1", "name": "测试库", "path": td}
                task = srv._task_create({}, lib)
                srv._task_event(task["id"], "summary", {
                    "files": 10, "downloaded": 7, "skipped": 2, "failed": 1,
                    "too_large": 0, "cancelled": 0, "unfinished": 0, "by_user": False,
                })
                view = srv._task_list()[0]
                self.assertEqual(view["status"], "done")
                self.assertEqual(view["stats"]["downloaded"], 7)
                self.assertEqual(view["stats"]["checked"], 10)
            finally:
                srv.TASKS_PATH, srv._TASKS = orig_path, orig_tasks


class StallCancelTest(unittest.IsolatedAsyncioTestCase):
    """停滞判定成立时要先 cancelDownload，保留残片，再抛 408。"""

    class _Engine:
        def __init__(self, file_id):
            self.file_id = file_id
            self.calls = []

        async def request(self, obj, timeout=60.0):
            self.calls.append(obj["@type"])
            if obj["@type"] == "downloadFile":
                return {"file": {"id": self.file_id, "local": {}}}
            return {"@type": "ok"}

    def _engine(self, file_id):
        eng = object.__new__(td.TDEngine)  # 绕过 __init__，避免抢 tdlib_db 锁
        fake = self._Engine(file_id)
        eng.request = fake.request
        eng._proxy_gen = 0
        eng._file_subs = {}
        import threading
        eng._file_subs_lock = threading.Lock()
        return eng, fake

    async def test_stall_cancels_before_raising(self):
        file_id = 4242

        class Msg:
            class file:
                id = file_id
                size = 1024

        eng, fake = self._engine(file_id)
        orig = td.STALL_TIMEOUT
        td.STALL_TIMEOUT = 0.2  # 一个 0.5s 等待周期后就判定停滞
        try:
            with mock.patch.object(td, "_unlink_local") as unlink:
                with self.assertRaises(td.TdError) as ctx:
                    await eng.download_file(Msg(), Path("nowhere.bin"))
        finally:
            td.STALL_TIMEOUT = orig
        self.assertEqual(ctx.exception.code, 408)
        self.assertIn("downloadFile", fake.calls)
        self.assertIn("cancelDownload", fake.calls, "停滞必须先取消 TDLib 后台下载")
        self.assertLess(fake.calls.index("cancelDownload"),
                        len(fake.calls), "取消应在抛错之前发出")
        unlink.assert_not_called()  # 保留本地残片，供续传

    async def test_cancel_failure_does_not_mask_408(self):
        file_id = 5353

        class Msg:
            class file:
                id = file_id
                size = 1024

        eng, fake = self._engine(file_id)

        async def request(obj, timeout=60.0):
            fake.calls.append(obj["@type"])
            if obj["@type"] == "downloadFile":
                return {"file": {"id": file_id, "local": {}}}
            if obj["@type"] == "cancelDownload":
                raise td.TdError(500, "cancel failed")
            return {"@type": "ok"}

        eng.request = request
        orig = td.STALL_TIMEOUT
        td.STALL_TIMEOUT = 0.2
        try:
            with self.assertRaises(td.TdError) as ctx:
                await eng.download_file(Msg(), Path("nowhere.bin"))
        finally:
            td.STALL_TIMEOUT = orig
        self.assertEqual(ctx.exception.code, 408)
        self.assertIn("cancelDownload", fake.calls)


class RetrySubrecordTest(unittest.TestCase):
    """黑名单转重试：父任务下追加子记录，父任务统计不被覆盖。"""

    def setUp(self):
        import server as srv
        self.srv = srv
        self._tmp = tempfile.TemporaryDirectory()
        self._orig = (srv.TASKS_PATH, srv._TASKS)
        srv.TASKS_PATH = Path(self._tmp.name) / "tasks.json"
        srv._TASKS = None

    def tearDown(self):
        self.srv.TASKS_PATH, self.srv._TASKS = self._orig
        self._tmp.cleanup()

    def _parent(self):
        return self.srv._task_create({}, {"id": "l1", "name": "库", "path": self._tmp.name})

    def test_events_write_subrecord_only(self):
        srv = self.srv
        parent = self._parent()
        srv._task_event(parent["id"], "summary", {
            "files": 3, "downloaded": 1, "skipped": 1, "failed": 1,
            "too_large": 0, "cancelled": 0, "unfinished": 0, "by_user": False,
        })
        before = dict(srv._task_list()[0]["stats"])

        retry_id = srv._retry_append(parent["id"], [11, 22])
        self.assertTrue(retry_id)
        view = srv._task_list()[0]
        self.assertEqual(len(view["retries"]), 1)
        self.assertEqual(view["retries"][0]["status"], "running")
        self.assertEqual(view["retries"][0]["msg_ids"], [11, 22])

        srv._retry_event(parent["id"], retry_id, "plan", {"items": [{}, {}]})
        srv._retry_event(parent["id"], retry_id, "progress", {
            "checked": 1, "total": 2, "downloaded": 1, "failed": 0,
            "skipped": 0, "too_large": 0, "cancelled": 0,
        })
        srv._retry_event(parent["id"], retry_id, "summary", {
            "files": 2, "downloaded": 2, "skipped": 0, "blacklisted": 0,
            "failed": 0, "too_large": 0, "cancelled": 0,
            "unfinished": 0, "by_user": False,
        })
        view = srv._task_list()[0]
        retry = view["retries"][0]
        self.assertEqual(retry["status"], "done")
        self.assertEqual(retry["stats"]["total"], 2)
        self.assertEqual(retry["stats"]["downloaded"], 2)
        self.assertEqual(retry["stats"]["checked"], 2)
        self.assertTrue(retry["finished_at"])
        self.assertIn("下载 2", retry["message"])
        # 父任务主统计与状态保持不变
        self.assertEqual(view["stats"], before)
        self.assertEqual(view["status"], "done")

    def test_persisted_after_reload(self):
        srv = self.srv
        parent = self._parent()
        retry_id = srv._retry_append(parent["id"], [7])
        srv._retry_event(parent["id"], retry_id, "progress",
                         {"checked": 1, "total": 1, "downloaded": 1})
        srv._TASKS = None  # 模拟重启
        view = srv._task_list()[0]
        self.assertEqual(view["retries"][0]["id"], retry_id)
        self.assertEqual(view["retries"][0]["stats"]["downloaded"], 1)

    def test_error_path_marks_subrecord(self):
        srv = self.srv
        parent = self._parent()
        retry_id = srv._retry_append(parent["id"], [9])
        srv._retry_set_status(parent["id"], retry_id, "error", "任务失败：boom")
        retry = srv._task_list()[0]["retries"][0]
        self.assertEqual(retry["status"], "error")
        self.assertEqual(retry["message"], "任务失败：boom")
        self.assertTrue(retry["finished_at"])

    def test_retrying_event_marks_subrecord(self):
        srv = self.srv
        parent = self._parent()
        retry_id = srv._retry_append(parent["id"], [9])
        srv._retry_event(parent["id"], retry_id, "retry_queue", {"count": 1})
        self.assertEqual(srv._task_list()[0]["retries"][0]["status"], "retrying")

    def test_missing_parent_is_ignored(self):
        srv = self.srv
        self.assertIsNone(srv._retry_append("nope", [1]))
        srv._retry_event("nope", "nope", "summary", {"files": 1})
        srv._retry_set_status("nope", "nope", "error", "x")
        self.assertEqual(srv._task_list(), [])


class _FakeFile:
    def __init__(self, name, size):
        self.name = name
        self.size = size
        self.mime_type = "image/jpeg"
        self.ext = ".jpg"


class _FakeMsg:
    def __init__(self, mid, dt, name, size, *, unique_id=None,
                 duration=None, width=None, height=None, kind="photo"):
        self.id = mid
        self.date = dt
        self.action = None
        self.message = ""
        self.grouped_id = None
        self.photo = object() if kind == "photo" else None
        self.video = object() if kind == "video" else None
        self.animation = object() if kind == "animation" else None
        self.sticker = object() if kind == "sticker" else None
        self.voice = object() if kind == "voice" else None
        self.audio = object() if kind == "audio" else None
        self.file = _FakeFile(name, size)
        # 判重相关字段：默认 None，不影响既有的分类/下载用例
        self.unique_id = unique_id
        self.duration = duration
        self.width = width
        self.height = height


class _FakeEngine:
    """模拟 td_engine.TDEngine 的接口（iter_history/get_messages/download_file）。"""

    def __init__(self, msgs):
        self.msgs = msgs

    async def iter_history(self, before_id=0):
        for msg in sorted(self.msgs, key=lambda m: -m.id):
            if before_id and msg.id >= before_id:
                continue
            yield msg

    async def get_messages(self, ids):
        want = set(ids or [])
        return {m.id: m for m in self.msgs if m.id in want}

    async def download_file(self, msg, target, on_progress=None, should_abort=None):
        # 内容随 msg.id 变化：内容哈希是第 5 层判重依据，同内容会被判为重复
        size = msg.file.size or 0
        seed = f"msg-{msg.id};".encode()
        data = (seed * (size // len(seed) + 1))[:size] if size else b""
        target.write_bytes(data)
        if on_progress:
            on_progress(len(data), len(data))
        return len(data)

    async def download_thumbnail(self, msg, dest_dir, sha):
        return False


class PauseFlowTest(unittest.IsolatedAsyncioTestCase):
    """用假 client 跑完整 execute_job，验证暂停会让文件重新排队、继续后补上下载。"""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.out_dir = Path(self._tmp.name)
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.msgs = [
            _FakeMsg(101 + i, base + timedelta(hours=i), f"f{i}.jpg", 16)
            for i in range(4)
        ]
        self.events: list[str] = []

    def tearDown(self):
        self._tmp.cleanup()

    def _emit(self, name, payload):
        self.events.append(name)

    def _start(self, control):
        return asyncio.create_task(t.execute_job(
            _FakeEngine(self.msgs), self.out_dir, only={"photo"},
            control=control, emit=self._emit, retry_failed=False,
        ))

    async def test_single_pause_is_queued_and_later_downloaded(self):
        control = t.JobControl()
        control.pause(103)  # 只暂停第三条
        task = self._start(control)
        for _ in range(60):
            if self.events.count("file_done") >= 3:
                break
            await asyncio.sleep(0.05)
        self.assertFalse(task.done(), "还有一条被暂停时任务不该结束")
        downloaded = list((self.out_dir / "media").rglob("*.jpg"))
        self.assertEqual(len(downloaded), 3, "暂停的文件不应下载")

        control.resume(103)
        summary = await asyncio.wait_for(task, timeout=10)
        self.assertEqual(summary["downloaded"], 4)
        self.assertEqual(summary["unfinished"], 0)
        self.assertEqual(len(list((self.out_dir / "media").rglob("*.jpg"))), 4)

    async def test_pause_all_then_resume_all(self):
        control = t.JobControl()
        control.pause()
        task = self._start(control)
        await asyncio.sleep(0.4)  # 扫描完成，进入等待
        self.assertFalse(task.done())
        self.assertEqual(self.events.count("file_start"), 0, "全暂停时不该开始下载")

        control.resume()
        summary = await asyncio.wait_for(task, timeout=10)
        self.assertEqual(summary["downloaded"], 4)
        self.assertEqual(summary["unfinished"], 0)


class IncrementalScanTest(unittest.IsolatedAsyncioTestCase):
    """--incremental：从新到旧扫，追平上次已入库的最大消息即停，只下新内容。"""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.out_dir = Path(self._tmp.name)
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        # 6 条，id 100..105，id 越大越新
        self.msgs = [
            _FakeMsg(100 + i, base + timedelta(hours=i), f"f{i}.jpg", 16)
            for i in range(6)
        ]

    def tearDown(self):
        self._tmp.cleanup()

    def _seed_known(self, known_ids):
        records = {i: {"id": i, "date": self.msgs[i - 100].date.isoformat(),
                       "kind": "photo"} for i in known_ids}
        t.save_records(self.out_dir / t.MESSAGES_NAME, records)

    async def test_stops_at_watermark(self):
        self._seed_known({100, 101})  # 水位 = 101
        summary = await t.execute_job(
            _FakeEngine(self.msgs), self.out_dir, only={"photo"},
            incremental=True, retry_failed=False, emit=lambda *a: None,
        )
        # 105..102 为新消息，扫到 101 追平水位即停
        self.assertEqual(summary["downloaded"], 4)

    async def test_hole_below_watermark_is_not_reached(self):
        self._seed_known({100, 102})  # 水位 = 102，101 为空洞
        summary = await t.execute_job(
            _FakeEngine(self.msgs), self.out_dir, only={"photo"},
            incremental=True, retry_failed=False, emit=lambda *a: None,
        )
        # 105/104/103 下载；102 追平即停，100、101 均未触达
        self.assertEqual(summary["downloaded"], 3)

    async def test_empty_library_scans_all(self):
        summary = await t.execute_job(
            _FakeEngine(self.msgs), self.out_dir, only={"photo"},
            incremental=True, retry_failed=False, emit=lambda *a: None,
        )
        self.assertEqual(summary["downloaded"], 6)

    async def test_without_incremental_scans_all(self):
        self._seed_known({100, 101})
        summary = await t.execute_job(
            _FakeEngine(self.msgs), self.out_dir, only={"photo"},
            retry_failed=False, emit=lambda *a: None,
        )
        self.assertEqual(summary["downloaded"], 6)


class RetryRequestTest(unittest.TestCase):
    """重试请求：单个记录 id，全部置标志，取走后清空。"""

    def test_take_requests(self):
        c = t.JobControl()
        self.assertEqual(c.take_retry_requests(), (False, set()))
        c.request_retry(7)
        self.assertEqual(c.take_retry_requests(), (False, {7}))
        self.assertEqual(c.take_retry_requests(), (False, set()))
        c.request_retry()
        self.assertTrue(c.take_retry_requests()[0])


class _FlakyEngine(_FakeEngine):
    """首个消息前三次下载失败（fetch 内部自带 3 次尝试）；另一条下载慢一些。"""

    def __init__(self, msgs):
        super().__init__(msgs)
        self.calls: dict[int, int] = {}

    async def download_file(self, msg, target, on_progress=None, should_abort=None):
        self.calls[msg.id] = self.calls.get(msg.id, 0) + 1
        if msg.id == 100 and self.calls[msg.id] <= 3:
            raise OSError("模拟下载失败")
        if msg.id == 101:
            await asyncio.sleep(0.6)
        return await super().download_file(msg, target, on_progress, should_abort)


class RunningRetryTest(unittest.IsolatedAsyncioTestCase):
    """首轮还在下载时点「重试」：失败文件应立即重新入队，不用等首轮结束。"""

    async def test_retry_requeues_failed_file_while_running(self):
        async def no_sleep(*_args, **_kwargs):
            return None

        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        msgs = [_FakeMsg(100, base, "a.jpg", 16), _FakeMsg(101, base + timedelta(hours=1), "b.jpg", 16)]
        engine = _FlakyEngine(msgs)
        done: list[dict] = []

        with tempfile.TemporaryDirectory() as tmpdir, \
                mock.patch.object(t, "_sleep_with_abort", no_sleep):
            control = t.JobControl()
            task = asyncio.create_task(t.execute_job(
                engine, Path(tmpdir), only={"photo"}, concurrency=1,
                stall_timeout=30, max_attempts=3,  # 固定参数，不受 config.json 影响
                fail_action="retry",  # 本用例验证重试路径，关闭默认的「失败拉黑」
                control=control, emit=lambda n, p: done.append({"event": n, **p}),
                retry_failed=False,
            ))
            for _ in range(100):
                if any(e["event"] == "file_done" and e.get("id") == 100
                       and e.get("status") == "failed" for e in done):
                    break
                await asyncio.sleep(0.02)
            self.assertFalse(task.done(), "首轮还在下载另一条")
            control.request_retry(100)  # 用户在任务运行中点了单条重试
            summary = await asyncio.wait_for(task, timeout=10)

        self.assertEqual(engine.calls.get(100), 4, "失败文件应在首轮内被重新下载")
        self.assertEqual(summary["downloaded"], 2)
        self.assertEqual(summary["failed"], 0)


class _BadFileEngine(_FakeEngine):
    """指定 id 的文件始终下载失败，其余正常；顺带记录每个文件被下载的次数。"""

    def __init__(self, msgs, bad_ids=()):
        super().__init__(msgs)
        self.bad = set(bad_ids)
        self.calls: dict[int, int] = {}

    async def download_file(self, msg, target, on_progress=None, should_abort=None):
        self.calls[msg.id] = self.calls.get(msg.id, 0) + 1
        if msg.id in self.bad:
            raise OSError("模拟夯住：无进度")
        return await super().download_file(msg, target, on_progress, should_abort)


class BlacklistFlowTest(unittest.IsolatedAsyncioTestCase):
    """任务级黑名单：失败耗尽即拉黑（与重试互斥）、命中即跳过、不跨任务。"""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.out_dir = Path(self._tmp.name)
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.msgs = [_FakeMsg(201, base, "bad.jpg", 16),
                     _FakeMsg(202, base + timedelta(hours=1), "ok.jpg", 16)]
        self.events: list[dict] = []

    def tearDown(self):
        self._tmp.cleanup()

    def _emit(self, name, payload):
        self.events.append({"event": name, **payload})

    async def _run(self, engine, *, fail_action="blacklist", control=None,
                   retry_failed=True):
        async def no_sleep(*_a, **_k):
            return None

        with mock.patch.object(t, "_sleep_with_abort", no_sleep):
            return await t.execute_job(
                engine, self.out_dir, only={"photo"}, concurrency=1,
                stall_timeout=10, max_attempts=2, fail_action=fail_action,
                control=control or t.JobControl(), emit=self._emit,
                retry_failed=retry_failed,
            )

    async def test_fail_action_blacklist_skips_retry(self):
        engine = _BadFileEngine(self.msgs, bad_ids={201})
        control = t.JobControl()
        summary = await self._run(engine, control=control)

        self.assertIn(201, control.blacklist_ids())
        self.assertEqual(summary["blacklisted"], 1)
        self.assertEqual(summary["failed"], 0, "拉黑后不再计入失败")
        self.assertEqual(summary["downloaded"], 1)
        self.assertEqual(summary["unfinished"], 0)
        self.assertEqual(engine.calls.get(201), 2, "只耗尽尝试次数，不进重试")
        self.assertTrue(any(e["event"] == "blacklisted" and e.get("ids") == [201]
                            for e in self.events))

    async def test_fail_action_retry_keeps_failed_status(self):
        engine = _BadFileEngine(self.msgs, bad_ids={201})
        control = t.JobControl()
        # 关闭重试阶段：只验证失败去向为 retry 时文件保持 failed、不拉黑
        summary = await self._run(engine, fail_action="retry", control=control,
                                  retry_failed=False)

        self.assertNotIn(201, control.blacklist_ids())
        self.assertEqual(engine.calls.get(201), 2, "按 max_attempts 尝试后结束")
        self.assertEqual(summary["failed"], 1)
        self.assertEqual(summary["blacklisted"], 0)

    async def test_blacklisted_file_is_not_downloaded(self):
        engine = _BadFileEngine(self.msgs)
        control = t.JobControl()
        control.blacklist(201)  # 续跑时从任务记录装回的黑名单
        summary = await self._run(engine, control=control)

        self.assertNotIn(201, engine.calls, "命中黑名单不应发起下载")
        self.assertEqual(summary["blacklisted"], 1)
        self.assertEqual(summary["downloaded"], 1)

    def test_estimate_excludes_blacklist(self):
        targets = [{"id": 201, "size": 16, "name": "bad.jpg", "rel_path": "media/bad.jpg"}]
        est = t.estimate_download(targets, self.out_dir / "media", skipped_ids={201})
        self.assertEqual(est["blacklist_files"], 1)
        self.assertEqual(est["pending_files"], 0, "黑名单不计入待下载量")


class InstanceLockTest(unittest.TestCase):
    """跨进程互斥（优化方案 C3）：同一个 tdlib_db 只允许一个 TDLib 实例。

    用操作系统文件锁实现：进程活着就持锁，退出/被 kill 由内核释放，
    所以「崩溃后留下死锁文件」不是问题；这里逐条验证这几点。
    """

    PROJECT = str(Path(__file__).resolve().parent.parent)

    def _child(self, path: Path, action: str) -> str:
        """在子进程里尝试抢锁：GOT 表示抢到（并按 action 处置），BUSY 表示被别人占着。"""
        script = (
            "import sys\n"
            f"sys.path.insert(0, {self.PROJECT!r})\n"
            "import time\n"
            "import td_engine as td\n"
            "try:\n"
            f"    lk = td.InstanceLock(r'{path}', 'child').acquire()\n"
            "except td.InstanceBusy as e:\n"
            "    print('BUSY', e.holder, flush=True)\n"
            "else:\n"
            "    print('GOT', flush=True)\n"
            + ("    time.sleep(60)\n" if action == "hold" else "    lk.release()\n")
        )
        out = subprocess.run([sys.executable, "-c", script],
                             capture_output=True, text=True, timeout=120)
        return (out.stdout or "").strip() + " " + (out.stderr or "").strip()
    def test_second_acquire_in_same_process_is_rejected(self):
        with tempfile.TemporaryDirectory() as td_:
            path = Path(td_) / "tdlib_db" / ".engine.lock"
            first = td.InstanceLock(path, "first").acquire()
            try:
                with self.assertRaises(td.InstanceBusy) as ctx:
                    td.InstanceLock(path, "second").acquire()
                self.assertIn(f"pid={os.getpid()}", ctx.exception.holder)
                self.assertIn("first", ctx.exception.holder)
                self.assertIn("只能有一个实例", str(ctx.exception))
            finally:
                first.release()
            # 释放后应能重新抢到（锁不会残留）
            td.InstanceLock(path, "third").acquire().release()

    def test_other_process_sees_busy_and_can_take_over_after_release(self):
        with tempfile.TemporaryDirectory() as td_:
            path = Path(td_) / ".engine.lock"
            holder = td.InstanceLock(path, "holder").acquire()
            try:
                out = self._child(path, "once")
                self.assertTrue(out.startswith("BUSY"), out)
                self.assertIn(f"pid={os.getpid()}", out)  # 能报出是谁占着
            finally:
                holder.release()
            self.assertTrue(self._child(path, "once").startswith("GOT"))

    def test_lock_released_when_process_is_killed(self):
        """被 kill（不是正常退出）时内核会回收句柄，锁自动释放，无需人工删文件。"""
        with tempfile.TemporaryDirectory() as td_:
            path = Path(td_) / ".engine.lock"
            script = (
                "import sys\n"
                f"sys.path.insert(0, {self.PROJECT!r})\n"
                "import time\n"
                "import td_engine as td\n"
                f"lk = td.InstanceLock(r'{path}', 'child').acquire()\n"
                "print('GOT', flush=True)\n"
                "time.sleep(60)\n"
            )
            proc = subprocess.Popen([sys.executable, "-c", script],
                                    stdout=subprocess.PIPE, text=True)
            try:
                self.assertEqual(proc.stdout.readline().strip(), "GOT")
                # 子进程持锁期间，本进程抢不到
                with self.assertRaises(td.InstanceBusy):
                    td.InstanceLock(path, "parent").acquire()
                proc.kill()
                proc.wait(timeout=30)
                # 子进程被强杀后锁应已释放
                td.InstanceLock(path, "parent").acquire().release()
            finally:
                if proc.poll() is None:
                    proc.kill()
                proc.stdout.close()


class WatchSaveTest(unittest.TestCase):
    """采集配置保存：必须先检测通过才落盘，force 可以强行保存，落盘后热重启监听。"""

    def _probe(self, ok=True, title="班级", chat_id=-1001234567890,
               sender_input="5755908675"):
        return {
            "ok": ok, "error": None if ok else "管理员 Banji：不是管理员",
            "input": {"target": str(chat_id), "senders": [sender_input]},
            "chat": {"id": chat_id, "title": title, "type": "chatTypeSupergroup",
                     "is_supergroup": True, "member_count": 42,
                     "username": "banji_group", "protected": False},
            "latest": None,
            "senders": [{"input": sender_input, "user_id": 5755908675,
                         "name": "Banji", "username": "Banji8", "status": "管理员",
                         "is_admin": True, "can_delete_messages": True,
                         "can_post_messages": True, "error": None}],
            "checks": [], "warnings": [],
        }

    def _call(self, body, probe):
        import server as srv

        saved = {}

        def fake_save(cfg):
            saved.update(cfg)

        with mock.patch.object(srv, "watch_probe", lambda _b: probe), \
             mock.patch.object(srv, "reload_watch_listener",
                               lambda: {"running": True, "hosted": True}), \
             mock.patch.object(t, "load_config", lambda: {"watch": {"enabled": True}}), \
             mock.patch.object(t, "save_config", fake_save):
            data, status = srv.watch_save(body)
        return data, status, saved

    def test_saves_only_after_probe_passes(self):
        data, status, saved = self._call({"target": "班级群", "senders": "5755908675"},
                                         self._probe())
        self.assertEqual(status, 200, data)
        section = saved["watch"]
        self.assertEqual(section["target_chat_id"], -1001234567890)
        self.assertEqual(section["target_title"], "班级")
        self.assertEqual(section["sender_allow"], [5755908675])
        self.assertEqual(section["sender_labels"], {"5755908675": "5755908675"})
        self.assertTrue(section["enabled"])   # 未传 enabled 时保留原值
        self.assertTrue(data["listener"]["running"])

    def test_sender_label_keeps_typed_username(self):
        data, status, saved = self._call({"target": "班级群", "senders": "@abc"},
                                         self._probe(sender_input="@abc"))
        self.assertEqual(status, 200, data)
        self.assertEqual(saved["watch"]["sender_labels"], {"5755908675": "@abc"})

    def test_failed_probe_blocks_save(self):
        data, status, saved = self._call({"target": "-1001234567890",
                                          "senders": "5755908675"},
                                         self._probe(ok=False))
        self.assertEqual(status, 400)
        self.assertFalse(data["ok"])
        self.assertEqual(saved, {})           # 没通过就不许写盘

    def test_force_saves_anyway(self):
        data, status, saved = self._call({"target": "-1001234567890",
                                          "senders": "5755908675", "force": True},
                                         self._probe(ok=False))
        self.assertEqual(status, 200, data)
        self.assertEqual(saved["watch"]["target_chat_id"], -1001234567890)

    def test_dry_run_flag_persisted(self):
        _, status, saved = self._call({"target": "-1001234567890",
                                       "senders": "5755908675",
                                       "dry_run": True}, self._probe())
        self.assertEqual(status, 200)
        self.assertTrue(saved["watch"]["dry_run"])


class DownloadParamsTest(unittest.TestCase):
    """下载参数：默认值、越界钳制、非法回退、持久化与热应用。"""

    def setUp(self):
        self._stall = td.STALL_TIMEOUT
        self._tries = t.FETCH_MAX_ATTEMPTS

    def tearDown(self):
        td.STALL_TIMEOUT = self._stall
        t.FETCH_MAX_ATTEMPTS = self._tries

    def test_defaults_when_empty(self):
        p = t.normalize_download_params(base={})
        self.assertEqual(p["stall_timeout"], 60.0)
        self.assertEqual(p["max_attempts"], 2)

    def test_clamps_out_of_range(self):
        hi = t.normalize_download_params(99999, 99, base={})
        self.assertEqual(hi["stall_timeout"], td.STALL_MAX)
        self.assertEqual(hi["max_attempts"], t.FETCH_ATTEMPTS_MAX)
        lo = t.normalize_download_params(1, 0, base={})
        self.assertEqual(lo["stall_timeout"], td.STALL_MIN)
        self.assertEqual(lo["max_attempts"], t.FETCH_ATTEMPTS_MIN)

    def test_invalid_falls_back_and_keeps_base(self):
        # stall 非法回退默认；max_attempts 未传则沿用 base（config）里的值
        p = t.normalize_download_params("abc", None,
                                        base={"download": {"max_attempts": 5}})
        self.assertEqual(p["stall_timeout"], 60.0)
        self.assertEqual(p["max_attempts"], 5)

    def test_apply_updates_runtime(self):
        t.apply_download_params({"download": {"stall_timeout": 120, "max_attempts": 5}})
        self.assertEqual(td.get_stall_timeout(), 120.0)
        self.assertEqual(t.get_fetch_max_attempts(), 5)

    def test_config_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            with mock.patch.object(t, "CONFIG_PATH", path):
                t.save_config({"download": {"stall_timeout": 60, "max_attempts": 2}})
                got = t.load_config()
        self.assertEqual(got["download"], {"stall_timeout": 60, "max_attempts": 2})


class FetchAttemptsTest(unittest.TestCase):
    """fetch 在 attempts=None 时每轮读取全局 FETCH_MAX_ATTEMPTS。"""

    class _FailEngine:
        def __init__(self):
            self.calls = 0

        async def download_file(self, msg, target, on_progress=None, should_abort=None):
            self.calls += 1
            raise RuntimeError("boom")

    def setUp(self):
        self._tries = t.FETCH_MAX_ATTEMPTS

    def tearDown(self):
        t.FETCH_MAX_ATTEMPTS = self._tries

    def test_reads_global_limit(self):
        t.FETCH_MAX_ATTEMPTS = 1  # 1 次即耗尽，避免退避等待
        eng = self._FailEngine()
        status, err, used, _ = asyncio.run(t.fetch(eng, object(), Path("x")))
        self.assertEqual(status, "failed")
        self.assertEqual(used, 1)
        self.assertEqual(eng.calls, 1)
        self.assertEqual(err, "boom")

    def test_explicit_attempts_override_global(self):
        t.FETCH_MAX_ATTEMPTS = 5
        eng = self._FailEngine()
        status, _, used, _ = asyncio.run(
            t.fetch(eng, object(), Path("x"), attempts=1))
        self.assertEqual(status, "failed")
        self.assertEqual(used, 1)
        self.assertEqual(eng.calls, 1)


class TaskDownloadParamsTest(unittest.TestCase):
    """并发/停滞/尝试三项共用同一份任务快照，运行中改值写回快照。"""

    def setUp(self):
        self._stall = td.STALL_TIMEOUT
        self._tries = t.FETCH_MAX_ATTEMPTS

    def tearDown(self):
        td.STALL_TIMEOUT = self._stall
        t.FETCH_MAX_ATTEMPTS = self._tries

    @staticmethod
    def _tasks_tmp():
        import server as srv
        tmp = tempfile.TemporaryDirectory()
        orig = (srv.TASKS_PATH, srv._TASKS)
        srv.TASKS_PATH = Path(tmp.name) / "tasks.json"
        srv._TASKS = None
        return srv, tmp, orig

    @staticmethod
    def _tasks_restore(srv, tmp, orig):
        srv.TASKS_PATH, srv._TASKS = orig
        tmp.cleanup()

    def test_task_snapshot_persists_all_three(self):
        srv, tmp, orig = self._tasks_tmp()
        try:
            body = {"concurrency": 7, "stall_timeout": 90, "max_attempts": 4}
            body.update(srv.parse_job_params(body, cfg={"download": {}}))
            task = srv._task_create(body, {"id": "l1", "name": "测试库", "path": tmp.name})
            srv._TASKS = None  # 模拟进程重启
            view = srv._task_find(task["id"])
            self.assertEqual(view["params"]["concurrency"], 7)
            self.assertEqual(view["params"]["stall_timeout"], 90.0)
            self.assertEqual(view["params"]["max_attempts"], 4)
            self.assertEqual(
                srv.parse_job_params(view["params"], cfg={"download": {}}),
                {"concurrency": 7, "stall_timeout": 90.0, "max_attempts": 4,
                 "fail_action": "blacklist"})
        finally:
            self._tasks_restore(srv, tmp, orig)

    def test_hot_change_writes_back_to_task_snapshot(self):
        srv, tmp, orig = self._tasks_tmp()
        try:
            task = srv._task_create({"concurrency": 4},
                                    {"id": "l1", "name": "测试库", "path": tmp.name})
            srv._task_set_params(task["id"], {"stall_timeout": 120, "max_attempts": 5})
            srv._task_set_params(task["id"], {"concurrency": 9})
            srv._TASKS = None
            params = srv._task_find(task["id"])["params"]
            self.assertEqual(params, {"concurrency": 9, "stall_timeout": 120,
                                      "max_attempts": 5})
        finally:
            self._tasks_restore(srv, tmp, orig)

    def test_job_snapshot_exposes_params(self):
        import server as srv
        try:
            srv.JOB.reset("running")
            srv.JOB.concurrency = 6
            srv.JOB.stall_timeout = 45.0
            srv.JOB.max_attempts = 2
            snap = srv.JOB.snapshot()
            self.assertEqual(snap["concurrency"], 6)
            self.assertEqual(snap["stall_timeout"], 45.0)
            self.assertEqual(snap["max_attempts"], 2)
        finally:
            srv.JOB.reset("idle")

    def test_task_params_override_config_runtime(self):
        applied = t.apply_download_params(
            {"download": {"stall_timeout": 60, "max_attempts": 1}},
            stall_timeout=150, max_attempts=6)
        self.assertEqual(applied, {"stall_timeout": 150.0, "max_attempts": 6})
        self.assertEqual(td.get_stall_timeout(), 150.0)
        self.assertEqual(t.get_fetch_max_attempts(), 6)


class DedupTestBase(unittest.IsolatedAsyncioTestCase):
    """判重测试基座：tmp 库 + 计数下载引擎 + 直接播种 files 行。"""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.out_dir = Path(self._tmp.name)
        self.media = self.out_dir / t.MEDIA_DIR_NAME
        self.media.mkdir(parents=True, exist_ok=True)
        self.conn = t.open_a_db(self.out_dir / t.DB_NAME)
        self.downloads = 0

    def tearDown(self):
        self.conn.close()
        self._tmp.cleanup()

    def _engine(self, msgs):
        outer = self

        class _CountingEngine(_FakeEngine):
            async def download_file(self, msg, target, on_progress=None, should_abort=None):
                outer.downloads += 1
                return await super().download_file(msg, target, on_progress, should_abort)

        return _CountingEngine(msgs)

    def _seed(self, *, mid, path, sha, size=16, kind="photo",
              unique_id=None, name=None, duration=None, width=None, height=None,
              make_file=False):
        """往 files 表插一行；make_file=True 时在盘上造出该文件（内容 b'x'*size）。

        A 库只有身份/元数据列：行存在且文件不在盘即「已归档」（§2.1 规则 1/2）。
        """
        if make_file:
            full = self.out_dir / path
            full.parent.mkdir(parents=True, exist_ok=True)
            full.write_bytes(b"x" * size)
        self.conn.execute(
            "INSERT OR REPLACE INTO files(sha256,path,name,size,duration,mime,kind,msg_id,"
            "width,height,remote_unique_id) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (sha, path, name, size, duration, "image/jpeg", kind, mid,
             width, height, unique_id))
        self.conn.commit()

    async def _run(self, msgs, **kwargs):
        kwargs.setdefault("only", {"photo"})
        kwargs.setdefault("retry_failed", False)
        return await t.execute_job(
            self._engine(msgs), self.out_dir, emit=lambda *a: None, **kwargs)

    async def _run_with_content(self, msgs, data: bytes, **kwargs):
        """和 _run 一样，但下载出来的文件内容固定为 data（用于第 5 层 sha 判重）。"""
        outer = self

        class _FixedEngine(_FakeEngine):
            async def download_file(self, msg, target, on_progress=None, should_abort=None):
                outer.downloads += 1
                target.write_bytes(data)
                if on_progress:
                    on_progress(len(data), len(data))
                return len(data)

        kwargs.setdefault("only", {"photo"})
        kwargs.setdefault("retry_failed", False)
        return await t.execute_job(
            _FixedEngine(msgs), self.out_dir, emit=lambda *a: None, **kwargs)

    def _row(self, path):
        # 入库路径用 os 原生分隔符（Windows 为反斜杠），两种写法都查一遍
        p = str(Path(path))
        return self.conn.execute(
            "SELECT sha256, msg_id FROM files WHERE path=? OR path=?",
            (p, path)).fetchone()


class DedupFlowTest(DedupTestBase):
    """第 2/3 层判重三分支的端到端行为（process_file 自查询）。"""

    async def test_unique_id_clone_no_fetch_no_ghost(self):
        # 核心用例：全新重复消息命中第 2 层 → 硬链接克隆，不下载且确实落库
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        sha = "a" * 64
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha=sha,
                   unique_id="U1", make_file=True)
        msg = _FakeMsg(101, base, "b.jpg", 16, unique_id="U1")
        summary = await self._run([msg])
        self.assertEqual(self.downloads, 0, "命中第 2 层不得触发网络下载")
        self.assertEqual(summary["downloaded"], 0)
        self.assertEqual(summary["skipped"], 1)
        self.assertEqual(summary["dedup_pre"], 1, "下载前克隆命中归入前段判重")
        self.assertEqual(summary["dedup_post"], 0)
        row = self._row("media/2026/01/101_b.jpg")
        self.assertIsNotNone(row, "克隆后必须落库，不能出现幽灵记录")
        self.assertEqual(row[0], sha)
        self.assertEqual(row[1], 101)
        # 两个 path 是同一份内容的硬链接
        src = self.out_dir / "media/2026/01/100_a.jpg"
        dst = self.out_dir / "media/2026/01/101_b.jpg"
        self.assertEqual(src.stat().st_ino, dst.stat().st_ino)

    async def test_unique_id_cold_marks_archived_no_row(self):
        # 命中行已归档（A 有记录、文件不在盘）：status=archived，不落库、不下载
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha="b" * 64,
                   unique_id="U1")  # 文件不在盘
        msg = _FakeMsg(101, base, "b.jpg", 16, unique_id="U1")
        summary = await self._run([msg])
        self.assertEqual(self.downloads, 0)
        self.assertEqual(summary["skipped"], 1)
        self.assertIsNone(self._row("media/2026/01/101_b.jpg"),
                          "归档命中不落库，经原行还原查看")
        # 原行仍在（文件不在盘，仍视为归档）
        self.assertIsNotNone(self._row("media/2026/01/100_a.jpg"))

    async def test_a_record_missing_file_still_skips(self):
        # A 有记录但源被手工删：按契约仍视为已归档（A 记录即「下过」），不重下；
        # 文件可由媒体端从冷归档还原。
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha="c" * 64,
                   unique_id="U1")  # 未 make_file，源缺失
        msg = _FakeMsg(101, base, "b.jpg", 16, unique_id="U1")
        summary = await self._run([msg])
        self.assertEqual(self.downloads, 0, "A 有记录即跳过，不因本地缺文件重下")
        self.assertEqual(summary["skipped"], 1)
        self.assertIsNone(self._row("media/2026/01/101_b.jpg"))

    async def test_clone_source_aggregated_by_sha(self):
        # 命中行 local 但源缺失，同 sha 另一行 local 且在盘 → 用该行克隆，不下载
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        sha = "d" * 64
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha=sha,
                   unique_id="U1")  # 源缺失
        self._seed(mid=150, path="media/2026/01/150_old.jpg", sha=sha,
                   make_file=True)  # 同 sha，另一行在盘
        msg = _FakeMsg(101, base, "b.jpg", 16, unique_id="U1")
        summary = await self._run([msg])
        self.assertEqual(self.downloads, 0, "同 sha 有在盘副本应克隆而非下载")
        self.assertEqual(summary["skipped"], 1)
        self.assertIsNotNone(self._row("media/2026/01/101_b.jpg"))

    async def test_no_media_produces_no_media_row(self):
        # no_media=True 时命中第 2 层也不得凭空产生媒体行
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha="e" * 64,
                   unique_id="U1", make_file=True)
        msg = _FakeMsg(101, base, "b.jpg", 16, unique_id="U1")
        await self._run([msg], no_media=True)
        self.assertEqual(self.downloads, 0)
        self.assertIsNone(self._row("media/2026/01/101_b.jpg"),
                          "no_media 下不得产生媒体行")

    async def test_clone_bypasses_too_large(self):
        # 克隆是硬链接，应绕过 too_large 拦截
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        sha = "f" * 64
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha=sha,
                   unique_id="U1", make_file=True)
        msg = _FakeMsg(101, base, "b.jpg", 16, unique_id="U1")
        summary = await self._run([msg], max_size_mb=0.000001)  # ~1 字节上限
        self.assertEqual(self.downloads, 0, "克隆不应被 too_large 挡")
        self.assertIsNotNone(self._row("media/2026/01/101_b.jpg"))
        self.assertEqual(summary["too_large"], 0)

    async def test_fingerprint_hit_without_unique_id(self):
        # unique_id 为空 → 落第 3 层复合指纹，六元组含 kind 命中 → 克隆。
        # 照片 file_name 为 NULL（真实数据如此），靠 kind+size+宽高命中。
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        sha = "1" * 64
        self._seed(mid=100, path="media/2026/01/100.jpg", sha=sha,
                   kind="photo", name=None, width=100, height=100, make_file=True)
        msg = _FakeMsg(101, base, None, 16, unique_id=None,
                       width=100, height=100, kind="photo")
        summary = await self._run([msg])
        self.assertEqual(self.downloads, 0, "指纹命中应克隆不下载")
        self.assertEqual(summary["skipped"], 1)
        self.assertIsNotNone(self._row("media/2026/01/101.jpg"))

    async def test_sticker_not_in_fingerprint_layer(self):
        # 贴纸退出指纹层：同 kind 同 size 也不得误判 → 正常下载
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self._seed(mid=100, path="media/2026/01/100_s.jpg", sha="2" * 64,
                   kind="sticker", make_file=True)
        msg = _FakeMsg(101, base, "s.jpg", 16, unique_id=None, kind="sticker")
        summary = await self._run([msg], only={"sticker"})
        self.assertEqual(self.downloads, 1, "贴纸不进指纹层，应正常下载")
        self.assertEqual(summary["downloaded"], 1)

    async def test_overwrite_penetrates_all_layers(self):
        # overwrite=True 穿透第 2/3/4 层，真下载
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha="3" * 64,
                   unique_id="U1", make_file=True)
        msg = _FakeMsg(101, base, "b.jpg", 16, unique_id="U1")
        summary = await self._run([msg], overwrite=True)
        self.assertEqual(self.downloads, 1, "overwrite 必须真下载")
        self.assertEqual(summary["downloaded"], 1)

    async def test_sha_hit_after_download_counts_as_dedup(self):
        # 第 5 层：uid/指纹都没命中（真下载了），但下载完算出的 sha 与库内已有内容相同
        # → 合并成硬链接、改判 exists 并计入 deduped
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        data = b"same-content-by-bytes"
        sha = hashlib.sha256(data).hexdigest()
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha=sha,
                   size=len(data), make_file=True)
        msg = _FakeMsg(101, base, "b.jpg", len(data), unique_id="U2")
        summary = await self._run_with_content([msg], data)
        self.assertEqual(self.downloads, 1, "前四层都不命中 → 必须真下载")
        self.assertEqual(summary["downloaded"], 0, "内容重复应改判为已存在")
        self.assertEqual(summary["skipped"], 1)
        self.assertEqual(summary["deduped"], 1, "下载后 sha 命中应计入 hash 判重")
        self.assertEqual(summary["dedup_post"], 1, "下载后 sha 命中归入后段判重")
        self.assertEqual(summary["dedup_pre"], 0)
        row = self._row("media/2026/01/101_b.jpg")
        self.assertIsNotNone(row, "改判后记录仍按本 msg_id 保留")
        self.assertEqual(row[0], sha)
        self.assertEqual(
            (self.out_dir / "media/2026/01/100_a.jpg").stat().st_ino,
            (self.out_dir / "media/2026/01/101_b.jpg").stat().st_ino,
            "同内容应在磁盘上合并成同一 inode")

    async def test_sha_miss_stays_downloaded(self):
        # 内容不同 → 保持 downloaded，不计入判重
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        data = b"brand-new-content"
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha="9" * 64,
                   size=len(data), make_file=True)
        msg = _FakeMsg(101, base, "b.jpg", len(data), unique_id="U2")
        summary = await self._run_with_content([msg], data)
        self.assertEqual(summary["downloaded"], 1)
        self.assertEqual(summary["deduped"], 0)

    async def test_sha_hit_ignored_on_overwrite(self):
        # overwrite 时用户主动重下，即便内容重复也不得改判成 exists
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        data = b"overwrite-same-content"
        sha = hashlib.sha256(data).hexdigest()
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha=sha,
                   size=len(data), make_file=True)
        msg = _FakeMsg(101, base, "b.jpg", len(data), unique_id="U2")
        summary = await self._run_with_content([msg], data, overwrite=True)
        self.assertEqual(summary["downloaded"], 1, "overwrite 不改判")
        self.assertEqual(summary["deduped"], 0)

    async def test_clone_uses_sha_hint_without_rehash(self):
        # 克隆分支的 sha_hint：index_file 不应重读全文件哈希
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        sha = "4" * 64
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha=sha,
                   unique_id="U1", make_file=True)
        msg = _FakeMsg(101, base, "b.jpg", 16, unique_id="U1")

        def boom(_path):
            raise AssertionError("克隆分支不应重算全文件哈希")

        with mock.patch.object(t, "sha256_file", boom):
            await self._run([msg])
        row = self._row("media/2026/01/101_b.jpg")
        self.assertIsNotNone(row)
        self.assertEqual(row[0], sha, "行 sha 应等于命中行 sha（来自 sha_hint）")


class DedupUnitTest(DedupTestBase):
    """lookup_duplicate / resolve_duplicate / estimate_download 的口径一致性。"""

    def test_lookup_by_unique_id_prefers_unique(self):
        self._seed(mid=100, path="media/a.jpg", sha="5" * 64, unique_id="U1")
        hit = t.lookup_duplicate(self.conn, {
            "remote_unique_id": "U1", "rel_path": "media/b.jpg"})
        self.assertIsNotNone(hit)
        self.assertEqual(hit["sha"], "5" * 64)
        self.assertEqual([r[0] for r in hit["rows"]], ["media/a.jpg"])

    def test_lookup_excludes_self_path(self):
        self._seed(mid=100, path="media/a.jpg", sha="5" * 64, unique_id="U1")
        hit = t.lookup_duplicate(self.conn, {
            "remote_unique_id": "U1", "rel_path": "media/a.jpg"})
        self.assertIsNone(hit, "同一 path 不应命中自己")

    def test_lookup_miss_when_kind_not_in_fingerprint(self):
        self._seed(mid=100, path="media/s.jpg", sha="6" * 64, kind="sticker")
        hit = t.lookup_duplicate(self.conn, {
            "kind": "sticker", "size": 16, "rel_path": "media/t.jpg"})
        self.assertIsNone(hit)

    def test_estimate_counts_clone_as_skipped(self):
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha="7" * 64,
                   unique_id="U1", make_file=True)
        it = {"id": 101, "size": 16, "rel_path": "media/2026/01/101_b.jpg",
              "remote_unique_id": "U1", "kind": "photo", "file_name": "b.jpg",
              "name": "101_b.jpg", "width": None, "height": None, "duration": None}
        est = t.estimate_download([it], self.media, conn=self.conn)
        self.assertEqual(est["pending_files"], 0)
        self.assertEqual(est["skipped_files"], 1)

    def test_estimate_counts_cold_as_archived(self):
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha="8" * 64,
                   unique_id="U1")  # 文件不在盘 → 已归档
        it = {"id": 101, "size": 16, "rel_path": "media/2026/01/101_b.jpg",
              "remote_unique_id": "U1", "kind": "photo", "file_name": "b.jpg",
              "name": "101_b.jpg", "width": None, "height": None, "duration": None}
        est = t.estimate_download([it], self.media, conn=self.conn)
        self.assertEqual(est["pending_files"], 0)
        self.assertEqual(est["archived_files"], 1)

    def test_build_retry_items_keeps_dedup_fields(self):
        records = {101: {
            "id": 101, "date": "2026-01-01T00:00:00+00:00", "kind": "photo",
            "remote_unique_id": "U1", "width": 100, "height": 100, "duration": 5,
            "file": {"path": "media/2026/01/101_b.jpg", "name": "b.jpg",
                     "size": 16, "mime": "image/jpeg"},
        }}
        items = t.build_retry_items(records, {101})
        self.assertEqual(len(items), 1)
        it = items[0]
        self.assertEqual(it["remote_unique_id"], "U1")
        self.assertEqual(it["width"], 100)
        self.assertEqual(it["height"], 100)
        self.assertEqual(it["duration"], 5)
        self.assertEqual(it["file_name"], "b.jpg")

    async def test_retry_path_uses_unique_id(self):
        # 重试路径（不扫描）也能凭 records 的 unique_id 命中第 2 层 → 克隆不下载
        sha = "9" * 64
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha=sha,
                   unique_id="U1", make_file=True)
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        msg = _FakeMsg(101, base, "b.jpg", 16, unique_id="U1")
        records = {101: {
            "id": 101, "date": base.isoformat(), "kind": "photo",
            "remote_unique_id": "U1",
            "file": {"path": "media/2026/01/101_b.jpg", "name": "b.jpg",
                     "size": 16, "mime": "image/jpeg", "status": "failed"},
        }}
        t.save_records(self.out_dir / t.MESSAGES_NAME, records)
        summary = await self._run([msg], retry_ids={101})
        self.assertEqual(self.downloads, 0, "重试路径应凭 unique_id 克隆，不下载")
        self.assertIsNotNone(self._row("media/2026/01/101_b.jpg"))

    def test_backfill_unique_ids_from_snapshot(self):
        # 从 raw_messages.jsonl.gz 按 msg_id 提取 unique_id 回填，无需登录/下载
        import gzip
        import json as _json
        # 播种一行缺 unique_id 的媒体记录
        self._seed(mid=100, path="media/2026/01/100_a.jpg", sha="a" * 64,
                   unique_id=None, make_file=True)
        raw = {
            "id": 100, "date": 1700000000,
            "content": {"@type": "messageVideo", "video": {
                "video": {"id": 1, "size": 16, "remote": {"unique_id": "UABC"}},
                "file_name": "a.mp4", "duration": 5, "width": 100, "height": 100,
            }},
        }
        raw_path = self.out_dir / t.RAW_MESSAGES_NAME
        with gzip.open(raw_path, "wt", encoding="utf-8") as fh:
            fh.write(_json.dumps({"id": 100, "raw": raw}, ensure_ascii=False) + "\n")
        # 另插一条 text 行（msg_id 无文件）确认被跳过不报错
        self.conn.execute(
            "INSERT OR REPLACE INTO files(sha256,path,size,kind,msg_id) "
            "VALUES(?,?,?,?,?)", ("t" * 64, "media/x.txt", 3, "text", 200))
        self.conn.commit()
        self.conn.close()
        summary = t.backfill_unique_ids(self.out_dir)
        self.assertGreaterEqual(summary["done"], 1)
        self.conn = t.open_a_db(self.out_dir / t.DB_NAME)  # 重开供 tearDown 关闭
        row = self.conn.execute(
            "SELECT remote_unique_id FROM files WHERE msg_id=100").fetchone()
        self.assertEqual(row[0], "UABC")

    def test_read_raw_snapshot_skips_corrupt_member(self):
        # 多 member gzip 中间夹坏段：后面的 member 仍要能读出来（强停留下的截断段）
        import gzip
        import io
        import json as _json

        def _member(mid):
            buf = io.BytesIO()
            with gzip.GzipFile(fileobj=buf, mode="wb") as fh:
                fh.write((_json.dumps({"id": mid, "raw": {"id": mid}}) + "\n").encode())
            return buf.getvalue()

        path = self.out_dir / "raw_broken.jsonl.gz"
        # 1f 8b 08 + 全零头：header 可过、deflate 块非法，解压必抛 zlib.error
        path.write_bytes(_member(1) + b"\x1f\x8b\x08" + b"\x00" * 40 + _member(2))
        warns = []
        ids = [_json.loads(line)["id"]
               for line in t.read_raw_snapshot(path, warn=warns.append)]
        self.assertEqual(ids, [1, 2])
        self.assertEqual(len(warns), 1)
        self.assertGreaterEqual(warns[0]["bad_segments"], 1)

    def test_backfill_survives_corrupt_snapshot(self):
        # 端到端：坏段在中间时，坏段前后两条消息的 unique_id 都要能回填
        import gzip
        import io
        import json as _json

        def _member(mid, uid, fname, size):
            raw = {"id": mid, "date": 1700000000,
                   "content": {"@type": "messageVideo", "video": {
                       "video": {"id": mid, "size": size,
                                 "remote": {"unique_id": uid}},
                       "file_name": fname, "duration": 5,
                       "width": 100, "height": 100}}}
            buf = io.BytesIO()
            with gzip.GzipFile(fileobj=buf, mode="wb") as fh:
                fh.write((_json.dumps({"id": mid, "raw": raw},
                                      ensure_ascii=False) + "\n").encode())
            return buf.getvalue()

        self._seed(mid=100, path="media/2026/01/100_a.mp4", sha="a" * 64,
                   kind="video", unique_id=None, make_file=True)
        self._seed(mid=200, path="media/2026/01/200_b.mp4", sha="b" * 64,
                   kind="video", unique_id=None, make_file=True)
        (self.out_dir / t.RAW_MESSAGES_NAME).write_bytes(
            _member(100, "UA", "a.mp4", 16)
            + b"\x1f\x8b\x08" + b"\x00" * 40
            + _member(200, "UB", "b.mp4", 32))
        self.conn.close()
        events = []
        summary = t.backfill_unique_ids(
            self.out_dir, emit=lambda name, payload: events.append(name))
        self.conn = t.open_a_db(self.out_dir / t.DB_NAME)  # 重开供 tearDown 关闭
        self.assertEqual(summary["done"], 2)
        self.assertIn("unique_backfill_warn", events)
        rows = dict(self.conn.execute(
            "SELECT msg_id, remote_unique_id FROM files WHERE msg_id IN (100,200)"
        ).fetchall())
        self.assertEqual(rows.get(100), "UA")
        self.assertEqual(rows.get(200), "UB")


class PipelineShutdownBoundedTest(unittest.TestCase):
    """下载 worker 的 asyncio 收尾必须能在残留 task 不配合时退出。

    2026-12-09 事故：asyncio.run() 在收尾的 _cancel_all_tasks 里裸 gather
    等待残留 task，某个 task 收到 cancel 后在 finally 里再 await，线程永久
    卡在 runners.py:63，JOB 状态停在 running，界面假死。
    """

    def _load_server(self):
        import server as srv
        return srv

    def test_normal_pipeline_returns_result(self):
        srv = self._load_server()

        def make():
            async def pipeline():
                return 42
            return pipeline()

        self.assertEqual(srv.run_pipeline_bounded(make, shutdown_timeout=0.5), 42)

    def test_pipeline_exception_propagates(self):
        srv = self._load_server()

        def make():
            async def pipeline():
                raise ValueError("boom")
            return pipeline()

        with self.assertRaisesRegex(ValueError, "boom"):
            srv.run_pipeline_bounded(make, shutdown_timeout=0.5)

    def test_stuck_task_does_not_hang_shutdown(self):
        """残留 task 在 finally 里再 await（取消后不退出）时，必须在超时后返回。"""
        srv = self._load_server()

        def make():
            async def stuck():
                try:
                    await asyncio.sleep(60)
                finally:
                    await asyncio.sleep(60)  # 取消后仍不退出——正是卡死模式

            async def pipeline():
                asyncio.create_task(stuck())
                await asyncio.sleep(0)  # 让 stuck 开始跑
                return "done"

            return pipeline()

        start = time.monotonic()
        result = srv.run_pipeline_bounded(make, shutdown_timeout=0.4)
        elapsed = time.monotonic() - start
        self.assertEqual(result, "done")
        # 关键断言：没有永久卡住。留 2s 余量给 loop 关闭/GC。
        self.assertLess(elapsed, 3.0, f"收尾耗时 {elapsed:.1f}s，疑似卡死")
