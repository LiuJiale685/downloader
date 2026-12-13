"""契约层单测（contracts_dl/dl_store / schema / 判重）。运行：python -m unittest discover -s tests -t ."""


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
import dl_store as mlib


class SanitizeTest(unittest.TestCase):
    def test_strips_path_and_invalid_chars(self):
        self.assertEqual(t.sanitize("a/b\\c:d*e?.mp4"), "c_d_e_.mp4")
        self.assertEqual(t.sanitize("  ..name..  "), "name")
        self.assertEqual(t.sanitize(""), "unnamed")

    def test_windows_reserved_names_are_prefixed(self):
        # CON.jpg / NUL.mp4 在 Windows 上无法直接落盘
        self.assertEqual(t.sanitize("CON.jpg"), "_CON.jpg")
        self.assertEqual(t.sanitize("nul.mp4"), "_nul.mp4")
        self.assertEqual(t.sanitize("COM1.txt"), "_COM1.txt")
        self.assertEqual(t.sanitize("console.txt"), "console.txt")

    def test_truncates_but_keeps_suffix(self):
        name = t.sanitize("x" * 300 + ".mp4", limit=20)
        self.assertLessEqual(len(name), 20)
        self.assertTrue(name.endswith(".mp4"))


class ExtractTagsTest(unittest.TestCase):
    def test_hash_tags(self):
        self.assertEqual(t.extract_tags("#工作 #素材"), ["工作", "素材"])
        self.assertEqual(t.extract_tags("＃全角 标签"), ["全角"])

    def test_plain_short_caption_becomes_tag(self):
        self.assertEqual(t.extract_tags("  旅行照片 "), ["旅行照片"])

    def test_long_or_multiline_caption_has_no_tag(self):
        self.assertEqual(t.extract_tags("这是一段超过二十个字的描述，用来确认不会被当作标签"), [])
        self.assertEqual(t.extract_tags("第一行\n第二行"), [])
        self.assertEqual(t.extract_tags("https://example.com/a"), [])
        self.assertEqual(t.extract_tags(""), [])

    def test_dedupes_tags(self):
        self.assertEqual(t.extract_tags("#a #a #b"), ["a", "b"])


class ResolveTagsTest(unittest.TestCase):
    def test_album_members_inherit_head_caption(self):
        items = [
            {"id": 3, "grouped_id": 777, "caption": "", "tags": []},
            {"id": 2, "grouped_id": 777, "caption": "#相册", "tags": []},
            {"id": 1, "grouped_id": 777, "caption": "", "tags": []},
            {"id": 9, "grouped_id": None, "caption": "#单独", "tags": []},
        ]
        t.resolve_tags(items)
        for it in items[:3]:
            self.assertEqual(it["tags"], ["相册"])
            self.assertEqual(it["caption"], "#相册")
        self.assertEqual(items[3]["tags"], ["单独"])

    def test_album_without_caption_keeps_empty_tags(self):
        items = [{"id": 1, "grouped_id": 5, "caption": "", "tags": []}]
        t.resolve_tags(items)
        self.assertEqual(items[0]["tags"], [])


class DateRangeTest(unittest.TestCase):
    def test_until_date_covers_whole_day(self):
        since, until = t.parse_date_range("2026-12-05", "2026-12-05")
        self.assertEqual(since.date(), datetime(2026, 12, 5).date())
        # 只给日期时，截止日应换成次日零点（左闭右开）
        self.assertEqual(until.date(), datetime(2026, 12, 6).date())

    def test_until_with_time_is_kept(self):
        _, until = t.parse_date_range(None, "2026-12-05T12:00:00")
        self.assertEqual(until.date(), datetime(2026, 12, 5).date())

    def test_empty(self):
        self.assertEqual(t.parse_date_range(None, None), (None, None))


class RemoteDeletedTest(unittest.TestCase):
    def test_mark_and_check(self):
        with tempfile.TemporaryDirectory() as td:
            lib = {"id": "tmp", "name": "临时", "path": td}
            conn = t.open_a_db(Path(td) / t.DB_NAME)
            conn.close()
            orig = t.load_libraries
            t.load_libraries = lambda: ([lib], "tmp")
            try:
                self.assertEqual(t.mark_remote_deleted([11, 12]), 1)
            finally:
                t.load_libraries = orig

            conn = t.open_a_db(Path(td) / t.DB_NAME)
            try:
                self.assertTrue(t.is_remote_deleted(conn, 11))
                self.assertFalse(t.is_remote_deleted(conn, 13))
            finally:
                conn.close()


class SchemaVersionTest(unittest.TestCase):
    """跨仓数据契约版本门禁：新库打版本、老库(0)自动升级、高版本拒开。"""

    def test_new_dbs_stamped_with_current_version(self):
        with tempfile.TemporaryDirectory() as td:
            for name, opener in ((mlib.DB_NAME, mlib.open_a_db),):
                conn = opener(Path(td) / name)
                try:
                    ver = conn.execute("PRAGMA user_version").fetchone()[0]
                finally:
                    conn.close()
                self.assertEqual(ver, mlib.SCHEMA_VERSION)

    def test_old_db_without_version_is_upgraded_in_place(self):
        # user_version=0（老库/未打版本）：放行、迁移后补盖当前版本
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / mlib.DB_NAME
            conn = sqlite3.connect(db)
            conn.execute(
                "CREATE TABLE files(path TEXT PRIMARY KEY, sha256 TEXT NOT NULL, name TEXT, "
                "size INTEGER, mime TEXT, kind TEXT, msg_id INTEGER, grouped_id INTEGER, "
                "caption TEXT, date TEXT, mtime REAL, indexed_at TEXT)")
            conn.execute("INSERT INTO files(path, sha256, name) VALUES('p', 's', 'p')")
            conn.commit()
            conn.close()

            conn = mlib.open_a_db(db)
            try:
                ver = conn.execute("PRAGMA user_version").fetchone()[0]
                cols = {r[1] for r in conn.execute("PRAGMA table_info(files)")}
            finally:
                conn.close()
            self.assertEqual(ver, mlib.SCHEMA_VERSION)
            self.assertIn("duration", cols)  # ALTER 迁移生效（老库补 A 身份列）

    def test_future_version_refused(self):
        # 更高版本（对方用了更新契约）：拒绝打开而非静默 ALTER
        with tempfile.TemporaryDirectory() as td:
            for name, opener in ((mlib.DB_NAME, mlib.open_a_db),):
                db = Path(td) / name
                conn = sqlite3.connect(db)
                conn.execute(f"PRAGMA user_version={mlib.SCHEMA_VERSION + 1}")
                conn.commit()
                conn.close()
                with self.assertRaises(mlib.SchemaVersionError):
                    opener(db)

class ContractGoldenTest(unittest.TestCase):
    """冻结规则黄金样本（方案 §10.3 阶段 0 第 5 步）。

    contracts_dl 是下载端持有的冻结规则副本；与 tests/fixtures/contract_golden.json
    不一致说明规则漂移，会导致拆仓后两端行为分叉，必须显式修改 fixture 并双端同步。
    """

    @classmethod
    def setUpClass(cls):
        path = Path(__file__).resolve().parent / "fixtures" / "contract_golden.json"
        cls.golden = json.loads(path.read_text(encoding="utf-8"))

    def test_constants(self):
        import contracts_dl as c

        g = self.golden
        self.assertEqual(c.SCHEMA_VERSION, g["version"])
        self.assertEqual(c.DB_NAME, g["db_name"])
        self.assertEqual(c.MEDIA_DB_NAME, g["media_db_name"])
        self.assertEqual(c.MEDIA_DIR_NAME, g["media_dir_name"])
        self.assertEqual(list(c.KINDS), g["kinds"])
        self.assertEqual(c.THUMB_SUFFIX, g["thumb_suffix"])
        self.assertEqual(c.THUMBS_DIR_NAME, g["thumbs_dir_name"])
        self.assertEqual(c.MAX_PLAIN_TAG_LEN, g["max_plain_tag_len"])

    def test_sanitize(self):
        import contracts_dl as c

        for case in self.golden["sanitize"]:
            self.assertEqual(c.sanitize(case["in"]), case["out"], case["in"])

    def test_media_rel_path(self):
        import contracts_dl as c

        for case in self.golden["rel_path"]:
            got = c.media_rel_path(case["date"], case["name"]).replace("\\", "/")
            self.assertEqual(got, case["out"], case["date"])

    def test_extract_tags(self):
        import contracts_dl as c

        for case in self.golden["extract_tags"]:
            self.assertEqual(c.extract_tags(case["in"]), case["out"], case["in"])

    def test_thumb_name(self):
        import contracts_dl as c

        want = self.golden["thumb_name"]
        self.assertEqual(c.thumb_path(Path("LIB"), want["sha"]).as_posix(), want["out"])

    def test_a_files_columns(self):
        import contracts_dl as c

        ddl = c._A_FILES_TABLE_DDL
        for col in self.golden["a_files_columns"]:
            self.assertIn(col, ddl)
        for business in ("state", "archive_id", "tags", "thumb_state"):
            self.assertNotIn(business, ddl, "A 库不得含业务列")

