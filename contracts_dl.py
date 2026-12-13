"""拆仓冻结规则（两端各一份，contracts_dl.py 与 contracts_media.py 必须逐字一致）。

本文件只含「两端都要、且已经冻结」的命名与磁盘格式规则（方案 §10.1.1 第三、四行）：
  - A/B 库文件名、媒体目录名、KINDS；
  - 路径命名 sanitize / media_rel_path（media/YYYY/MM/<name>）；
  - 平铺标签提取 TAG_RE / extract_tags（#标签，不展开祖先）；
  - 缩略图命名 .thumbs/<sha>.thumb 与只读查询；
  - connect_db / date_bounds / has_deleted_table 这些与库文件形状相关的读者；
  - A 表 DDL 文本 + 索引 DDL + SCHEMA_VERSION 版本校验。

改这里必须同时改 contracts_media.py，并同步 tests/fixtures/contract_golden.json 的
version 字段（防漂移机制见方案 §10.1.1）。
"""

from __future__ import annotations

import re
import socket
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

# A/B 双库（方案 §2.1）：A=下载流水（index.sqlite，不可变身份行），B=媒体业务（media.sqlite）。
DB_NAME = "index.sqlite"        # A 库
MEDIA_DB_NAME = "media.sqlite"  # B 库
MEDIA_DIR_NAME = "media"

KINDS = ("photo", "video", "animation", "sticker", "voice", "audio", "document", "text")

INVALID_CHARS = re.compile(r'[\\/:*?"<>|\x00-\x1f]')
# Windows 保留设备名：CON.jpg、NUL.mp4 之类无法落盘，会反复失败
_WIN_RESERVED = {"CON", "PRN", "AUX", "NUL",
                 *(f"COM{i}" for i in range(1, 10)),
                 *(f"LPT{i}" for i in range(1, 10))}
# #标签 / ＃标签，支持中文、英文、数字
TAG_RE = re.compile(r"[#＃]([\w\u4e00-\u9fff]+)")
MAX_PLAIN_TAG_LEN = 20

# --------------------------------------------------------------------------- #
# 缩略图落盘命名的唯一定义：<库>/.thumbs/<sha256>.thumb（扁平一层，按内容去重）。
# 服务端读取、入库写入、回填、测试都经由 thumb_file()，不要再手拼路径或扩展名。
# --------------------------------------------------------------------------- #
THUMBS_DIR_NAME = ".thumbs"
THUMB_SUFFIX = ".thumb"


def thumb_file(thumbs_dir: Path | str, sha: str) -> Path:
    """缩略图文件路径；thumbs_dir 传库内 .thumbs 目录本身。"""
    return Path(thumbs_dir) / f"{sha}{THUMB_SUFFIX}"


# --------------------------------------------------------------------------- #
# 路径 / 命名
# --------------------------------------------------------------------------- #
def sanitize(name: str, limit: int = 120) -> str:
    name = Path(name.replace("\\", "/")).name
    name = INVALID_CHARS.sub("_", name).strip(" .")
    if not name:
        name = "unnamed"
    if name.split(".")[0].upper() in _WIN_RESERVED:  # 加前缀避开 Windows 设备名
        name = "_" + name
    if len(name) <= limit:
        return name
    suffix = Path(name).suffix[:20]
    return Path(name).stem[: limit - len(suffix)] + suffix


def media_rel_path(date: str | None, name: str) -> str:
    """媒体文件入库路径：按消息时间分桶到 media/YYYY/MM/<name>。

    日期取消息进入收藏的时间（与浏览排序维度一致）；无法解析时归入 unknown，
    保证路径始终非空、库内相对路径可直接搬运。
    """
    bucket = "unknown"
    if date:
        try:
            dt = datetime.fromisoformat(date)
            bucket = f"{dt.year:04d}/{dt.month:02d}"
        except ValueError:
            pass
    return str(Path(MEDIA_DIR_NAME) / bucket / name)


# --------------------------------------------------------------------------- #
# 缩略图路径（读者）
# --------------------------------------------------------------------------- #
def thumbs_dir_of(out_dir: Path) -> Path:
    """库内缩略图目录：<库>/.thumbs"""
    return Path(out_dir) / THUMBS_DIR_NAME


def thumb_path(out_dir: Path, sha: str) -> Path:
    """缩略图文件路径：<库>/.thumbs/<sha256>.thumb。

    命名只在 thumb_file() 定义一次；服务端 /thumb/ 路由、/api/files 的
    has_thumb、回填与测试都必须走这里，防止读写两端各自拼路径而对不上。
    """
    return thumb_file(thumbs_dir_of(out_dir), sha)


def has_thumb(out_dir: Path, sha: str) -> bool:
    """磁盘上有图才算有（磁盘是事实来源，账本只是缓存与原因记录）。"""
    return bool(sha) and thumb_path(out_dir, sha).is_file()


# --------------------------------------------------------------------------- #
# 标签提取（平铺，仅下载端口径）
# --------------------------------------------------------------------------- #
def extract_tags(caption: str) -> list[str]:
    """从描述提取标签：#xxx 优先；没有 # 时把整条短描述当作一个标签。"""
    caption = (caption or "").strip()
    if not caption:
        return []
    found = [t.strip() for t in TAG_RE.findall(caption)]
    tags = [t for t in dict.fromkeys(found) if t]
    if tags:
        return tags
    if len(caption) <= MAX_PLAIN_TAG_LEN and "\n" not in caption and not caption.startswith("http"):
        plain = caption.strip("，,。.；;、！!？? ")
        return [plain] if plain else []
    return []


# --------------------------------------------------------------------------- #
# 库文件形状（两端共用）
# --------------------------------------------------------------------------- #
def connect_db(db_path: Path) -> sqlite3.Connection:
    """只读/通用连接（row_factory=Row，5 秒忙等）。两端浏览查询统一走这里。"""
    conn = sqlite3.connect(db_path, timeout=5)
    conn.row_factory = sqlite3.Row
    return conn


# 兼容旧名（media_service / server 曾用私有名 _connect）。
_connect = connect_db


def has_deleted_table(conn: sqlite3.Connection) -> bool:
    """库是否有 deleted_messages 表（老库可能没有）。"""
    try:
        return conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='deleted_messages'"
        ).fetchone() is not None
    except sqlite3.DatabaseError:
        return False


_has_deleted_table = has_deleted_table


def date_bounds(since_s: str | None,
                until_s: str | None) -> tuple[str | None, str | None]:
    """把 YYYY-MM-DD 换成与 files.date（ISO 文本）可比的区间，截止日含当天整日。"""
    bounds: list[str | None] = [None, None]
    for i, raw in enumerate((since_s, until_s)):
        if not raw:
            continue
        try:
            d = datetime.strptime(raw[:10], "%Y-%m-%d")
        except ValueError:
            continue
        if i == 1:
            d += timedelta(days=1)
        bounds[i] = d.strftime("%Y-%m-%d")
    return bounds[0], bounds[1]


# --------------------------------------------------------------------------- #
# A 库表结构（两端都必须认识的磁盘格式）
# --------------------------------------------------------------------------- #
# A 库 files 表：仅身份列（无 state/archive_id/tags/thumb_*），不可变下载流水。
_A_FILES_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS files (
    path        TEXT PRIMARY KEY,
    sha256      TEXT NOT NULL,
    name        TEXT,
    size        INTEGER,
    duration    INTEGER,
    mime        TEXT,
    kind        TEXT,
    msg_id      INTEGER,
    grouped_id  INTEGER,
    caption     TEXT,
    date        TEXT,
    mtime       REAL,
    indexed_at  TEXT,
    width       INTEGER,
    height      INTEGER,
    forward_from    TEXT,
    forward_from_id INTEGER,
    forward_date    TEXT,
    performer   TEXT,
    title       TEXT,
    remote_unique_id TEXT               -- Telegram file_unique_id，判重用（同 sha 多路径同值）
);
"""
_FILES_INDEX_DDL = ("CREATE INDEX IF NOT EXISTS idx_files_sha ON files(sha256);\n"
                    "CREATE INDEX IF NOT EXISTS idx_files_date ON files(date, msg_id);")

# 跨仓数据契约版本（方案 §10.1）：A/B 库文件是拆仓后两仓唯一共享的可读状态，
# 因此 schema 必须自带版本号，不能只靠「缺列即 ALTER」猜。
#   - 每次改动 A/B 库表结构（新增表/列、语义变更）都要 +1；
#   - 版本号写进 sqlite 的 PRAGMA user_version，A、B 库各自独立记录；
#   - 读到比本常量更高的版本 → 拒绝启动（对方用了更新的契约，继续读写会损坏数据）；
#     读到更低的版本（含 0=未打过版本的老库）→ 走现有 ALTER 迁移后盖上当前版本号。
SCHEMA_VERSION = 1


class SchemaVersionError(RuntimeError):
    """库文件 schema 版本高于当前代码支持的版本（需要用更新版的媒体端/下载端打开）。"""


def _read_user_version(conn: sqlite3.Connection) -> int:
    try:
        row = conn.execute("PRAGMA user_version").fetchone()
        return int(row[0]) if row else 0
    except (sqlite3.DatabaseError, TypeError, ValueError):
        return 0


def _check_schema_version(conn: sqlite3.Connection, label: str) -> None:
    """开库前校验：库文件版本高于当前代码支持的 SCHEMA_VERSION 时拒绝打开。

    低版本（含 0=尚未打过版本号的老库）放行，交由后续 ALTER 迁移后补盖当前版本。
    """
    version = _read_user_version(conn)
    if version > SCHEMA_VERSION:
        raise SchemaVersionError(
            f"{label} 库 schema 版本为 {version}，高于当前支持的 {SCHEMA_VERSION}；"
            f"请升级到更新版本的媒体端/下载端后再打开，继续读写会损坏数据。"
        )


def _stamp_schema_version(conn: sqlite3.Connection) -> None:
    """迁移完成后把当前契约版本写进 PRAGMA user_version（只升不降）。"""
    if _read_user_version(conn) < SCHEMA_VERSION:
        conn.execute(f"PRAGMA user_version={int(SCHEMA_VERSION)}")
