"""下载端本地存储层（A 库，方案 §10.3 阶段 0 第 2 步）。

拆分自原共享存储层，下载端只保留 A 侧职责：
  - config.json 的只读/原子写（load_config / save_config）；
  - libraries.json 的只读定位（库注册表由媒体端独占维护，此处只读回退首个本地库）；
  - A 库 index.sqlite 的打开、老库迁移、内容索引（sha256 + 硬链接去重）与判重；
  - 平铺标签提取与相册继承（resolve_tags）；
  - 冻结规则（命名/路径/缩略图/A 表 DDL/版本校验）一律取自 contracts_dl。

B 库（media.sqlite）的业务 schema、层级标签、库注册写侧、归档/收藏/视觉判重等
全部归媒体端 media_store 独占，下载端不再持有。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import socket
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path

from contracts_dl import (  # 拆仓冻结规则（与 contracts_media 逐字一致）
    DB_NAME, MEDIA_DB_NAME, MEDIA_DIR_NAME, KINDS, INVALID_CHARS,
    _WIN_RESERVED, TAG_RE, MAX_PLAIN_TAG_LEN, THUMBS_DIR_NAME, THUMB_SUFFIX,
    thumb_file, sanitize, media_rel_path, thumbs_dir_of, thumb_path,
    has_thumb, extract_tags, connect_db, _connect, has_deleted_table,
    _has_deleted_table, date_bounds, _A_FILES_TABLE_DDL, _FILES_INDEX_DDL,
    SCHEMA_VERSION, SchemaVersionError, _read_user_version,
    _check_schema_version, _stamp_schema_version,
)


BASE_DIR = Path(__file__).resolve().parent
# 拆仓边界（方案 §10.2 #3）：下载端运行配置与媒体端库/密码分文件保存。
#   config.json    —— 下载端运行配置（凭据 / download / watch / notify / 缩略图策略）
#   libraries.json —— 媒体端独占（库列表 / 活跃库 / 归档密码），下载端只读
CONFIG_PATH = BASE_DIR / "config.json"
LIBRARIES_PATH = BASE_DIR / "libraries.json"

# --------------------------------------------------------------------------- #
# Schema / 常量
# --------------------------------------------------------------------------- #
FILE_STATE_LOCAL = "local"  # files.state：local / cold（已归档）/ restoring（还原中）
COLD_STATES = ("cold", "restoring")  # 本地没有原文件，下载任务不得重下
HASH_CHUNK = 1024 * 1024

# files 以 path 为主键：同一份内容（相同 sha256）可以由多条消息路径引用，
# 这些路径在磁盘上是同一个 inode 的硬链接，见 index_file()。
# A 库只含身份列（下载端一次写入、不可变），业务列（state/tags/…）归 B 库。
_FILES_IDENTITY_COLUMNS = ("path", "sha256", "name", "size", "duration", "mime", "kind",
                           "msg_id", "grouped_id", "caption", "date", "mtime", "indexed_at",
                           "width", "height", "forward_from", "forward_from_id", "forward_date",
                           "performer", "title", "remote_unique_id")

# 判重相关索引：依赖 remote_unique_id / (kind,size) 列，老库需先 ALTER 补列再建，
# 故不进 A_SCHEMA，统一在 open_a_db 迁移完成后创建。
_FILES_DEDUP_INDEX_DDL = (
    "CREATE INDEX IF NOT EXISTS idx_files_ruid ON files(remote_unique_id);\n"
    "CREATE INDEX IF NOT EXISTS idx_files_fingerprint ON files(kind, size);")

_DELETED_MESSAGES_DDL = """
-- 已从 Telegram 收藏中删除的消息（本地文件仍保留）。
-- 下载端在 A 记录（产出并用于重跑跳过）；媒体端在 B 记录（浏览页「云端已删」标记），
-- 由 A→B 同步填充。
CREATE TABLE IF NOT EXISTS deleted_messages (
    msg_id     INTEGER PRIMARY KEY,
    deleted_at TEXT
);
"""

# 下载失败/未完成流水（下载端自用，媒体端不读）。
# 单独成表而不是写进 files：files 是「下载成功」的身份流水，判重（_a_record_exists）
# 与清理收藏都按「files 有记录即可跳过/可删」处理，失败行混进去会被误判为已下载。
# 表内只保留「当前仍未成功落库」的消息：成功入库时由 clear_failed_download 删除。
_FAILED_DOWNLOADS_DDL = """
CREATE TABLE IF NOT EXISTS failed_downloads (
    msg_id     INTEGER PRIMARY KEY,
    status     TEXT,          -- failed / missing / too_large / cancelled / blacklisted
    error      TEXT,
    attempts   INTEGER,
    received   INTEGER,       -- 失败时已收到的字节数（断点参考）
    kind       TEXT,
    name       TEXT,
    size       INTEGER,
    path       TEXT,          -- 目标落盘路径（库内相对路径）
    date       TEXT,          -- 消息时间
    failed_at  TEXT
);
"""

# 记入 failed_downloads 的「失败」口径：只有真正没下成的才算，
# exists / archived / skipped / deleted_remote / text 等正常跳过不记。
FAILED_RECORD_STATUSES = ("failed", "missing", "too_large", "cancelled", "blacklisted")

# A 库（index.sqlite）：下载流水——仅身份列 + 判重索引 + deleted_messages + failed_downloads。
# 不可变：files 只由下载成功写入，永不因归档/还原/打标修改或删除。
# 注：failed_downloads 是新增的附加表，对既有读者（只读 files）透明，
# 故不升 SCHEMA_VERSION，避免媒体端因版本更高而拒开 A 库。
A_SCHEMA = (_A_FILES_TABLE_DDL + _FILES_INDEX_DDL
            + _DELETED_MESSAGES_DDL + _FAILED_DOWNLOADS_DDL)


# --------------------------------------------------------------------------- #
# 配置读写（config.json 写；libraries.json 只读）
# --------------------------------------------------------------------------- #
def _read_json(target: Path) -> dict:
    if target.exists():
        try:
            return json.loads(target.read_text("utf-8"))
        except json.JSONDecodeError:
            raise SystemExit(f"{target.name} 内容损坏，请删除后重试。")
    return {}


def _atomic_write(target: Path, data: dict) -> None:
    """原子写：先写临时文件再 os.replace，避免另一个进程读到写了一半的 JSON。"""
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), "utf-8")
    os.replace(tmp, target)


def load_config(path: Path | str | None = None) -> dict:
    """下载端运行配置（凭据 / download / watch / notify / 缩略图策略）。"""
    return _read_json(CONFIG_PATH if path is None else Path(path))


def save_config(cfg: dict, path: Path | str | None = None) -> None:
    _atomic_write(CONFIG_PATH if path is None else Path(path), cfg)


def load_media_config() -> dict:
    """媒体端独占配置（libraries.json）：只读，下载端不得改写（方案 §10.6 #1）。"""
    return _read_json(LIBRARIES_PATH)


# --------------------------------------------------------------------------- #
# 媒体库（下载目录）定位（只读）
# 每个库是一个自洽目录：<库路径>/index.sqlite、media/、messages.jsonl。
# 库列表与活跃库由媒体端维护在 libraries.json；下载端仅在缺省时只读回退首个本地库。
# --------------------------------------------------------------------------- #
DEFAULT_LIBRARY_NAME = "默认下载"
_LIB_LOCK = threading.Lock()


def default_library_path() -> Path:
    return BASE_DIR / "downloads"


def normalize_lib_path(p: str | Path) -> Path:
    """归一化库路径：展开 ~ 并解析为绝对路径。"""
    return Path(p).expanduser().resolve()


def _load_registry() -> tuple[list[dict], str]:
    """读取媒体端维护的库注册表（libraries.json），只读不写。

    仅当未指定 --library / TARGET_LIBRARY 时用于「回退首个本地库」，
    下载端不得改写媒体端配置文件（方案 §10.6 差异清单 #1）。
    注册表缺失时在内存里合成默认库，绝不落盘。
    """
    cfg = load_media_config()
    libs = cfg.get("libraries") or []
    if not libs:
        libs = [{
            "id": "default",
            "name": DEFAULT_LIBRARY_NAME,
            "path": str(default_library_path()),
        }]
    libs = [dict(l, path=str(normalize_lib_path(l["path"]))) for l in libs]
    active_id = cfg.get("active_library")
    if not active_id or not any(l["id"] == active_id for l in libs):
        active_id = libs[0]["id"]
    return libs, active_id


# --------------------------------------------------------------------------- #
# 下载端目标库（方案 §10.3 阶段 0 第 4 步）
# 下载端不再依赖媒体端的 libraries.json 选库：目标库由 --library 参数 /
# TARGET_LIBRARY 环境变量显式指定；仅当两者都缺省时才回退首个本地库并告警。
# --------------------------------------------------------------------------- #
_TARGET_LIB: dict | None = None


def set_target_library(spec: str | None) -> dict:
    """设定下载端唯一目标库并返回 {'id','name','path'}。

    spec 为库目录路径（--library / TARGET_LIBRARY）；None 时回退首个本地库。
    """
    global _TARGET_LIB
    if spec:
        path = normalize_lib_path(spec)
        _TARGET_LIB = {"id": path.name, "name": path.name, "path": str(path)}
        return dict(_TARGET_LIB)
    libs, active_id = _load_registry()
    for lib in libs:
        try:
            if library_out_dir(lib).exists():
                _TARGET_LIB = dict(lib)
                return dict(_TARGET_LIB)
        except Exception:
            continue
    fallback = {"id": active_id, "name": DEFAULT_LIBRARY_NAME,
                "path": str(default_library_path())}
    _TARGET_LIB = fallback
    return dict(fallback)


def load_libraries() -> tuple[list[dict], str]:
    """返回 (库列表, 活跃库 id)。

    已设定目标库（下载端 --library / TARGET_LIBRARY）时只返回该库，不读 libraries.json。
    """
    if _TARGET_LIB is not None:
        return [dict(_TARGET_LIB)], _TARGET_LIB["id"]
    return _load_registry()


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


def library_out_dir(lib: dict) -> Path:
    return normalize_lib_path(lib["path"])


def library_index_db_path(lib: dict) -> Path:
    """库的 A 库（index.sqlite）路径——下载流水与判重读写此处。"""
    return library_out_dir(lib) / DB_NAME


def library_id_for_dir(out_dir: Path) -> str:
    """按目录反查库 ID（CLI 命名用）；找不到时退回目录名。"""
    target = normalize_lib_path(out_dir)
    libs, _ = load_libraries()
    for lib in libs:
        try:
            if library_out_dir(lib) == target:
                return lib.get("id") or out_dir.name
        except Exception:
            continue
    return out_dir.name


# --------------------------------------------------------------------------- #
# 库解析 / 日期工具（两端共用；拆仓后下载端只依赖本层）
# --------------------------------------------------------------------------- #
def resolve_library(library_param: str | None) -> tuple[dict | None, bool]:
    """根据请求参数返回 (库, 是否聚合全部库)。'all' 表示聚合。"""
    if library_param == "all":
        return None, True
    if library_param:
        lib = get_library(library_param)
        if lib is not None:
            return lib, False
    return active_library(), False


def online_libraries() -> list[dict]:
    """磁盘上存在的库（聚合查询只遍历这些，离线移动盘自动跳过）。"""
    libs, _ = load_libraries()
    return [l for l in libs if library_out_dir(l).exists()]


def library_snapshot() -> dict:
    """给 /api/libraries 用：带 active / exists 标记。"""
    libs, active_id = load_libraries()
    out = []
    for l in libs:
        d = dict(l)
        d["active"] = (l["id"] == active_id)
        d["exists"] = library_out_dir(l).exists()
        out.append(d)
    return {"libraries": out, "active": active_id}


def lan_addresses() -> list[str]:
    """返回本机可用的局域网 IPv4 地址，用于启动时提示其他设备访问。"""
    ips: set[str] = set()
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ips.add(info[4][0])
    except OSError:
        pass
    try:
        # 不发包，仅让系统选出默认出口网卡的地址（多网卡/主机名解析不全时兜底）
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            ips.add(s.getsockname()[0])
    except OSError:
        pass
    ips.discard("127.0.0.1")
    ips = {ip for ip in ips if not ip.startswith("127.")}
    # 169.254.* 是链路本地地址（网线没插好/无 DHCP），有正常地址时不展示。
    routable = sorted(ip for ip in ips if not ip.startswith("169.254."))
    return routable or sorted(ips)


# --------------------------------------------------------------------------- #
# 索引库
# --------------------------------------------------------------------------- #
def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(HASH_CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _migrate_files_table(conn: sqlite3.Connection) -> None:
    """老库升级：files 由「sha256 主键」改为「path 主键」，允许一条内容对应多个路径。

    只补身份列（A 库无业务列）。迁移只重建表结构，不动磁盘文件。
    """
    info = conn.execute("PRAGMA table_info(files)").fetchall()
    existing = {row[1] for row in info}
    # 老库补身份列：音视频时长、媒体宽高、转发来源、音频元数据
    identity_cols = (
        ("duration", "INTEGER"),
        ("width", "INTEGER"), ("height", "INTEGER"),
        ("forward_from", "TEXT"), ("forward_from_id", "INTEGER"),
        ("forward_date", "TEXT"), ("performer", "TEXT"), ("title", "TEXT"),
        ("remote_unique_id", "TEXT"),
    )
    for col, decl in identity_cols:
        if col not in existing:
            conn.execute(f"ALTER TABLE files ADD COLUMN {col} {decl}")
            existing.add(col)
    info = conn.execute("PRAGMA table_info(files)").fetchall()
    pk_cols = [row[1] for row in info if row[5]]
    if pk_cols != ["sha256"]:
        return
    rebuild_cols = [c for c in _FILES_IDENTITY_COLUMNS if c in existing]
    columns = ",".join(rebuild_cols)
    conn.executescript(
        f"""
        ALTER TABLE files RENAME TO files_old;
        {_A_FILES_TABLE_DDL}
        INSERT INTO files({columns}) SELECT {columns} FROM files_old;
        DROP TABLE files_old;
        {_FILES_INDEX_DDL}
        """
    )


def open_a_db(path: Path) -> sqlite3.Connection:
    """打开 A 库（index.sqlite）：下载流水——仅身份列 files + 判重索引 + deleted_messages。

    不可变：只由下载成功写入，归档/还原/打标绝不写这里。老的单库（含业务列）也能安全
    打开——CREATE TABLE IF NOT EXISTS 不覆盖既有表，故老库升级后仍按全量列工作。
    """
    conn = sqlite3.connect(path, timeout=10)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
    except sqlite3.DatabaseError:
        pass
    try:
        _check_schema_version(conn, "index.sqlite(A)")
        conn.executescript(A_SCHEMA)
        _migrate_files_table(conn)  # 仅补身份列；不补 state/tags 等业务列
        conn.executescript(_FILES_DEDUP_INDEX_DDL)
        _stamp_schema_version(conn)
        conn.commit()
    except BaseException:
        conn.close()
        raise
    return conn


def _link_duplicate(conn: sqlite3.Connection, out_dir: Path, target: Path,
                    rel: str, sha: str) -> str:
    """库内已有同哈希文件时，把 target 换成指向它的硬链接，磁盘只保留一份数据。

    保留规则（借鉴 compress_archive/dedup_clean 的“保留一份”思路）：保留最早入库的
    那条消息路径（msg_id 最小），当前文件改建成它的硬链接。
    先建临时链接再删原文件，任何一步失败都保持独立副本，不会丢数据。
    硬链接只支持同卷（NTFS/ReFS），FAT32/exFAT/网络盘会失败并退化为保留副本。

    返回三态，用于把「下载完才发现是同内容」反馈到统计：
      - "linked" → 本次新建了硬链接，该文件其实是库内已有内容的重复
      - "same"   → 磁盘上本来就是同一 inode（重试同路径），不算新增重复
      - "none"   → 无可复用源或链接失败，保持独立副本
    """
    rows = conn.execute(
        "SELECT path FROM files WHERE sha256=? AND path<>? ORDER BY msg_id LIMIT 20",
        (sha, rel),
    ).fetchall()
    for row in rows:
        source = out_dir / row[0]
        tmp = target.with_name(f"{target.name}.{uuid.uuid4().hex[:6]}.link")
        try:
            if not source.is_file():
                continue  # 源文件被手工删掉了，换下一条记录
            if target.stat().st_ino == source.stat().st_ino:
                return "same"  # 已经是同一份数据的硬链接
            os.link(source, tmp)
            target.unlink()
            tmp.replace(target)
            return "linked"
        except OSError:
            tmp.unlink(missing_ok=True)
            return "none"
    return "none"


# 参与指纹判重的 kind（贴纸退出：name/duration/宽高全 NULL，仅 kind+size 碰撞即错库）
_FINGERPRINT_KINDS = ("video", "animation", "document", "audio", "photo", "voice")


def _has_state_col(conn: sqlite3.Connection) -> bool:
    """B 库 files 才有 state 列；A 库没有（下载端据此判断是否具备冷存语义）。"""
    try:
        return any(r[1] == "state" for r in conn.execute("PRAGMA table_info(files)"))
    except sqlite3.DatabaseError:
        return False


def lookup_duplicate(conn: sqlite3.Connection, item: dict) -> dict | None:
    """按 unique_id → 复合指纹两层查表，返回该内容在库里的行集合。

    返回 None 表示未命中（交回调用方走磁盘 size / 下载）；
    命中返回 {"rows": [(path, sha256, state, size), ...], "sha": 代表 sha}。
    A 库无 state 列时 state 恒为 None。
    """
    state_expr = "state" if _has_state_col(conn) else "NULL"
    uids = item.get("remote_unique_id")
    rows = []
    if uids:
        rows = conn.execute(
            f"SELECT path, sha256, {state_expr}, size FROM files "
            "WHERE remote_unique_id=? AND path<>?", (uids, item.get("rel_path") or ""),
        ).fetchall()
    if not rows:
        # 第 3 层：复合指纹，仅限参与类型且 size 非 NULL
        kind = item.get("kind")
        size = item.get("size")
        if kind in _FINGERPRINT_KINDS and size is not None:
            rows = conn.execute(
                f"SELECT path, sha256, {state_expr}, size FROM files "
                "WHERE kind=? AND size=? AND path<>? "
                "AND name IS ? AND duration IS ? AND width IS ? AND height IS ?",
                (kind, size, item.get("rel_path") or "", item.get("file_name"),
                 item.get("duration"), item.get("width"), item.get("height")),
            ).fetchall()
    if not rows:
        return None
    uid = uids or None
    if not uid:
        # 第 3 层命中：带出命中行已有的 uid，供调用方回写当前行（同内容互相传播）
        for path, _sha, _state, _size in rows:
            found = conn.execute(
                "SELECT remote_unique_id FROM files WHERE path=? "
                "AND remote_unique_id IS NOT NULL", (path,)).fetchone()
            if found:
                uid = found[0]
                break
    return {"rows": [tuple(r) for r in rows], "sha": rows[0][1], "uid": uid}


def resolve_duplicate(conn: sqlite3.Connection, hit: dict,
                      out_dir: Path) -> tuple[str, str | None, Path | None]:
    """把一条命中展开成三分支决策（§4.8）。

    返回 (branch, sha, source)：
      - branch="clone"    → 用 source 当克隆源，走硬链接入库
      - branch="archived" → 内容整体在归档包/已删，跳过不落库
      - branch="miss"     → 命中行都不可用，交回第 4 层（正常下载）
    克隆源按 sha 聚合选取：同 sha 任意一行文件存在即可用它当源。
    A 库无 state 列：不会有 cold 分支，只要有同 sha 记录但盘上都没有文件即按 archived 跳过；
    B 库有 state：cold 行按 archived，local 行文件缺失按 miss（应重下，走 repair 修复）。
    """
    sha = hit["sha"]
    if not sha:
        return "miss", None, None
    has_state = _has_state_col(conn)
    state_expr = "state" if has_state else "NULL"
    rows = conn.execute(
        f"SELECT path, {state_expr} FROM files WHERE sha256=?", (sha,)).fetchall()
    saw_cold = False
    for path, state in rows:
        if has_state and state in COLD_STATES:
            saw_cold = True
        src = out_dir / path
        try:
            if src.is_file():
                return "clone", sha, src
        except OSError:
            continue
    if saw_cold:
        return "archived", sha, None
    # A 库无 state：有记录但盘上都无文件即为冷存/已删 → archived；
    # B 库有 state：均为 local 且文件缺失 → miss，交回下载（repair）。
    if rows and not has_state:
        return "archived", sha, None
    return "miss", sha, None


def _clone_as(target: Path, source: Path) -> bool:
    """把 source 硬链接成 target（先建临时链接再替换，失败保持独立副本）。

    返回 True 表示已在 target 建好硬链接；False 表示失败（调用方应退回正常下载）。
    """
    tmp = target.with_name(f"{target.name}.{uuid.uuid4().hex[:6]}.clone")
    try:
        os.link(source, tmp)
        target.unlink(missing_ok=True)
        tmp.replace(target)
        return True
    except OSError:
        tmp.unlink(missing_ok=True)
        return False


async def index_file(conn: sqlite3.Connection, out_dir: Path, target: Path, rel: str,
                     item: dict, lock: asyncio.Lock | None = None,
                     sha_hint: str | None = None) -> tuple[str | None, bool]:
    """按内容哈希入库，并在库内用硬链接复用相同内容。

    返回 (内容 sha256, 是否内容重复)：
      - sha 为 None 表示文件读不到/写入失败；
      - 内容重复为 True 表示本条是下载完算完 sha 后才发现库内已有同内容，
        刚下的文件已被 _link_duplicate 合并成硬链接（可反馈到判重统计）。

    sha_hint：已知内容 sha（判重克隆分支），传了就不必全文件重读哈希。

    A 库：只写身份列、不碰 file_tags/tags/state，业务数据全部留在媒体端。
    """
    try:
        stat = target.stat()
    except OSError:
        return None, False

    row = conn.execute(
        "SELECT sha256 FROM files WHERE path=? AND size=? AND mtime=?",
        (rel, stat.st_size, stat.st_mtime),
    ).fetchone()
    if row:
        sha = row[0]
    elif sha_hint:
        sha = sha_hint
    else:
        sha = await asyncio.to_thread(sha256_file, target)

    async def write() -> tuple[bool, bool]:
        link_state = _link_duplicate(conn, out_dir, target, rel, sha)
        try:  # 硬链接后 mtime 变成源文件的，重新取一次用于下次复用哈希
            final = target.stat()
        except OSError:
            return False, False
        # 重试/补缩略图等场景条目可能没带时长，保留索引里已有的值
        duration = item.get("duration")
        if duration is None:
            old = conn.execute("SELECT duration FROM files WHERE path=?", (rel,)).fetchone()
            duration = old[0] if old else None
        # 重试任务读不到 uid（messages.jsonl 可能没有）时，不能把库里已补好的 uid 覆盖成 NULL；
        # 同 path 补不上就按 sha 借：同 sha 即同内容，file_unique_id 也必然相同。
        remote_unique_id = item.get("remote_unique_id")
        if remote_unique_id is None:
            old = conn.execute(
                "SELECT remote_unique_id FROM files WHERE path=? "
                "AND remote_unique_id IS NOT NULL", (rel,)).fetchone()
            if old is None:
                old = conn.execute(
                    "SELECT remote_unique_id FROM files WHERE sha256=? "
                    "AND remote_unique_id IS NOT NULL LIMIT 1", (sha,)).fetchone()
            remote_unique_id = old[0] if old else None
            item["remote_unique_id"] = remote_unique_id  # 回写给调用方同步 messages.jsonl
        if remote_unique_id:
            # 反向回填：同内容（sha）的其他存量行若缺 uid，一并补齐
            conn.execute(
                "UPDATE files SET remote_unique_id=? "
                "WHERE sha256=? AND remote_unique_id IS NULL",
                (remote_unique_id, sha))
        conn.execute(
            "INSERT OR REPLACE INTO files(sha256,path,name,size,duration,mime,kind,msg_id,"
            "grouped_id,caption,date,mtime,indexed_at,width,height,forward_from,"
            "forward_from_id,forward_date,performer,title,remote_unique_id) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                sha, rel, item["file_name"], final.st_size, duration,
                item["mime"], item["kind"],
                item["id"], item["grouped_id"], item["caption"],
                item["date"], final.st_mtime, datetime.now(timezone.utc).isoformat(),
                item.get("width"), item.get("height"),
                item.get("forward_from"), item.get("forward_from_id"),
                item.get("forward_date"), item.get("performer"), item.get("title"),
                remote_unique_id,
            ),
        )
        return True, link_state == "linked"

    if lock is None:
        ok, dup = await write()
    else:
        async with lock:
            ok, dup = await write()
    return (sha, dup) if ok else (None, False)


def index_text(conn: sqlite3.Connection, item: dict) -> None:
    """把文本消息收录进 files 表（path 用 @text/<msg_id> 占位，不写磁盘文件）。

    下载时勾了 text 的消息在浏览页也能看到，不再出现「下了却看不到」。
    A 库：只写身份列、不碰 file_tags，标签由媒体端按 caption 重新提取。
    """
    text = item.get("text") or item.get("caption") or ""
    raw = text.encode("utf-8")
    sha = hashlib.sha256(raw).hexdigest()
    conn.execute(
        "INSERT OR REPLACE INTO files(sha256,path,name,size,duration,mime,kind,msg_id,"
        "grouped_id,caption,date,mtime,indexed_at,width,height,forward_from,"
        "forward_from_id,forward_date,performer,title) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (sha, f"@text/{item['id']}", None, len(raw), None, "text/plain", "text",
         item["id"], item["grouped_id"], item["caption"],
         item["date"], None, datetime.now(timezone.utc).isoformat(),
         item.get("width"), item.get("height"),
         item.get("forward_from"), item.get("forward_from_id"),
         item.get("forward_date"), item.get("performer"), item.get("title")),
    )


# --------------------------------------------------------------------------- #
# 云端删除（读者）——写入端 mark_remote_deleted 留在下载器
# --------------------------------------------------------------------------- #
def is_remote_deleted(conn: sqlite3.Connection, msg_id: int) -> bool:
    """该消息是否已被我们从 Telegram 收藏里删掉（表不存在时视为未删）。"""
    try:
        row = conn.execute("SELECT 1 FROM deleted_messages WHERE msg_id=?",
                           (int(msg_id),)).fetchone()
        return row is not None
    except sqlite3.DatabaseError:
        return False


# --------------------------------------------------------------------------- #
# 失败下载流水（failed_downloads）
# --------------------------------------------------------------------------- #
def record_failed_download(conn: sqlite3.Connection, item: dict, info: dict) -> bool:
    """把一条没下成的消息写入 failed_downloads（同 msg_id 覆盖为最新一次）。

    仅在 info['status'] 属于 FAILED_RECORD_STATUSES 时写入；其余状态视为正常
    跳过/成功，不记（成功入库由 clear_failed_download 负责删除旧记录）。
    返回是否写入。任何库错误都不抛出——失败记账不能拖垮下载本身。
    """
    status = info.get("status")
    if status not in FAILED_RECORD_STATUSES:
        return False
    try:
        conn.execute(
            "INSERT OR REPLACE INTO failed_downloads(msg_id,status,error,attempts,"
            "received,kind,name,size,path,date,failed_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                int(item["id"]), status, info.get("error"), info.get("attempts"),
                info.get("partial"), item.get("kind"), item.get("file_name"),
                item.get("size"), info.get("path") or item.get("rel_path"),
                item.get("date"), datetime.now(timezone.utc).isoformat(),
            ),
        )
    except sqlite3.DatabaseError:
        return False
    return True


def clear_failed_download(conn: sqlite3.Connection, msg_id: int) -> None:
    """消息已成功入库（downloaded/exists）时清掉它的失败记录。"""
    try:
        conn.execute("DELETE FROM failed_downloads WHERE msg_id=?", (int(msg_id),))
    except sqlite3.DatabaseError:
        pass


def backfill_failed_downloads(conn: sqlite3.Connection, records: dict) -> dict:
    """用存量 messages.jsonl 一次性重建 failed_downloads（不需要登录 Telegram）。

    口径：
      - records 里 file.status 属于失败集合的 → 写入 failed_downloads；
      - 其余（成功/正常跳过）→ 确保 failed_downloads 里没有该 msg_id 的残留。
    返回 {"scanned": N, "written": N, "cleared": N}。调用方负责 commit。
    """
    scanned = written = cleared = 0
    for mid, rec in records.items():
        info = rec.get("file")
        if not isinstance(info, dict):
            continue
        scanned += 1
        if info.get("status") in FAILED_RECORD_STATUSES:
            item = {
                "id": mid,
                "kind": rec.get("kind"),
                "size": info.get("size"),
                "date": rec.get("date"),
                "file_name": info.get("name"),
                "rel_path": info.get("path"),
            }
            if record_failed_download(conn, item, info):
                written += 1
        else:
            cleared += 1
            clear_failed_download(conn, mid)
    return {"scanned": scanned, "written": written, "cleared": cleared}



# --------------------------------------------------------------------------- #
# 标签提取与相册继承
# --------------------------------------------------------------------------- #
def resolve_tags(items: list[dict]) -> None:
    """相册（grouped_id 相同）内的所有文件继承该相册的描述与标签。

    收藏里的相册只有首条消息带描述，其余为空，必须按 grouped_id 归组继承。
    没有标签的相册保持空列表，文件依然会被索引，方便后续回填。
    """
    groups: dict[int, dict] = {}
    for it in items:
        gid = it["grouped_id"]
        if gid is None:
            continue
        group = groups.setdefault(gid, {"head": it, "captions": []})
        if it["id"] < group["head"]["id"]:
            group["head"] = it
        if it["caption"]:
            group["captions"].append(it["caption"])

    for group in groups.values():
        texts = list(dict.fromkeys(group["captions"]))
        caption = group["head"]["caption"] or (texts[0] if texts else "")
        tags: list[str] = []
        for text in texts:
            for tag in extract_tags(text):
                if tag not in tags:
                    tags.append(tag)
        group["caption"] = caption
        group["tags"] = tags

    for it in items:
        gid = it["grouped_id"]
        if gid is None:
            it["tags"] = extract_tags(it["caption"])
        else:
            group = groups[gid]
            it["caption"] = group["caption"]
            it["tags"] = list(group["tags"])
