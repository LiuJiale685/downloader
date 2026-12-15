"""TDLib (tdjson) 下载引擎 —— Telethon 的替代层。

背景：Telethon 无论多少连接总吞吐恒定 0.5-0.6MB/s（服务端按连接摊薄），
TDLib 同账号同代理实测 1.75-2.4MB/s（见 限速问题诊断.md 第三节）。

设计要点：
- 进程内单例（同一 db 目录禁止第二个 TDLib 实例，binlog/db 会互相锁）。
- 唯一接收线程阻塞调 td_receive（释放 GIL），按 @extra 关联 Future，
  协程侧 asyncio.wrap_future —— 天然跨线程跨事件循环，兼容 server.py
  每个任务线程各自 asyncio.run 新建 loop 的用法。
- updateFile 按 file_id 查订阅表，call_soon_threadsafe 回投捕获的 loop。
- 网络重连 TDLib 内部自理，这里不做断线重连逻辑。
- 消息适配器把 TDLib message JSON 转成 Telethon-msg 形状的轻量对象，
  使 tg_saver 的 classify/target_name/扫描逻辑零改动。
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import mimetypes
import os
import re
import shutil
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    import tdjson
except ImportError:
    raise SystemExit("缺少依赖，请先运行: pip install tdjson")

TD_DB_DIR = Path(__file__).resolve().parent / "tdlib_db"
TD_FILES_DIR = TD_DB_DIR / "files"
# 跨进程互斥锁文件（优化方案 C3）；放在 db 目录里，跟着库一起搬
LOCK_FILE_NAME = ".engine.lock"
# testProxy 预检用的 @extra 标记，避免和引擎里其他请求的应答混淆
PROBE_EXTRA = "__proxy_probe__"

_RE_RETRY_AFTER = re.compile(r"retry after (\d+)", re.IGNORECASE)

# 下载过程中连续这么久没有任何进度更新，判定为停滞并交给上层重试，
# 避免文件在缓存里已完整（不会再推 updateFile）或网络静默卡死时永久等待。
# 下载页可热调整（见 set_stall_timeout）：download_file 的 while 每轮重新读全局，
# 改动对进行中的文件最迟下一个轮询周期（<=0.5s）生效，无需重启服务。
STALL_TIMEOUT_DEFAULT = 300.0
STALL_TIMEOUT = STALL_TIMEOUT_DEFAULT
STALL_MIN = 10.0    # 下限：再短容易把慢速大文件误判成停滞
STALL_MAX = 3600.0  # 上限：一小时，避免真正卡死后长期不重试


def set_stall_timeout(seconds) -> float:
    """运行期调整停滞判定阈值（秒），返回钳制后的值。

    只赋值模块全局变量，download_file 每轮循环重新读取，因此跨线程调用安全
    （CPython 下全局赋值原子），且对正在下载的文件自动生效。
    """
    global STALL_TIMEOUT
    try:
        value = float(seconds)
    except (TypeError, ValueError):
        value = STALL_TIMEOUT_DEFAULT
    STALL_TIMEOUT = min(max(value, STALL_MIN), STALL_MAX)
    return STALL_TIMEOUT


def get_stall_timeout() -> float:
    return STALL_TIMEOUT

# 缩略图落盘命名（<库>/.thumbs/<sha256>.thumb）的唯一定义已反转到契约层：
# 下载端从 contracts_dl 取用，此处仅转出，供本模块回填缩略图时调用。
from contracts_dl import THUMBS_DIR_NAME, THUMB_SUFFIX, thumb_file  # noqa: E402,F401



# --------------------------------------------------------------------------- #
# 跨进程互斥（优化方案 C3）
#
# 同一 tdlib_db 只能有一个 TDLib 实例（binlog/db 会互相锁），原先只靠文档纪律：
# CLI 和 Web 同时跑时，后起的那个会拿到 TDLib 内部一句含糊的 "database is locked"
# 甚至写坏 binlog。这里用操作系统的文件锁做真正的互斥：
# - 进程活着就持锁，正常退出/崩溃/被 kill 都由内核释放，不会留下要人工删的死锁文件；
# - 锁文件里写 pid + 启动时间 + 用途，被占用时能告诉用户到底是哪个进程在跑。
# --------------------------------------------------------------------------- #
class InstanceBusy(RuntimeError):
    """另一个进程正占用同一个 TDLib db 目录。"""

    def __init__(self, holder: str, lock_path: Path) -> None:
        self.holder = holder
        self.lock_path = lock_path
        who = f"（{holder}）" if holder else ""
        super().__init__(
            f"另一个进程正在使用 TDLib{who}，同一个 tdlib_db 只能有一个实例。"
            f"请先停掉它（命令行按 Ctrl+C / 关闭 Web 服务）再重试。"
            f"确认没有进程在跑时，可删除锁文件 {lock_path}")


if os.name == "nt":  # Windows：字节区间锁，按文件句柄计，同进程两个句柄也会互斥
    import msvcrt

    # 锁在内容之后的固定偏移上：Windows 上被锁住的字节别人读不了，
    # 锁 0 号字节会导致「抢锁失败时读不出持有者是谁」。
    _LOCK_OFFSET = 4096

    def _lock_file(fh) -> None:
        fh.seek(_LOCK_OFFSET)
        msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)

    def _unlock_file(fh) -> None:
        fh.seek(_LOCK_OFFSET)
        msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
else:  # POSIX：flock 按 open file description 计，两次 open 同样互斥
    import fcntl

    def _lock_file(fh) -> None:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _unlock_file(fh) -> None:
        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _read_holder(fh) -> str:
    """读锁文件里记的持有者信息（pid 启动时间 用途）。"""
    try:
        fh.seek(0)
        return " ".join(fh.read().split())
    except (OSError, ValueError):
        return ""


class InstanceLock:
    """同一目录的独占锁；用法 `lock = InstanceLock(path, purpose).acquire()`。

    注意必须持有 acquire() 的返回值：锁跟着这个对象（及其文件句柄）活着，
    对象被 GC 时句柄关闭、锁随之释放。`InstanceLock(p).acquire()` 这种不接返回值
    的写法会立刻丢锁。
    """

    def __init__(self, path: Path, purpose: str = "") -> None:
        self.path = Path(path)
        self.purpose = purpose
        self._fh = None

    def acquire(self) -> "InstanceLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fh = open(self.path, "a+", encoding="utf-8")
        try:
            _lock_file(fh)
        except OSError:
            holder = _read_holder(fh)
            try:
                fh.close()
            except OSError:
                pass
            raise InstanceBusy(holder, self.path) from None
        try:  # 抢到锁才写持有者信息，避免和持有者互相覆盖
            fh.seek(0)
            fh.truncate()
            stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            fh.write(f"pid={os.getpid()} since={stamp}"
                     f"{' ' + self.purpose if self.purpose else ''}\n")
            fh.flush()
        except OSError:
            pass
        self._fh = fh
        return self

    def release(self) -> None:
        fh, self._fh = self._fh, None
        if fh is None:
            return
        try:
            _unlock_file(fh)
        except OSError:
            pass
        try:
            fh.close()
        except OSError:
            pass

    @property
    def held(self) -> bool:
        return self._fh is not None

    def __enter__(self) -> "InstanceLock":
        return self.acquire()

    def __exit__(self, *exc) -> None:
        self.release()

    def __del__(self) -> None:
        try:
            self.release()
        except Exception:
            pass

SERVICE_CONTENT_TYPES = {
    # 这些是服务/系统消息（对应 Telethon 的 msg.action），扫描时跳过
    "messageBasicGroupChatCreate", "messageSupergroupChatCreate",
    "messageChatChangeTitle", "messageChatChangePhoto", "messageChatDeletePhoto",
    "messageChatAddMembers", "messageChatJoinByLink", "messageChatDeleteMember",
    "messagePinMessage", "messageScreenshotTaken", "messageContactRegistered",
}


class TdError(Exception):
    """TDLib 返回的 error（非 429）。"""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


class TdFloodWait(TdError):
    """429 限流：seconds 秒后重试。"""

    def __init__(self, seconds: int) -> None:
        super().__init__(429, f"Too Many Requests: retry after {seconds}")
        self.seconds = seconds


class DownloadAborted(Exception):
    """对齐 tg_saver 原语义：cancel 删断点，pause/finish 保留断点。"""

    def __init__(self, preserve: bool = False, reason: str = "cancel") -> None:
        super().__init__("download aborted")
        self.preserve = preserve
        self.reason = reason


def sender_user_id(m: dict) -> int | None:
    """取消息发送者的 user_id（只认普通用户，匿名/频道发言不算）。

    兼容两种 TDLib 字段形状：
    - 新：`sender_id: {"@type": "messageSenderUser", "user_id": N}`
    - 旧：`sender_user_id: N`
    频道/群身份发言（messageSenderChat）返回 None，交给调用方按「非白名单」处理。
    """
    sid = m.get("sender_id")
    if isinstance(sid, dict):
        if sid.get("@type") == "messageSenderUser":
            uid = sid.get("user_id")
            return int(uid) if uid else None
        return None
    legacy = m.get("sender_user_id")
    return int(legacy) if legacy else None


class TdFile:
    """模拟 Telethon msg.file 的属性形状。"""

    __slots__ = ("name", "size", "mime_type", "ext", "id", "expected_size", "unique_id")

    def __init__(self, file_obj: dict | None, name: str | None, mime: str) -> None:
        self.id = file_obj.get("id") if file_obj else None
        self.size = (file_obj.get("size") or file_obj.get("expected_size")) if file_obj else None
        self.expected_size = file_obj.get("expected_size") if file_obj else None
        # Telegram 的 file_unique_id（内容身份）：跨消息、跨转发稳定不变，用于判重。
        # 转发每次 remote.id 都会变，不能用于判重；unique_id 才稳定。
        self.unique_id = ((file_obj.get("remote") or {}).get("unique_id")) if file_obj else None
        self.mime_type = mime or ""
        self.name = name
        ext = ""
        if name and "." in name:
            ext = Path(name).suffix
        if not ext and mime:
            ext = mimetypes.guess_extension(mime.split(";")[0].strip()) or ""
        self.ext = ext


class TdMessage:
    """TDLib message JSON → Telethon-msg 形状适配器。

    classify()/target_name()/扫描逻辑只用到这些属性：
    .id .date .message .action .grouped_id .photo .video .voice .audio .file
    """

    __slots__ = ("id", "date", "message", "action", "grouped_id", "content_type",
                 "photo", "video", "voice", "audio", "animation", "sticker", "file",
                 "width", "height", "forward_from", "forward_from_id", "forward_date",
                 "performer", "title", "raw")

    def __init__(self, m: dict) -> None:
        self.id = m["id"]
        self.date = datetime.fromtimestamp(m.get("date") or 0, tz=timezone.utc)
        self.raw = m
        album = m.get("media_album_id") or 0
        self.grouped_id = album if album else None  # 0 表示无相册 → None

        content = m.get("content") or {}
        ctype = content.get("@type", "")
        self.content_type = ctype
        self.action = ctype if ctype in SERVICE_CONTENT_TYPES else None
        self.photo = content.get("photo") if ctype == "messagePhoto" else None
        self.video = content.get("video") if ctype == "messageVideo" else None
        self.voice = content.get("voice_note") if ctype == "messageVoiceNote" else None
        self.audio = content.get("audio") if ctype == "messageAudio" else None
        self.animation = content.get("animation") if ctype == "messageAnimation" else None
        self.sticker = content.get("sticker") if ctype == "messageSticker" else None

        # 媒体尺寸（照片取实际下载的最大 size）；转发来源用于溯源，本地无法后补
        self.width, self.height = _content_size(content)
        self.forward_from, self.forward_from_id, self.forward_date = _parse_forward(m)
        self.performer = (self.audio or {}).get("performer") or None
        self.title = (self.audio or {}).get("title") or None

        if ctype == "messageText":
            self.message = (content.get("text") or {}).get("text", "")
            self.file = None
            return

        # 媒体消息：caption 是描述文本
        self.message = (content.get("caption") or {}).get("text", "")
        self.file = _extract_file(content)

    @property
    def file_id(self) -> int | None:
        return self.file.id if self.file else None

    @property
    def unique_id(self) -> str | None:
        """文件的内容身份（Telegram file_unique_id），判重用；无文件时为 None。"""
        return self.file.unique_id if self.file else None

    @property
    def duration(self) -> int | None:
        """音视频时长（秒）；TDLib 的 video/audio/voice/animation 都带 duration。"""
        for media in (self.video, self.voice, self.audio, self.animation):
            if media:
                value = media.get("duration")
                if value:
                    return int(value)
        return None

    @property
    def thumb_file_id(self) -> int | None:
        return thumb_file_id(self.raw.get("content") or {})


def _largest_photo_size(photo: dict | None) -> dict | None:
    """取用于下载的最大照片尺寸（最后一个带文件 id 的 size）。"""
    best = None
    for s in (photo or {}).get("sizes") or []:
        if (s.get("photo") or {}).get("id"):
            best = s
    return best


def _content_size(content: dict) -> tuple[int | None, int | None]:
    """媒体原始宽高：照片取下载用最大 size，视频/GIF 取自身字段。"""
    ctype = content.get("@type", "")
    if ctype == "messagePhoto":
        best = _largest_photo_size(content.get("photo"))
        if best:
            return best.get("width") or None, best.get("height") or None
    elif ctype == "messageVideo":
        v = content.get("video") or {}
        return v.get("width") or None, v.get("height") or None
    elif ctype == "messageAnimation":
        a = content.get("animation") or {}
        return a.get("width") or None, a.get("height") or None
    return None, None


def _parse_forward(m: dict) -> tuple[str | None, int | None, str | None]:
    """解析转发来源：返回 (名称/签名, 来源 id, 原始发布时间 ISO)。

    TDLib 的 origin 只带 id（用户/群/频道），名称需另行解析，原始 JSON
    已由扫描阶段整条快照保留，可离线补名称。
    """
    info = m.get("forward_info") or {}
    origin = info.get("origin") or {}
    otype = origin.get("@type")
    name = None
    fid = None
    if otype == "messageOriginUser":
        fid = origin.get("sender_user_id")
    elif otype == "messageOriginHiddenUser":
        name = origin.get("sender_name") or "Hidden"
    elif otype == "messageOriginChat":
        fid = origin.get("sender_chat_id")
        name = origin.get("author_signature") or None
    elif otype == "messageOriginChannel":
        fid = origin.get("chat_id")
        name = origin.get("author_signature") or None
    fdate = None
    ts = info.get("date")
    if ts:
        fdate = datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
    return name, (int(fid) if fid else None), fdate


def _extract_file(content: dict) -> TdFile | None:
    """按 content 类型提取文件信息（注意 TDLib 字段名：video.video / document.document）。"""
    ctype = content.get("@type", "")
    if ctype == "messagePhoto":
        best = _largest_photo_size(content.get("photo"))
        if best is None:
            return None
        return TdFile(best["photo"], None, "image/jpeg")
    if ctype == "messageVideo":
        v = content.get("video") or {}
        return TdFile(v.get("video"), v.get("file_name"), v.get("mime_type", ""))
    if ctype == "messageDocument":
        d = content.get("document") or {}
        return TdFile(d.get("document"), d.get("file_name"), d.get("mime_type", ""))
    if ctype == "messageAudio":
        a = content.get("audio") or {}
        return TdFile(a.get("audio"), a.get("file_name"), a.get("mime_type", ""))
    if ctype == "messageVoiceNote":
        v = content.get("voice_note") or {}
        return TdFile(v.get("voice"), None, v.get("mime_type", ""))
    if ctype == "messageAnimation":
        a = content.get("animation") or {}
        return TdFile(a.get("animation"), a.get("file_name"), a.get("mime_type", ""))
    if ctype == "messageSticker":
        s = content.get("sticker") or {}
        return TdFile(s.get("sticker"), None, s.get("mime_type", ""))
    return None


def _pick_thumb_size(sizes: list[dict] | None, target: int = 320) -> dict | None:
    """从 Photo.sizes 里挑一个适合列表预览的小图。

    优先选宽度不小于 target 的最小尺寸；都不够大时退回最大的可用尺寸。
    """
    best = None
    for s in sizes or []:
        if not (s.get("photo") or {}).get("id"):
            continue
        w = s.get("width") or 0
        if best is None:
            best = s
            continue
        bw = best.get("width") or 0
        if w >= target:
            if bw < target or w < bw:
                best = s
        elif bw < target and w > bw:
            best = s
    return best


def _thumb_photo(content: dict) -> dict | None:
    """取出各类消息内容里自带的缩略图 Photo（TDLib 已生成，无需本地转码）。"""
    ctype = content.get("@type", "")
    if ctype == "messagePhoto":
        return content.get("photo")
    if ctype == "messageVideo":
        return (content.get("video") or {}).get("thumbnail")
    if ctype == "messageDocument":
        return (content.get("document") or {}).get("thumbnail")
    if ctype == "messageAudio":
        return (content.get("audio") or {}).get("thumbnail")
    if ctype == "messageAnimation":
        return (content.get("animation") or {}).get("thumbnail")
    if ctype == "messageSticker":
        return (content.get("sticker") or {}).get("thumbnail")
    return None


def thumb_file_id(content: dict) -> int | None:
    """消息自带的缩略图文件 id；没有则返回 None。

    注意 TDLib 有两种形状：photo 用 sizes 列表，其他媒体的 thumbnail
    直接带一个 file（如 video.thumbnail / document.thumbnail）。
    """
    thumb = _thumb_photo(content) or {}
    direct = (thumb.get("file") or {}).get("id")
    if direct:
        return direct
    size = _pick_thumb_size(thumb.get("sizes"))
    return ((size or {}).get("photo") or {}).get("id")


MT_HEX_RE = re.compile(r"^[0-9a-fA-F]+$")


def _mt_secret_ok(hexed: str) -> bool:
    """TDLib 1.8.71 实测只认这三种形状（其余一律 Unsupported proxy secret）：

    - 32 字符：普通 MTProto（16 字节）；
    - 34 字符且以 dd 开头：fake TLS（17 字节，域名内嵌在 TLS SNI）；
    - 长于 34 且以 ee 开头：ee 形式（17 字节 secret + 十六进制域名后缀）。
    dd 带域名后缀会被 TDLib 拒绝，所以不能自作主张把 ee 改成 dd。
    """
    if not hexed or len(hexed) % 2 or not MT_HEX_RE.match(hexed):
        return False
    if len(hexed) == 32:
        return True
    if len(hexed) == 34:
        return hexed.lower().startswith("dd")
    return len(hexed) > 34 and hexed.lower().startswith("ee")


def mtproto_secret(secret: str | bytes) -> str:
    """把 MTProto 代理 secret 归一成 TDLib 要的 hex 字符串。

    支持：16/17 字节 hex、t.me 链接里的 base64url（可无 padding）、原始 bytes。
    也接受长于 34 字符的 ee 形式（secret + 域名后缀），原样透传给 TDLib。
    形状不合法抛 ValueError，避免把错的东西塞给 TDLib 后只换来一句
    “Unsupported proxy secret”。
    """
    if isinstance(secret, (bytes, bytearray)):
        candidates = [bytes(secret).hex()]
    else:
        text = (secret or "").strip()
        if not text:
            raise ValueError("mtproto 代理缺少 secret")
        candidates = []
        if MT_HEX_RE.match(text):
            candidates.append(text.lower())
        import base64
        padded = text + "=" * (-len(text) % 4)
        try:
            candidates.append(base64.urlsafe_b64decode(padded).hex())
        except Exception:
            pass
    for cand in candidates:
        if _mt_secret_ok(cand):
            return cand
    shown = secret if isinstance(secret, str) else "<bytes>"
    raise ValueError(
        f"无法识别的 mtproto secret（{shown!r}）：需要 32 位十六进制（16 字节）、"
        "dd 开头的 34 位（fake TLS），或 t.me 链接里的 base64 形式")



def mask_secret(secret: str | None, keep: int = 6) -> str:
    """日志/界面里只露 secret 的头几位。"""
    if not secret:
        return ""
    s = str(secret)
    return s[:keep] + "…" if len(s) > keep + 2 else s[:2] + "…"


def _proxy_request(proxy: tuple | None) -> dict | None:
    """把代理元组转成新版嵌套 addProxy 请求。

    形状：('socks5', host, port) / ('http', host, port)
    / ('mtproto', host, port, secret_hex)。返回 None 表示无需代理；
    socks4 不被 TDLib 支持，直接报错。
    """
    if not proxy:
        return None
    kind, host, port = proxy[0], proxy[1], proxy[2]
    if kind == "socks4":
        raise SystemExit("TDLib 不支持 socks4 代理，请改用 socks5 / http / mtproto")
    if kind == "socks5":
        ptype = {"@type": "proxyTypeSocks5", "username": "", "password": ""}
    elif kind in ("mtproto", "mtproxy"):
        # MTProto 代理：TDLib 直接与代理服务器讲 MTProto，secret 必须是 hex。
        # 与 socks5/http 的差别在于——流量出口是代理服务器自己的 IP，不经过
        # 机场的隧道，所以绕开“按出口做的 Telegram 限速”。
        secret = proxy[3] if len(proxy) > 3 else ""
        try:
            secret_hex = mtproto_secret(secret)
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
        ptype = {"@type": "proxyTypeMtproto", "secret": secret_hex}
    else:
        ptype = {"@type": "proxyTypeHttp", "username": "", "password": "",
                 "http_only": False}
    return {
        "@type": "addProxy",
        "proxy": {"@type": "proxy", "id": 0, "server": host, "port": int(port),
                  "type": ptype},
        "enable": True,
    }


def test_proxy(proxy: tuple | None, dc_id: int = 2,
               timeout: float = 10.0) -> tuple[bool, str]:
    """用 TDLib 的 testProxy 预检代理能否走到指定 DC（默认 DC2）。

    不需要登录、不碰 tdlib_db，因此可以在服务运行期间单独跑，用来在切换
    代理前先确认“这个 MTProto 代理到底通不通”，而不是改完配置才发现报错。
    返回 (是否连通, 说明文字)。
    """
    if not proxy:
        return True, "未使用代理"
    kind = proxy[0]
    if kind not in ("socks5", "http", "mtproto", "mtproxy"):
        return False, f"testProxy 不支持 {kind}"
    req = _proxy_request(proxy)
    if req is None:
        return True, "未使用代理"
    body = {"@type": "testProxy", "proxy": req["proxy"],
            "dc_id": int(dc_id), "timeout": float(timeout)}

    eng = current_engine()
    if eng is not None:
        # 必须借引擎的接收线程：TDLib 规定 td_receive 只能由同一个固定线程调用，
        # 另起客户端在本线程 receive 会和引擎的接收线程撞车并直接崩掉进程
        # （2026-12-08 实测：Client.cpp:285 "Receive must not be called
        # simultaneously from two different threads"）。
        try:
            asyncio.run(eng.request(body, timeout=timeout + 8))
            return True, f"代理可用（dc_id={dc_id}）"
        except TdError as exc:
            return False, str(exc)
        except Exception as exc:  # 事件循环/收包异常都不要把 HTTP 线程带崩
            return False, f"检活异常: {exc}"

    # 没有引擎（例如命令行单独检活）：独立客户端 + 本线程独占 receive 是安全的
    try:
        tdjson.td_execute(json.dumps(
            {"@type": "setLogVerbosityLevel", "new_verbosity_level": 0}).encode())
    except Exception:
        pass
    body["@extra"] = PROBE_EXTRA
    cid = tdjson.td_create_client_id()
    tdjson.td_send(cid, json.dumps(body).encode())
    deadline = time.monotonic() + timeout + 8
    while time.monotonic() < deadline:
        raw = tdjson.td_receive(0.5)
        if not raw:
            continue
        ev = json.loads(raw)
        if ev.get("@extra") != PROBE_EXTRA:
            continue
        if ev.get("@type") == "ok":
            return True, f"代理可用（dc_id={dc_id}）"
        return False, (f"[{ev.get('code')}] {ev.get('message', '检活失败')}".strip())
    return False, "检活超时"


class TDEngine:
    """进程内唯一的 TDLib 实例封装。用 get_engine() 获取。"""

    def __init__(self, api_id: int, api_hash: str, proxy: tuple | None = None,
                 db_dir: Path = TD_DB_DIR) -> None:
        self._db_dir = Path(db_dir)
        self._files_dir = self._db_dir / "files"
        self._db_dir.mkdir(parents=True, exist_ok=True)
        self._api_id = int(api_id)
        self._api_hash = api_hash
        self._proxy = proxy
        # 每换一次代理就 +1：在传的下载据此立刻重试，而不是干等停滞超时
        self._proxy_gen = 0

        # 跨进程互斥：抢不到锁说明别的进程正开着同一个 db 目录（方案 C3）。
        # 必须在 td_create_client_id 之前抢，那时 TDLib 已经开始碰 binlog 了。
        self._lock = InstanceLock(self._db_dir / LOCK_FILE_NAME,
                                  purpose="tdlib").acquire()
        try:
            self._cid = tdjson.td_create_client_id()
        except Exception:
            self._lock.release()
            raise
        self._closed = False
        self._started = False
        self._ready = False  # authorizationStateReady

        # 降低 TDLib 内部日志级别（默认会向 stdout 刷 [3]/[4] 级日志）
        try:
            tdjson.td_execute(json.dumps(
                {"@type": "setLogVerbosityLevel", "new_verbosity_level": 1}
            ).encode())
        except Exception:
            pass

        self._pending: dict[str, concurrent.futures.Future] = {}
        self._pending_lock = threading.Lock()
        self._file_subs: dict[int, tuple] = {}  # file_id -> (loop, callback)
        self._file_subs_lock = threading.Lock()

        # 通用 update 订阅表：@type -> [(token, loop, callback)]。
        # 监听器（watch.py）是唯一使用者；无订阅者的 update 仍然丢弃。
        self._update_subs: dict[str, list[tuple[int, object, object]]] = {}
        self._update_subs_lock = threading.Lock()
        self._update_seq = 0

        self._auth_state: str | None = None
        self._auth_cond = threading.Condition()
        self._extra_seq = 0
        self._extra_lock = threading.Lock()

        self._thread = threading.Thread(target=self._recv_loop,
                                        name="tdjson-recv", daemon=True)
        self._thread.start()

    # ------------------------------------------------------------------ #
    # 接收线程
    # ------------------------------------------------------------------ #
    def _recv_loop(self) -> None:
        while not self._closed:
            try:
                r = tdjson.td_receive(1.0)
            except Exception:
                time.sleep(1.0)
                continue
            if not r:
                continue
            try:
                u = json.loads(r)
            except Exception:
                continue
            t = u.get("@type")

            extra = u.get("@extra")
            if extra:
                with self._pending_lock:
                    fut = self._pending.pop(extra, None)
                if fut is not None and not fut.cancelled():
                    fut.set_result(u)
                continue

            if t == "updateAuthorizationState":
                with self._auth_cond:
                    self._auth_state = u["authorization_state"].get("@type")
                    self._auth_cond.notify_all()
            elif t == "updateFile":
                self._dispatch_file(u.get("file") or {})
            else:
                # 其余 update 先查订阅表（监听器），无人订阅才丢弃
                self._dispatch_update(t, u)

    def _dispatch_file(self, file_obj: dict) -> None:
        fid = file_obj.get("id")
        if fid is None:
            return
        with self._file_subs_lock:
            sub = self._file_subs.get(fid)
        if sub is None:
            return
        loop, cb = sub
        try:
            loop.call_soon_threadsafe(lambda: _safe_call(cb, file_obj))
        except RuntimeError:  # loop 已关闭
            pass

    def _dispatch_update(self, t: str, update: dict) -> None:
        """把指定 @type 的 update 投递给订阅者（通常在监听器自己的 loop 里）。

        订阅表可能为空（无监听器时），此时与旧行为一致：直接丢弃。
        单个订阅者回调抛异常不影响其它订阅者（_safe_call 内部吞掉）。
        """
        with self._update_subs_lock:
            subs = list(self._update_subs.get(t) or ())
        for _token, loop, cb in subs:
            try:
                loop.call_soon_threadsafe(lambda c=cb: _safe_call(c, update))
            except RuntimeError:  # 订阅方 loop 已关闭：静默跳过
                continue

    def subscribe_updates(self, types: list[str] | tuple[str, ...], loop,
                          callback) -> int:
        """订阅若干 @type 的 update；返回订阅 token，供 unsubscribe_updates 退订。

        callback(update_dict) 会在 loop 所在线程被调用；必须是非阻塞的
        轻量函数（通常只是 put 进 asyncio 队列）。
        """
        with self._update_subs_lock:
            self._update_seq += 1
            token = self._update_seq
            for t in types:
                self._update_subs.setdefault(t, []).append((token, loop, callback))
        return token

    def unsubscribe_updates(self, token: int) -> None:
        """退订：移除该 token 名下所有 @type 的订阅。"""
        with self._update_subs_lock:
            for t in list(self._update_subs):
                kept = [s for s in self._update_subs[t] if s[0] != token]
                if kept:
                    self._update_subs[t] = kept
                else:
                    self._update_subs.pop(t, None)

    # ------------------------------------------------------------------ #
    # 请求
    # ------------------------------------------------------------------ #
    def _next_extra(self) -> str:
        with self._extra_lock:
            self._extra_seq += 1
            return f"eng{self._extra_seq}"

    async def request(self, obj: dict, timeout: float = 60.0) -> dict:
        """异步请求：send + 等待带 @extra 的响应。error 响应会抛 TdError/TdFloodWait。"""
        if self._closed:
            raise TdError(-1, "engine closed")
        extra = self._next_extra()
        obj = dict(obj)
        obj["@extra"] = extra
        fut: concurrent.futures.Future = concurrent.futures.Future()
        with self._pending_lock:
            self._pending[extra] = fut
        tdjson.td_send(self._cid, json.dumps(obj).encode("utf-8"))
        try:
            resp = await asyncio.wait_for(asyncio.wrap_future(fut), timeout)
        except asyncio.TimeoutError:
            with self._pending_lock:
                self._pending.pop(extra, None)
            raise TdError(408, f"请求超时: {obj.get('@type')}")
        if resp.get("@type") == "error":
            raise _make_error(resp)
        return resp

    def _send_raw(self, obj: dict) -> None:
        """发一条不等待响应的请求（用于激活流、日志开关等）。"""
        tdjson.td_send(self._cid, json.dumps(obj).encode("utf-8"))

    # ------------------------------------------------------------------ #
    # 启动 / 登录
    # ------------------------------------------------------------------ #
    def start(self, timeout: float = 90.0) -> bool:
        """初始化（参数+代理+加密 key）。

        返回 True=已登录就绪；False=需要登录（调 ensure_login）。
        幂等：重复调用直接返回当前状态。
        """
        if self._started:
            return self._ready
        self._started = True
        # 激活：多客户端接口在首条请求前不推送任何 update
        self._send_raw({"@type": "getOption", "name": "version"})
        # 代理必须在任何登录网络活动之前配置（请求按序处理，先入队即先生效）
        proxy_req = _proxy_request(self._proxy)
        if proxy_req:
            self._send_raw(proxy_req)

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._auth_cond:
                st = self._auth_state
            if st is None:
                self._wait_auth(1.0)
                continue
            if st == "authorizationStateWaitTdlibParameters":
                self._send_raw({"@type": "setTdlibParameters",
                                "api_id": self._api_id,
                                "api_hash": self._api_hash,
                                "database_directory": str(self._db_dir),
                                "files_directory": str(self._files_dir),
                                "use_file_database": True,
                                "use_chat_info_database": True,
                                "use_message_database": True,
                                "use_secret_chats": False,
                                "system_language_code": "zh",
                                "device_model": "Desktop",
                                "system_version": "Windows",
                                "application_version": "1.0",
                                "enable_storage_optimizer": True,
                                "database_encryption_key": ""})
                self._wait_auth(10.0)
            elif st == "authorizationStateWaitEncryptionKey":
                self._send_raw({"@type": "checkDatabaseEncryptionKey"})
                self._wait_auth(10.0)
            elif st == "authorizationStateReady":
                self._ready = True
                return True
            else:  # WaitPhoneNumber / WaitCode / WaitPassword / WaitRegistration
                return False
        raise TdError(408, "TDLib 初始化超时")

    def _wait_auth(self, timeout: float) -> None:
        with self._auth_cond:
            self._auth_cond.wait(timeout)

    @property
    def ready(self) -> bool:
        return self._ready

    async def ensure_login(self, phone: str, code_cb, pwd_cb) -> None:
        """走完登录状态机。code_cb/pwd_cb 是返回字符串的异步回调。"""
        if self._ready:
            return
        if not phone:
            raise RuntimeError("缺少手机号，请先在命令行运行：python tg_saver.py --login")
        while True:
            with self._auth_cond:
                st = self._auth_state
            if st == "authorizationStateReady":
                self._ready = True
                return
            if st == "authorizationStateWaitPhoneNumber":
                await self.request({"@type": "setAuthenticationPhoneNumber",
                                    "phone_number": phone,
                                    "allow_flash_call": False}, timeout=30)
            elif st == "authorizationStateWaitCode":
                code = await code_cb()
                await self.request({"@type": "checkAuthenticationCode", "code": code},
                                   timeout=30)
            elif st == "authorizationStateWaitPassword":
                pwd = await pwd_cb()
                await self.request({"@type": "checkAuthenticationPassword",
                                    "password": pwd}, timeout=30)
            elif st == "authorizationStateWaitRegistration":
                raise RuntimeError("该手机号未注册 Telegram，请先注册")
            else:
                await asyncio.get_running_loop().run_in_executor(
                    None, self._wait_auth, 2.0)
                continue
            await asyncio.get_running_loop().run_in_executor(
                None, self._wait_auth, 5.0)

    # ------------------------------------------------------------------ #
    # 消息
    # ------------------------------------------------------------------ #
    async def saved_chat_id(self) -> int:
        """Saved Messages 的 chat_id = 自己的 user_id（缓存）。"""
        if getattr(self, "_chat_id", None) is None:
            me = await self.request({"@type": "getMe"})
            self._chat_id = me["id"]
        return self._chat_id

    async def iter_history(self, before_id: int = 0):
        """从新到旧迭代 Saved Messages 消息。

        before_id>0 时从该 id（不含）往旧翻——用于扫描中断续扫。
        TDLib 坑：from_message_id=0 的首页只回最新 1 条，所以首页先取锚点再翻页。
        """
        chat_id = await self.saved_chat_id()
        anchor = int(before_id or 0)
        first = anchor == 0
        while True:
            if first:
                resp = await self.request(
                    {"@type": "getChatHistory", "chat_id": chat_id,
                     "from_message_id": 0, "offset": 0, "limit": 1})
                first = False
            else:
                resp = await self.request(
                    {"@type": "getChatHistory", "chat_id": chat_id,
                     "from_message_id": anchor, "offset": 0, "limit": 100},
                    timeout=120)
            msgs = resp.get("messages") or []
            if not msgs:
                return
            for m in msgs:
                yield TdMessage(m)
            anchor = msgs[-1]["id"]

    async def get_messages(self, ids: list[int]) -> dict[int, TdMessage]:
        """批量按 id 取消息；远端已删除的 id 不会出现在结果里。"""
        if not ids:
            return {}
        chat_id = await self.saved_chat_id()
        out: dict[int, TdMessage] = {}
        for start in range(0, len(ids), 100):
            chunk = [int(x) for x in ids[start:start + 100]]
            try:
                resp = await self.request(
                    {"@type": "getMessages", "chat_id": chat_id,
                     "message_ids": chunk}, timeout=120)
                for m in resp.get("messages") or []:
                    if m:
                        out[m["id"]] = TdMessage(m)
            except TdError:
                # 旧版本没有批量 getMessages：退化为逐条 getMessage
                for mid in chunk:
                    try:
                        m = await self.request(
                            {"@type": "getMessage", "chat_id": chat_id,
                             "message_id": mid}, timeout=60)
                        out[m["id"]] = TdMessage(m)
                    except TdError:
                        continue
        return out

    # ------------------------------------------------------------------ #
    # 下载
    # ------------------------------------------------------------------ #
    async def download_file(self, msg: TdMessage, target: Path,
                            on_progress=None, should_abort=None) -> int:
        """下载单条消息的媒体到 target。

        返回本次已收字节（用于暂停/失败时记录 partial）。
        抛 DownloadAborted（cancel 不保留 / pause+finish 保留 TDLib 侧残片）。
        """
        if msg.file is None or msg.file.id is None:
            raise TdError(400, "消息没有可下载的文件")
        file_id = msg.file.id
        size = msg.file.size
        loop = asyncio.get_running_loop()
        done_evt = asyncio.Event()
        state = {"file": None, "last_t": 0.0, "last_got": 0, "done": False,
                 "last_progress": time.monotonic()}

        def on_update(file_obj: dict) -> None:
            state["file"] = file_obj
            d = file_obj.get("local") or {}
            got = d.get("downloaded_size") or 0
            # 停滞判定只看「字节数是否增长」；TDLib 在断网重试期间会持续推送
            # downloaded_size 不变的状态更新，不能拿任何 updateFile 当作进度。
            if got > state["last_got"] or d.get("is_downloading_completed"):
                state["last_got"] = max(state["last_got"], got)
                state["last_progress"] = time.monotonic()
            if d.get("is_downloading_completed"):
                state["done"] = True
                done_evt.set()
            elif d.get("is_downloading_active") and got:
                now = time.monotonic()
                if on_progress and now - state["last_t"] >= 0.1:  # 100ms 节流
                    state["last_t"] = now
                    on_progress(got, file_obj.get("expected_size") or size)

        with self._file_subs_lock:
            self._file_subs[file_id] = (loop, on_update)
        try:
            # 恢复可能的暂停状态（上次 pause 的残片续传），失败忽略
            try:
                await self.request({"@type": "toggleDownloadIsPaused",
                                    "file_id": file_id, "is_paused": False},
                                   timeout=10)
            except TdError:
                pass
            resp = await self.request({"@type": "downloadFile", "file_id": file_id,
                                       "priority": 16, "offset": 0, "limit": 0},
                                      timeout=60)
            # downloadFile 直接返回 File。若该文件在 TDLib 缓存里已经完整，
            # TDLib 不会再次推送 updateFile，必须用返回值判定，否则会永久等待。
            seed = resp.get("file") or resp
            if seed.get("id") == file_id:
                state["file"] = seed
                state["last_progress"] = time.monotonic()
                local = seed.get("local") or {}
                state["last_got"] = max(state["last_got"],
                                        local.get("downloaded_size") or 0)
                if local.get("is_downloading_completed"):
                    state["done"] = True
                    done_evt.set()
            gen = self._proxy_gen
            while True:
                reason = should_abort() if should_abort else None
                if reason == "cancel":
                    try:
                        await self.request({"@type": "cancelDownload",
                                            "file_id": file_id,
                                            "only_if_pending": False}, timeout=30)
                    except TdError:
                        pass
                    _unlink_local(state)
                    raise DownloadAborted(preserve=False, reason="cancel")
                if reason in ("pause", "finish"):
                    try:
                        await self.request({"@type": "toggleDownloadIsPaused",
                                            "file_id": file_id, "is_paused": True},
                                           timeout=30)
                    except TdError:
                        pass
                    raise DownloadAborted(preserve=True, reason=reason)
                if self._proxy_gen != gen:
                    # 代理被热切换：TDLib 里这条文件的旧连接已经失效，且它不会
                    # 自己重连（实测会一直 0 字节直到停滞超时）。这里主动取消掉
                    # 残留下载再抛可重试错误，让上层立刻用新出口重新发起。
                    try:
                        await self.request({"@type": "cancelDownload",
                                            "file_id": file_id,
                                            "only_if_pending": False}, timeout=10)
                    except TdError:
                        pass
                    raise ConnectionError("代理已切换，重新建立连接")
                if not state["done"] and \
                        time.monotonic() - state["last_progress"] > STALL_TIMEOUT:
                    # 停滞判定成立：先取消 TDLib 后台下载。不取消的话 TDLib 会在
                    # 后台接着把文件下完，转重试时白捡一份完整缓存、瞬间完成，
                    # 起不到重新下载的作用。保留本地残片（不 _unlink_local），
                    # 重试时由 TDLib 断点续传从已收字节继续，流量不浪费。
                    try:
                        await self.request({"@type": "cancelDownload",
                                            "file_id": file_id,
                                            "only_if_pending": False}, timeout=10)
                    except TdError:
                        pass
                    raise TdError(408, f"下载停滞：超过 {int(STALL_TIMEOUT)}s 无进度")
                try:
                    await asyncio.wait_for(done_evt.wait(), timeout=0.5)
                    break
                except asyncio.TimeoutError:
                    continue

            src = _local_path(state)
            if not src or not Path(src).exists():
                raise TdError(500, "下载完成但拿不到本地文件路径")
            src = Path(src)
            actual = src.stat().st_size
            if size is not None and actual != size:
                raise IOError(f"文件大小不符: 期望 {size}B，实际 {actual}B")
            target = Path(target)
            target.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.replace(src, target)  # 同卷原子移动
            except OSError:
                shutil.move(str(src), str(target))  # 跨媒体库磁盘
            if on_progress and size:
                on_progress(size, size)
            return size or actual
        finally:
            with self._file_subs_lock:
                self._file_subs.pop(file_id, None)

    async def download_thumbnail(self, msg: TdMessage, dest_dir: Path,
                                 sha: str, *, overwrite: bool = False) -> bool:
        """把消息自带的 Telegram 缩略图另存为 dest_dir/<sha>.thumb。

        缩略图只有几十 KB，失败不影响主流程。已存在则直接跳过（返回 False 表示
        "这次没有新写文件"）；overwrite=True 时覆盖——本地抽帧（L2）产出的图允许
        被 Telegram 原生图替换，那是该视频的"官方封面"。
        图片/视频/文档/音频若 Telegram 没有提供缩略图，返回 False。
        """
        file_id = msg.thumb_file_id
        if file_id is None or not sha:
            return False
        dest = thumb_file(dest_dir, sha)
        if dest.exists() and not overwrite:
            return False

        loop = asyncio.get_running_loop()
        done_evt = asyncio.Event()
        state: dict = {"file": None}

        def on_update(file_obj: dict) -> None:
            state["file"] = file_obj
            if (file_obj.get("local") or {}).get("is_downloading_completed"):
                done_evt.set()

        with self._file_subs_lock:
            prev = self._file_subs.get(file_id)
            self._file_subs[file_id] = (loop, on_update)
        try:
            resp = await self.request(
                {"@type": "downloadFile", "file_id": file_id,
                 "priority": 32, "offset": 0, "limit": 0}, timeout=30)
            # 与主文件一样：缓存里已完整时不会再推 updateFile，必须看返回值
            seed = resp.get("file") or resp
            if seed.get("id") == file_id:
                state["file"] = seed
                if (seed.get("local") or {}).get("is_downloading_completed"):
                    done_evt.set()

            deadline = time.monotonic() + 30
            while not done_evt.is_set():
                if time.monotonic() > deadline:
                    return False
                try:
                    await asyncio.wait_for(done_evt.wait(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue

            src = _local_path(state)
            if not src or not Path(src).is_file():
                return False
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, dest)  # 保留 TDLib 缓存，复制而非移走
            return True
        except TdFloodWait:
            raise
        except (TdError, OSError):
            return False
        finally:
            with self._file_subs_lock:
                if prev is None:
                    self._file_subs.pop(file_id, None)
                else:
                    self._file_subs[file_id] = prev

    async def delete_messages(self, ids: list[int]) -> None:
        """从收藏里永久删除消息（revoke）。限流/重试由调用方处理。"""
        chat_id = await self.saved_chat_id()
        for start in range(0, len(ids), 100):
            chunk = [int(x) for x in ids[start:start + 100]]
            await self.request({"@type": "deleteMessages", "chat_id": chat_id,
                                "message_ids": chunk, "revoke": True}, timeout=120)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._send_raw({"@type": "close"})
        except Exception:
            pass
        self._thread.join(timeout=5)
        self._lock.release()  # 释放跨进程锁，让别的进程能接手

    # ------------------------------------------------------------------ #
    # 运行时换代理
    # ------------------------------------------------------------------ #
    def set_proxy(self, proxy: tuple | None) -> None:
        """在不重启进程的前提下换代理（被限速时最有用）。

        TDLib 的 addProxy 立刻生效，之后新建的连接都走新出口。已经在传的文件
        不会自己迁移到新连接（实测会一直 0 字节），所以这里把 _proxy_gen +1，
        download_file 轮询到代数变化后会取消残留下载并抛可重试错误，让上层
        马上用新出口重来。proxy 传 None 表示关掉代理改直连。
        """
        req = _proxy_request(proxy)
        if req is None:
            self._send_raw({"@type": "disableProxy"})
        else:
            self._send_raw(req)
        self._proxy = proxy
        self._proxy_gen += 1

    @property
    def proxy(self) -> tuple | None:
        return self._proxy


# ---------------------------------------------------------------------- #
# 模块级单例
# ---------------------------------------------------------------------- #
_ENGINE: TDEngine | None = None
_ENGINE_LOCK = threading.Lock()


def get_engine(api_id: int, api_hash: str, proxy: tuple | None = None) -> TDEngine:
    """获取进程内唯一 TDEngine 实例（懒创建）。"""
    global _ENGINE
    with _ENGINE_LOCK:
        if _ENGINE is None or _ENGINE._closed:
            _ENGINE = TDEngine(api_id, api_hash, proxy)
        return _ENGINE


def close_engine() -> None:
    """关闭并清空进程内单例（进程退出时落盘 binlog）。"""
    global _ENGINE
    with _ENGINE_LOCK:
        if _ENGINE is not None:
            _ENGINE.close()
            _ENGINE = None


def current_engine() -> TDEngine | None:
    """已创建的单例（没有则 None），供热切换代理等不建实例的场合使用。"""
    eng = _ENGINE
    return None if eng is None or eng._closed else eng


def _make_error(resp: dict) -> Exception:
    code = int(resp.get("code") or 0)
    message = str(resp.get("message") or "")
    m = _RE_RETRY_AFTER.search(message)
    if code == 429 and m:
        return TdFloodWait(int(m.group(1)))
    return TdError(code, message)


def _safe_call(cb, arg) -> None:
    try:
        cb(arg)
    except Exception:
        pass


def _local_path(state: dict) -> str | None:
    f = state.get("file") or {}
    return (f.get("local") or {}).get("path") or None


def _unlink_local(state: dict) -> None:
    """取消下载时尽力清掉 TDLib 侧残片（cancel=删断点语义）。"""
    p = _local_path(state)
    if p:
        try:
            Path(p).unlink(missing_ok=True)
        except OSError:
            pass
