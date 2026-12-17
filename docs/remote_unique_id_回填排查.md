# remote_unique_id 回填排查清单

目标：把 A 库（每个媒体库目录下的 `index.sqlite`）中 `files.remote_unique_id`
尽量补齐。该列是 Telegram 的 `file_unique_id`（内容身份，跨消息、跨转发稳定），
补齐后判重第 2 层（uid 精确命中）才会生效，而不是退化到第 3 层复合指纹。

预期收益：

- 未来扫描到的「同内容、不同消息」能直接命中 uid 判重；
- 采集对账（`server.py::_library_dup_lookup`）可用 uid 判定，不必退化成「同名同大小」；
- 存量同内容的重复行可被识别，为后续去重/清理提供依据。

---

## 0. 结论先说：现状有三个来源，其中两个有硬限制

| 来源 | 代码位置 | 能补什么 | 硬限制 |
| --- | --- | --- | --- |
| 历史原始快照 `raw_messages.jsonl.gz` | `tg_saver.py::backfill_unique_ids` | 快照含该 msg_id → 可离线补 | 只在「该库扫过」时写入，且增量扫描追平水位就停，水位以下无快照 |
| 非增量全量重扫（命中 `exists` 后 `index_file` 重写行） | `tg_saver.py::process_file` → `dl_store.py::index_file` | 文件仍在盘上时整行重写，顺带补 uid | 需文件在盘上；`index_file` 开头 `target.stat()` 失败直接返回，冷存/已移走的补不了 |
| 未来新下载 | 同上 | 新行天然带 uid | 只补新行，不回头补老行 |

另外有一条**目前走不通**的路，需要先确认是否要改代码：

- `backfill_metadata`（`--metadata-only`）会在线拉取消息并把原始 JSON 写进快照，
  但它的 UPDATE 语句只覆盖 `width/height/forward_*/performer/title`，
  **不写 `remote_unique_id`**（[tg_saver.py](file:///d:/workspaces/trae/downloader/tg_saver.py#L2128-L2137)）。
  也就是说「已有入库信息 + 在线重拉」这条路线目前只能间接生效：等 metadata-only
  跑完把 raw 快照写全，再跑一次 `--backfill-unique-ids`。

---

## 1. 排查：先量化缺口（只读，不改数据）

每个媒体库目录都是独立库，`libraries.json` 里有几个库就要看几个。
把下面脚本存成 `check_uid.py` 放在下载端仓库根目录执行：

```python
# check_uid.py —— 只读统计，不改任何数据
import json
import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def libs():
    cfg_path = ROOT / "libraries.json"
    cfg = json.loads(cfg_path.read_text("utf-8")) if cfg_path.exists() else {}
    items = cfg.get("libraries") or []
    if not items:
        items = [{"id": "default", "name": "default", "path": str(ROOT / "downloads")}]
    return [(l.get("id"), l.get("name"), Path(l["path"]).expanduser()) for l in items]


def stat(lib_id, name, out_dir):
    print(f"\n=== 库 {lib_id} ({name}) -> {out_dir}")
    db = out_dir / "index.sqlite"
    if not db.exists():
        print("  ! index.sqlite 不存在（库离线或从未下载），跳过")
        return
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    cols = {r[1] for r in conn.execute("PRAGMA table_info(files)")}
    if "remote_unique_id" not in cols:
        print("  ! files 表还没有 remote_unique_id 列：任意一次打开库会自动 ALTER")
        conn.close()
        return
    q = lambda sql: conn.execute(sql).fetchone()[0]
    total = q("SELECT COUNT(*) FROM files")
    text_rows = q("SELECT COUNT(*) FROM files WHERE kind='text' OR path LIKE '@text/%'")
    media = total - text_rows
    null_uid = q("SELECT COUNT(*) FROM files WHERE remote_unique_id IS NULL "
                 "AND kind<>'text' AND path NOT LIKE '@text/%'")
    print(f"  files 总行数        : {total}")
    print(f"  文本行(天然无 uid)  : {text_rows}")
    print(f"  媒体行              : {media}")
    pct = null_uid * 100 // media if media else 0
    print(f"  媒体行 uid 为 NULL  : {null_uid}  ({pct}%)")
    print("  按 kind 分布（uid 缺失）：")
    for kind, n in conn.execute(
            "SELECT kind, COUNT(*) FROM files WHERE remote_unique_id IS NULL "
            "AND kind<>'text' GROUP BY kind ORDER BY 2 DESC"):
        print(f"    {kind:10s} {n}")
    print("  第 3 层复合指纹各列 NULL 行数（NULL 会让指纹判重失效）：")
    for col in ("size", "duration", "width", "height", "name"):
        n = q(f"SELECT COUNT(*) FROM files WHERE {col} IS NULL AND kind<>'text'")
        print(f"    {col:9s} {n}")
    n, u = conn.execute(
        "SELECT COUNT(*), COUNT(DISTINCT remote_unique_id) FROM files "
        "WHERE remote_unique_id IS NOT NULL").fetchone()
    print(f"  已有 uid 行 {n}，去重后 {u}，同 uid 多出 {n - u} 行（同内容重复下载）")
    idx = [r[1] for r in conn.execute("PRAGMA index_list(files)")]
    print(f"  索引: {idx}")
    if "idx_files_ruid" not in idx:
        print("    ! 缺 idx_files_ruid：打开一次库会自动创建，否则第 2 层判重全表扫")
    raw = out_dir / "raw_messages.jsonl.gz"
    print(f"  raw 快照: "
          f"{'%.1f MB' % (raw.stat().st_size / 1048576) if raw.exists() else '不存在'}")
    msg_path = out_dir / "messages.jsonl"
    if msg_path.exists():
        recs = {}
        with msg_path.open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    recs[json.loads(line).get("id")] = line
                except json.JSONDecodeError:
                    continue
        with_uid = sum(1 for t in recs.values() if '"remote_unique_id": "' in t)
        print(f"  messages.jsonl: {len(recs)} 条记录，{with_uid} 条带 remote_unique_id")
    conn.close()


if __name__ == "__main__":
    for lid, lname, ld in libs():
        stat(lid, lname, ld)
```

判读要点：

- **媒体行 uid 为 NULL 的比例**就是工作量。接近 100% 说明这批内容全部在 uid 上线前入库。
- `duration/width/height` 大量 NULL → 第 3 层也不可靠，「靠第 3 层命中传播 uid」这条路同样指望不上。
- `已有 uid 行 / 去重后` 的差值说明库里已有多少同内容重复行，可作为补齐后去重的收益预估。
- `messages.jsonl` 带 uid 的比例是「当年扫描时就已有 uid」的上限参考。

---

## 2. 排查：raw 快照对本库缺口的覆盖率

`backfill_unique_ids` 的唯一输入是 `out_dir / raw_messages.jsonl.gz`，而且：

- **按库分开**，不是全局共享；
- 只在**非重试任务**的扫描循环里写入（[tg_saver.py](file:///d:/workspaces/trae/downloader/tg_saver.py#L1260-L1261)）；
- 增量扫描一旦 `msg.id <= 水位` 就 `break`，水位以下的消息不会再进快照；
- 写入条件还包括 `msg.raw` 非空。

所以先量一下覆盖率，决定是否需要走在线重扫。存成 `check_uid_coverage.py`：

```python
# check_uid_coverage.py —— 只读：raw 快照能覆盖多少条缺 uid 的媒体行
import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from td_engine import TdMessage                      # noqa: E402
from tg_saver import read_raw_snapshot               # noqa: E402

out_dir = Path(sys.argv[1]).expanduser()             # 传入库目录
db = out_dir / "index.sqlite"
raw_path = out_dir / "raw_messages.jsonl.gz"
if not raw_path.exists():
    raise SystemExit(f"raw 快照不存在: {raw_path}")

conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
need = {int(r[0]) for r in conn.execute(
    "SELECT msg_id FROM files WHERE msg_id IS NOT NULL "
    "AND remote_unique_id IS NULL AND kind<>'text'")}
print(f"缺 uid 的媒体行: {len(need)}")

# 只看需要的 msg_id，避免把整份快照的 raw 全部留在内存
hit, no_file, bad = set(), 0, 0
for line in read_raw_snapshot(raw_path,
                              warn=lambda p: print(f"警告: 坏段 {p}")):
    line = line.strip()
    if not line:
        continue
    try:
        rec = json.loads(line)
    except json.JSONDecodeError:
        bad += 1
        continue
    mid = rec.get("id")
    if mid is None or int(mid) not in need:
        continue
    raw = rec.get("raw")
    try:
        uid = TdMessage(raw).unique_id if raw else None
    except Exception:
        uid = None
    if uid:
        hit.add(int(mid))
    else:
        no_file += 1

covered = hit & need
print(f"快照覆盖并成功提取 uid : {len(covered)}")
print(f"快照有记录但无文件/无 uid: {no_file}")
print(f"快照完全没有该 msg_id   : {len(need - covered - no_file)}")
print(f"JSON 解析失败行          : {bad}")
print(f"-> 剩余需在线重扫约      : {len(need - covered)}")
conn.close()
```

判读：

- `剩余需在线重扫` 为 0 → 只跑 `--backfill-unique-ids` 即可收工；
- 剩余很多 → 说明这些消息早于快照机制，必须走第 4 步的全量重扫；
- 出现「坏段」警告不要紧，`read_raw_snapshot` 会按 gzip member 分段跳过，
  坏段吞掉的那几条会在后续在线重扫时补上。

---

## 3. 执行：离线回填 `--backfill-unique-ids`

**先备份**（含 WAL，否则备份可能缺最近的更新）：

```bat
:: 每个库目录各做一次；先停掉下载服务/任务，确认没有进程占用
copy index.sqlite      index.sqlite.bak
copy index.sqlite-wal  index.sqlite-wal.bak 2>nul
copy index.sqlite-shm  index.sqlite-shm.bak 2>nul
```

再逐库执行（`-d` 直接指向库目录，**不要依赖 active library**）：

```bat
python tg_saver.py -d "D:\media\lib1" --backfill-unique-ids
```

行为确认（[tg_saver.py](file:///d:/workspaces/trae/downloader/tg_saver.py#L2159-L2227)）：

- 不需要登录 Telegram，纯本地；
- 只执行 `UPDATE files SET remote_unique_id=? WHERE msg_id=? AND remote_unique_id IS NULL`，
  **不会覆盖已有非 NULL 值**，可重复执行；
- 快照里同一 msg_id 出现多次时取最后一条；
- `text` 行天然无文件，会落在 `skipped`；
- `--limit N` 的语义是「取 files 里 msg_id 升序的前 N 个」，**不是分批游标**——
  重复用同一个 N 不会推进进度。分批推进无效，要么不传 limit 全量跑，要么自己按 msg_id 区间切库拷贝。

输出：

```
离线回填 unique_id: D:\media\lib1
  待处理 N 条消息
  回填 X 行，无文件跳过 Y 条
完成：回填 X 行，跳过 Y 条
```

跑完重跑第 1 步的 `check_uid.py` 对比 NULL 行数变化。

### 已知注意点

- 大库内存：`read_raw_snapshot` 会把整个 gzip 读进内存再按段解压，百 MB 级可接受，
  但不要和下载任务同时跑。
- 只有 `files` 表被更新，`messages.jsonl` **不会同步**。`build_retry_items`
  从 `messages.jsonl` 读 uid，所以重试任务里老消息仍然拿不到 uid（见第 6 步）。

---

## 4. 执行：非增量全量重扫（补快照覆盖不到的部分）

原理：非增量扫描时，每条消息都会进入 `process_file`；`_a_record_exists` 命中
→ `status="exists"` → 仍会调用 `index_file` 做 `INSERT OR REPLACE`，
用本次扫描拿到的 uid 重写整行（[tg_saver.py](file:///d:/workspaces/trae/downloader/tg_saver.py#L1509-L1514)）。
不会重新下载已存在的文件。

```bat
python tg_saver.py -d "D:\media\lib1" --no-media
```

**必须带 `--no-media`**：它会让 `process_file` 在「A 库已有记录」之后判定 skip，
不再进入真正的下载；同时仍保留 `exists` 分支的重写入库路径。

需要提前确认的四件事：

1. **目标文件在盘上**。`index_file` 首先 `target.stat()`，文件被归档/手工移走就返回
   `(None, False)`，行不会被更新——这类冷存文件本次补不上，只能等还原后再补。
2. **`rel_path` 不会漂移**。`media_rel_path(date, name)` 只依赖消息时间和文件名，
   稳定；如果之前做过 `--rebucket-media` 且已一致，则路径不变，`INSERT OR REPLACE`
   命中同一主键行，不会产生重复行。
3. **扫描本身耗时**，等于把收藏完整翻一遍。可先用 `--limit` 小样本验证：

   ```bat
   python tg_saver.py -d "D:\media\lib1" --no-media --limit 200
   ```

   然后抽查这几条的 uid 是否被写入：

   ```sql
   SELECT msg_id, kind, remote_unique_id FROM files
   WHERE msg_id IN (…刚才那批…) LIMIT 20;
   ```
4. **不要加 `--overwrite`**：它会绕过 `_a_record_exists`，把所有已存在的文件删除重下。

---

## 5. 校验

补齐后逐库跑：

```sql
-- 缺口
SELECT COUNT(*) FROM files
WHERE kind<>'text' AND remote_unique_id IS NULL;

-- 同 uid 多行（同内容重复，可后续去重）
SELECT remote_unique_id, COUNT(*) c FROM files
WHERE remote_unique_id IS NOT NULL
GROUP BY remote_unique_id HAVING c > 1
ORDER BY c DESC LIMIT 20;

-- 索引是否就位
SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='files';
```

再抽样对照 Telegram 侧是否为同一内容（例如取 5 个 uid，在收藏里找到对应消息，
确认 `file.remote.unique_id` 一致）。确认无误后删除 `index.sqlite.bak*`。

---

## 6. 已知残留缺口（需要决策是否改代码）

排查到这几点，建议明确取舍后再动代码；否则会出现「补了但下轮又丢」或「补了但重试读不到」：

1. **`index_file` 的 `INSERT OR REPLACE` 会用 NULL 覆盖已有 uid**
   （[dl_store.py](file:///d:/workspaces/trae/downloader/dl_store.py#L562-L577)）。
   如果某次重扫/重试时 item 的 uid 为空（TDLib 未返回 `remote`，或该 item 来自
   `build_retry_items` 且 `messages.jsonl` 里没有 uid），已补齐的 uid 会被清空。
   建议改成 `remote_unique_id=COALESCE(?, remote_unique_id)` 或先读旧值再合并。
   **这是最需要先确认的一条**：它决定了「补完是否能稳住」。
2. **`messages.jsonl` 只在重扫时被顺带更新**（`--backfill-unique-ids` 只写 DB）。
   也就是说：跑了第 4 步的全量重扫后，`messages.jsonl` 里的 uid 会被同步写全；
   但只做第 3 步离线回填时，重试任务（`build_retry_items`）仍读不到 uid。
   可让回填函数顺带更新 `messages.jsonl`，或在 `load_records` 后按 DB 补齐内存记录。
3. **`backfill_metadata` 不写 uid**。虽然它在线拉消息并写快照，但 UPDATE 不含该列；
   要么在该函数里加一列，要么固定「先 `--metadata-only` 再 `--backfill-unique-ids`」两步流程。
4. **冷存/已移走文件**：`index_file` 与 `backfill_metadata` 都依赖目标文件或在线消息，
   归档后既无文件、云端可能也已删，属于永久缺口。这类行只能接受 uid 为空，
   靠第 3 层指纹兜底（因此第 1 步里 `duration/width/height` 的 NULL 计数同样要看）。
5. **第 3 层命中后不传播 uid**。`lookup_duplicate` 靠指纹命中时不会把命中行的 uid
   回写到当前行；如果希望「同内容行之间互相带出 uid」，需要在 clone/已有分支里
   加一次 uid 传播。
6. **贴纸不在指纹类型内**（`_FINGERPRINT_KINDS` 不含 `sticker`），
   贴纸缺 uid 就只剩第 4 层正常下载。

---

## 7. 建议执行顺序

1. 停服务，逐库备份 `index.sqlite*`；
2. 跑 `check_uid.py` 记录基线；
3. 跑 `check_uid_coverage.py`，确认快照能覆盖多少；
4. 逐库 `--backfill-unique-ids`；
5. 复核基线，剩余部分逐库 `--no-media` 全量重扫（先用 `--limit 200` 小样本验证）；
6. 按第 5 步 SQL 校验；
7. 再决定第 6 节的 1～3 条是否要动代码（否则下次重扫可能把补好的 uid 清回 NULL）。
