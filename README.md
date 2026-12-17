# 收藏下载器（下载端）

Telegram 收藏媒体的**下载 / 判重 / 采集 / 清理**服务。与媒体库（`../media`）是两个独立
进程、独立仓库，只通过磁盘上的两份 SQLite 契约库 + 共享媒体目录协作，不共享代码、不互相 import。

- 来源：由 `telegram_download` 仓拆分而来（阶段 1，源 commit `a9cb906`）
- 设计文档：[媒体库剥离方案](../telegram_download/docs/plans/媒体库剥离方案.md)（完整方案归档在旧仓 `docs/plans/`）

## 职责边界

下载端独占 A 库（`index.sqlite`）与 TDLib 会话：

- 登录/会话、限速与重试、断点续传、下载流水（A 库身份/元数据列）
- 三层判重（A 记录 / unique_id / sha256 克隆）、持久化跳过黑名单
- 失败流水（A 库 `failed_downloads`，只记没下成的，不进 `files`）
- 抓取/采集（watch）、撤回前转发捕获、清理收藏
- L1 原生缩略图落盘（`<sha>.thumb`）

**不负责**：B 业务库（标签/收藏/归档状态）、浏览页面、冷归档与还原、视觉判重、L2 抽帧——
全部在媒体端。

## 启动

```bat
start_server.bat            :: 默认 0.0.0.0:8765
start_server.bat 127.0.0.1 8765
pip install -r requirements.txt   :: tdjson
```

- 下载管理：<http://127.0.0.1:8765/download.html>
- 清理收藏：<http://127.0.0.1:8765/cleanup.html>
- 采集：<http://127.0.0.1:8765/watch.html>
- 媒体浏览/归档在媒体端：<http://127.0.0.1:8766/viewer.html>
- 可用环境变量 `TG_PYTHON` 指定解释器。

### 停止服务

左侧栏底部「退出服务」（`POST /api/shutdown`，需带 `confirm`）或控制台 `Ctrl+C`，
两者走同一条优雅收尾：先结束下载/清理任务（**已下载文件与断点保留**），再停通知调度与
采集监听（flush 台账）、关 socket、关 TDLib 落盘 binlog。

**别用任务管理器硬杀**：会留下 `td.binlog.new` 与 `.engine.lock`，下次启动时
`start_server.bat` 才会清理，且 binlog 未 flush 可能丢少量 TDLib 状态。

## 离线维护命令（不需要登录 Telegram）

```bat
python tg_saver.py --backfill-failed [--dry-run]   :: 用存量 messages.jsonl 重建失败流水
python tg_saver.py --backfill-unique-ids           :: 从 raw 快照回填 remote_unique_id
python tg_saver.py --rebucket-media [--dry-run]    :: 把存量媒体整理到 media/YYYY/MM/
python tg_saver.py --thumbs-only                   :: 补齐已有文件的缩略图
```

## 目录

| 路径 | 说明 |
| --- | --- |
| `server.py` | HTTP 服务（下载/清理/采集 API 与页面） |
| `tg_saver.py` | 下载主流程、判重、A 库写入、限速与收尾 |
| `td_engine.py` | TDLib 引擎封装（登录、下载、缩略图、消息解析） |
| `dl_store.py` | A 库读写（打开/迁移/查询）与契约重导出 |
| `contracts_dl.py` | 拆仓冻结规则（与媒体端 `contracts_media.py` 逐字一致） |
| `watch.py` / `notify.py` | 采集监听、通知 |
| `web/` | 下载/清理/采集前端；`app.css`、`app-common.js` 是媒体端发布产物副本，**勿在本仓手改** |
| `tests/` | 单测、契约黄金样本 |

## 数据契约（与媒体端共享）

- **A 库** `library/index.sqlite`：仅身份/元数据列，本仓独占写入，媒体端只读。
  **有记录即视为已下过**：下载跳过的唯一依据，不需要 state 回写。
- **失败流水** `library/index.sqlite` 的 `failed_downloads` 表：下载端自用，媒体端不读。
  只记 `failed / missing / too_large / cancelled / blacklisted` 五种未完成状态
  （`msg_id` 主键、含 `error / attempts / received / path` 等），成功入库时自动删除。
  **故意不写进 `files`**：`files` 是「下成功」的身份流水，判重与清理收藏都按
  「有记录即可跳过/可删」处理，失败行混入会被误判为已下载、甚至误删云端唯一副本；
  且 `files.sha256` 非空，失败文件本就没有内容哈希。新增此表对既有读者透明，
  因此**不升 `SCHEMA_VERSION`**。
- **B 库** `library/media.sqlite`：业务全量，媒体端独占；本仓不打开、不写入。
- 共享媒体目录与 `.thumbs/`：两端都读写；缩略图文件名规则由契约统一。
- `contracts_dl.py` 必须与 `../media/contracts_media.py` **逐字一致**；规则漂移由
  `tests/fixtures/contract_golden.json` 黄金样本兜底，改动需双端同步。

## 测试

```bat
python -m unittest discover -s tests -q
```

需要真实 TDLib 的用例会自动跳过；无网络/无 tdjson 时其余用例仍可全绿。
