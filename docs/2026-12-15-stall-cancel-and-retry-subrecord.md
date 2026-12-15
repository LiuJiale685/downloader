# 方案：停滞失败先取消 TDLib 下载 + 原任务下追加「重试」子记录

日期：2026-12-15
状态：已实施（2026-12-15）

## 1. 背景与问题证据

对 2026-12-14 23:40:55 那次「黑名单转重试」的验证结论：

- 重试任务真实执行：6 个文件、581MB，23:40:55–23:41:02 全部 `downloaded`，索引库与失败流水均已正确更新。
- 但全部字节来自本地：6 个文件的「最后写入时间」为 23:35:21–23:36:18（首轮下载期间）及 2026-12-06（本地已有），「创建时间」才是转重试那一刻。即转重试只是把 TDLib 缓存文件搬进媒体库，没有走网络。
- 根因：`td_engine.download_file` 停滞超时分支只 `raise TdError(408)`，**没有 `cancelDownload`**，TDLib 在后台继续把文件下完，于是转重试时缓存已完整、瞬间完成。
- 记录层面：转重试走 `start_retry_job` 直接 `run_job`，`task_id=None`，**任务历史里没有任何记录**，只在原任务上更新了 `updated_at` 并清空 `blacklist`，看起来「什么都没发生」。

## 2. 目标与范围

做两件事：

1. 停滞失败时先取消 TDLib 后台下载，再抛错 —— 让「转重试」真实重新下载（续传），不再白捡后台已下完的缓存。
2. 黑名单转重试在**原任务下追加一条「重试」子记录**，任务历史可见、可追溯。

明确不做：不区分「缓存命中 / 网络下载」的展示（原建议第 3 条，用户不考虑）。

## 3. 改动一：停滞失败先取消 TDLib 后台下载

位置：[td_engine.py](../td_engine.py) `download_file` 停滞分支（约 L1059–1061）。

### 行为

停滞判定成立时（`time.monotonic() - last_progress > STALL_TIMEOUT`）：

1. 先发 `cancelDownload`（`only_if_pending=False`，短超时 10s，`TdError` 忽略）——与代理热切换分支（L1048–1058）同款写法；
2. **保留本地残片**，不调用 `_unlink_local`：TDLib 断点续传机制不变，重试时从已收字节继续，与「暂停保留断点」语义一致；
3. 再抛 `TdError(408, ...)`，错误文案不变。

### 影响面

- `fetch`（tg_saver.py L425–464）的多次尝试循环不受影响：每次停滞都会先取消再进入下一次尝试。
- 拉黑流程不变：`process_file` 仍在失败且 `fail_action=blacklist` 时拉黑（tg_saver.py L1535–1541）。
- 行为变化：停滞后 TDLib 不再后台继续下载。转重试时剩余字节需真实走网络续传，耗时比现在的「瞬间完成」长 —— 这正是本次要的效果。
- 若 TDLib 实际已下完（`is_downloading_completed`），走不到停滞分支，不受影响。
- `cancelDownload` 自身失败/超时不得掩盖 408：异常吞掉后继续抛原错误。

## 4. 改动二：原任务下追加「重试」子记录

### 4.1 数据模型（tasks.json）

主任务记录新增可选字段 `retries`（旧记录没有该字段时视为 `[]`，无需迁移）：

```json
{
  "id": "b95561a6e497",
  "blacklist": [],
  "retries": [
    {
      "id": "a1b2c3d4",
      "kind": "blacklist_retry",
      "msg_ids": [29445062656, 29474422784],
      "status": "done",
      "message": "下载 2，跳过 0（拉黑 0），失败 0，超大跳过 0，取消 0",
      "created_at": "2026-12-14T23:40:55",
      "started_at": "2026-12-14T23:40:55",
      "finished_at": "2026-12-14T23:41:02",
      "stats": { "total": 2, "downloaded": 2, "failed": 0, "...": "同主任务 stats 口径" }
    }
  ]
}
```

- 子记录只追加，不改父任务的主 `status` / `stats` / `message`（父任务保持 `done`，历史统计不被重试覆盖）。
- 父任务的 `blacklist` 写回逻辑不变（移出时仍清空对应 id，server.py L1727–1734）。
- 子记录随父任务保留，不单独占用 `TASK_KEEP` 名额；删除父任务记录时一并删除。
- 单个文件「移出黑名单」与一键「黑名单转重试」在任务已结束时走同一路径，统一都记子记录（`msg_ids` 分别为 1 个 / N 个）。

### 4.2 创建与状态路由（server.py）

1. **Job 增加两个字段**：`retry_of: str | None`（父任务 id）、`retry_id: str | None`（子记录 id），`reset()` 中置 `None`（L527–556）。
2. **入口传父任务**：`/api/blacklist/remove` 任务已结束分支（L1742–1746）把 `JOB.task_id or fallback_task["id"]` 作为 `parent_id` 传给 `start_retry_job`。
3. **start_retry_job**（L1213–1237）：
   - 前置校验失败时照旧返回错误文案，不创建子记录；
   - `JOB.reset("running")` 之后：向父任务 `retries` 追加子记录（`status="running"`，`msg_ids` 落盘），立即 `_tasks_save()`；把父/子 id 写入 `JOB.retry_of` / `JOB.retry_id`；
   - 父任务不存在（极端情况：记录被删）时退化为现状（不记子记录），不阻断下载。
4. **事件路由**：`Job.emit` 末尾（L690）现在只调 `_task_event(self.task_id, ...)`。改为：`retry_of` 存在时走新增的 `_retry_event(parent_id, retry_id, name, payload)`，只更新子记录：
   - `plan` → `status="running"`、`stats.total`；
   - `progress` → 各计数器写入子记录 `stats`；
   - `summary` → `status="done"`、`finished_at`、`message`（复用主任务同款文案）、完整 `stats`，强制落盘；
   - `retry_queue` / `retry_wait` / `retry_round` → `status="retrying"`（转重试任务内失败仍会进自动重试轮）；
   - 其余事件（`file_start` 等）不持久化，与主任务一致；
   - 写盘复用 `TASK_WRITE_INTERVAL` 节流 + `summary` 强制的同一套节奏。
5. **异常路径**：`run_job` 的 `worker`（L1186–1202）在 `task_id = JOB.task_id` 处同时捕获 `retry_of` / `retry_id`；`except` 分支除现有处理外，把子记录置为 `status="error"`、`message="任务失败：{exc}"`、`finished_at`。
6. **完成通知**：`_notify_job_done` 目前因 `task_id=None` 拿不到任务名。顺带改为：`retry_of` 存在时取父任务 brief，通知里的任务名写作 `父任务名 · 黑名单转重试`，其余字段不变。

### 4.3 API 与前端

- `/api/tasks`：`_task_view` 已透传非下划线字段，`retries` 自动带出，无需改接口。
- [download.js](../web/download.js)：
  - `renderTasks`（L55–86）：父任务卡片参数行下方追加一行小字摘要，如 `↳ 黑名单转重试 ×2，最近：下载 6，失败 0（12-14 23:41）`；有进行中子记录时显示 `进行中`。
  - `showTaskDetail`（L105–134）：详情弹窗新增「重试记录」区块，逐条列出每次转重试：状态、起止时间、文件数、下载/失败/跳过计数；`msg_ids` 默认折叠（与黑名单 ID 列表同款展示）。无子记录时该区块隐藏。
  - 样式复用现有 `muted` / `pill`，不新增 CSS 框架。
- 顶部「黑名单转重试」按钮与 `convertAll` 的 toast 文案不变。

## 5. 涉及文件

| 文件 | 改动 |
|---|---|
| `td_engine.py` | 停滞分支先 `cancelDownload` 再抛 408（保留残片） |
| `server.py` | `Job.retry_of/retry_id`；`start_retry_job` 建子记录；新增 `_retry_event`；`worker` 异常路径更新子记录；通知带父任务名 |
| `web/download.js` | 任务列表子记录摘要行 + 详情弹窗「重试记录」区块 |
| `web/download.html` | 详情弹窗加一个「重试记录」容器（如需） |
| `tests/test_downloader_core.py` | 新增/更新用例（见下） |

## 6. 验证方案

### 自动化

- 停滞取消：mock `engine.request`，模拟停滞后断言请求序列里 `cancelDownload` 先于 408 抛出，且本地残片未删。
- 子记录：构造 `start_retry_job` → 事件序列（plan/progress/summary）→ 断言父任务主 `stats/status` 不变、`retries` 子记录字段与统计正确、异常路径子记录为 `error`。
- 回归：现有测试全部通过。

### 实测（用当前库里的黑名单文件即可复现）

1. 制造一次停滞（或直接用已拉黑文件转重试），确认 408 后 `tdlib_db/files` 中对应残片**不再增长**（后台下载已停）。
2. 点「黑名单转重试」：界面出现真实进度（从残片字节续传），不再瞬间完成。
3. 任务详情弹窗出现「重试记录」，结束后统计与实际一致；**重启服务后子记录仍在**。
4. 回归：普通下载、暂停/继续、单文件取消、失败转黑名单、任务「继续」均不受影响。

## 7. 风险与说明

- 停滞即取消后，网络抖动场景下同一文件可能经历「取消→续传」多次，但因保留断点，流量不浪费；代价是后台不再「白赚」完整缓存。
- 子记录只覆盖「黑名单转重试」这一类手动重开任务；任务内的自动重试轮次仍记在父任务 `stats.retry_rounds/recovered`，口径不变。
