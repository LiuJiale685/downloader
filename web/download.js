/* 下载管理模块（download.html 专属）
 * 依赖 app.js 提供的 $ / KINDS / KIND_LABEL / STATUS_LABEL / STATUS_CLASS /
 * fmtSize / escapeHtml / toast / fillLibrarySelect /
 * renderSidebarLive / startPolling / STATE_LABEL。
 */
const dl = { kinds:new Set(["photo","video","animation","sticker","audio","voice","document"]),
             lastKey:"", page:1, per:100, lastJob:null, jobStatus:"",
             selectedTaskId:null, detailTaskId:null, histKey:"" };
/* 状态筛选：默认只看「下载中」；在表头「状态」上点选切换，
 * 空集合表示不过滤（显示全部）。 */
const ACTIVE_STATUS = ["downloading"];
const STATUS_ORDER = ["downloading","paused","failed","missing","cancelled","blacklisted","too_large",
  "pending","downloaded","exists","skipped","archived","deleted_remote"];
dl.statusFilter = new Set(ACTIVE_STATUS);

/* ===================== 任务记录（持久化） ===================== */
const TASK_STATE_LABEL = { scanning:"扫描中", running:"下载中", retrying:"重试中",
  paused:"已暂停", stopping:"结束中", done:"已完成", interrupted:"已中断", error:"出错" };
const TASK_LIVE = new Set(["scanning","running","retrying","paused","stopping"]);

/* 任务记录筛选：默认只显示待处理（进行中/已中断/出错/未完成/遗留黑名单），
 * 全部完成且无遗留的任务收进「已完成」，避免历史记录越积越长。 */
const TASK_FILTERS = [
  { key:"todo", label:"待处理" },
  { key:"live", label:"进行中" },
  { key:"done", label:"已完成" },
  { key:"all",  label:"全部"   },
];
const TASK_PREVIEW = 5;              // 折叠时最多显示几条
const TASK_FILTER_STORE = "dl.taskFilter";
const TASK_EXPAND_STORE = "dl.taskExpanded";
dl.taskFilter = "todo";
dl.tasksExpanded = false;
try{
  const f = localStorage.getItem(TASK_FILTER_STORE);
  if(TASK_FILTERS.some(x=>x.key===f)) dl.taskFilter = f;
  dl.tasksExpanded = localStorage.getItem(TASK_EXPAND_STORE)==="1";
}catch(e){ /* 存储不可用时按默认 */ }

function taskHasBlacklist(t){ return (t.blacklist||[]).length>0; }
/* 判重口径拆两段：pre=下载前命中（已有记录/克隆/归档），post=下载完算 sha 才发现重复。
 * 旧记录只有合并的 deduped，整体算下载前命中。plain 是扣掉判重后的普通跳过，
 * 与通知「跳过」口径一致，三者互斥。 */
function dedupCounts(src){
  const s=src||{};
  let pre=Number(s.dedup_pre||0), post=Number(s.dedup_post||0);
  const skipped=Number(s.skipped||0);
  if(!pre && !post) pre=Number(s.deduped||0);
  pre=Math.min(pre,skipped);
  post=Math.min(post,Math.max(0,skipped-pre));
  return {pre,post,plain:Math.max(0,skipped-pre-post)};
}
function taskIsLive(t){ return TASK_LIVE.has(t.status); }
function taskIsDone(t){
  return t.status==="done" && !t.unfinished && !taskHasBlacklist(t);
}
function taskIsTodo(t){
  return taskIsLive(t) || t.status==="interrupted" || t.status==="error"
    || (t.status==="done" && !!t.unfinished) || taskHasBlacklist(t);
}
function taskMatchFilter(t, key){
  if(key==="todo") return taskIsTodo(t);
  if(key==="live") return taskIsLive(t);
  if(key==="done") return taskIsDone(t);
  return true;
}
let _taskFilterSig = "";
function taskBlacklistIds(tasks){
  const ids=new Set();
  tasks.forEach(t=>(t.blacklist||[]).forEach(mid=>ids.add(mid)));
  return ids;
}
function renderTaskFilters(tasks){
  const box=$("taskFilters"); if(!box) return;
  const ids=taskBlacklistIds(tasks);
  const btn=$("btnRetryAllBlacklist");
  if(btn){
    const busy=!!(dl.lastJob && TASK_LIVE.has(dl.lastJob.status));
    btn.textContent=ids.size?`重试全部黑名单（${ids.size}）`:"重试全部黑名单";
    btn.disabled=!ids.size||busy;
  }
  const counts = { todo:0, live:0, done:0, all:tasks.length };
  tasks.forEach(t=>{
    if(taskIsTodo(t)) counts.todo++;
    if(taskIsLive(t)) counts.live++;
    if(taskIsDone(t)) counts.done++;
  });
  const sig = dl.taskFilter+"|"+["todo","live","done","all"].map(k=>counts[k]).join(",")
    +"|"+ids.size;
  if(sig===_taskFilterSig) return;   // 轮询期间数字没变就不重建，避免闪动
  _taskFilterSig = sig;
  box.innerHTML = TASK_FILTERS.map(f=>
    `<span class="chip${dl.taskFilter===f.key?" on":""}" data-task-filter="${f.key}"
      title="只看${f.label}的任务记录">${f.label}<span class="n">${counts[f.key]}</span></span>`
  ).join("");
}
function setTaskFilter(key){
  if(!TASK_FILTERS.some(f=>f.key===key) || dl.taskFilter===key) return;
  dl.taskFilter = key;
  try{ localStorage.setItem(TASK_FILTER_STORE, key); }catch(e){}
  _taskFilterSig = "";              // 强制重建筛选条
  renderTasks(_tasksCache);
}
function setTasksExpanded(on){
  dl.tasksExpanded = !!on;
  try{ localStorage.setItem(TASK_EXPAND_STORE, on?"1":"0"); }catch(e){}
  renderTasks(_tasksCache);
}

function taskState(t){
  if(t.status==="done" && t.unfinished) return "已结束（未完成）";
  return TASK_STATE_LABEL[t.status]||t.status||"—";
}
function taskPillFor(status, unfinished){
  if(status==="done") return unfinished?"warn":"ok";
  if(status==="error"||status==="interrupted") return "warn";
  return TASK_LIVE.has(status)?"run":"";
}
function taskPillClass(t){ return taskPillFor(t.status, t.unfinished); }
function taskParamText(t){
  const p=t.params||{}, bits=[t.library_name||p.library_id||""];
  if(p.incremental) bits.push("增量（追平水位即停）");
  if(p.max_size) bits.push(`单文件≤${p.max_size}MB`);
  if(p.limit) bits.push(`最多${p.limit}条`);
  if(p.concurrency) bits.push(`并发${p.concurrency}`);
  if(p.stall_timeout) bits.push(`停滞判定${p.stall_timeout}s`);
  if(p.max_attempts) bits.push(`尝试次数${p.max_attempts}`);
  bits.push(p.fail_action==="retry" ? "失败后重试" : "失败拉黑");
  if(p.overwrite) bits.push("覆盖已有");
  return bits.filter(Boolean).join(" · ");
}
function taskStatsText(t){
  const s=t.stats||{}, bits=[];
  if(s.total!=null) bits.push(`共 ${s.total}`);
  if(s.checked!=null) bits.push(`已完成 ${s.checked}/${s.total!=null?s.total:"?"}`);
  if(s.downloaded) bits.push(`下载 ${s.downloaded}`);
  if(s.skipped) bits.push(`跳过 ${s.skipped}`);
  if(s.blacklisted) bits.push(`拉黑 ${s.blacklisted}`);
  if(s.failed) bits.push(`失败 ${s.failed}`);
  if(s.too_large) bits.push(`超大 ${s.too_large}`);
  if(s.retry_rounds) bits.push(`重试 ${s.retry_rounds} 轮`);
  if(t.unfinished) bits.push(`剩余 ${t.unfinished}`);
  return bits.join(" · ") || (t.message||"");
}
function taskRetryText(t){
  const rs=t.retries||[];
  if(!rs.length) return "";
  const live=rs.find(r=>r.status==="running"||r.status==="retrying");
  if(live) return `↳ 黑名单转重试 ×${rs.length}，进行中`;
  const last=rs[rs.length-1], s=last.stats||{};
  const when=fmtShortTime(last.finished_at||last.started_at||last.created_at);
  const tail=`下载 ${s.downloaded||0}，失败 ${s.failed||0}${when?`（${when}）`:""}`;
  return `↳ 黑名单转重试 ×${rs.length}，最近：${tail}`;
}
function fmtShortTime(v){
  if(!v) return "";
  const m=String(v).match(/^(\d{4})-(\d{2})-(\d{2})T(\d{2}:\d{2})/);
  return m?`${m[2]}-${m[3]} ${m[4]}`:"";
}
function renderTasks(tasks){
  const box=$("taskList");
  renderTaskFilters(tasks);
  if(!tasks.length){
    box.innerHTML='<div class="muted" style="font-size:12px;padding:6px 0">'
      +'当前媒体库还没有任务记录。开始一次下载后会自动保存到这里。</div>';
    return;
  }
  const busy=!!(dl.lastJob && TASK_LIVE.has(dl.lastJob.status));
  const currentId=dl.lastJob && dl.lastJob.task_id;
  // 按筛选口径过滤；当前点选的任务即使被筛掉也保留，避免视图莫名跳回实时任务
  const view=tasks.filter(t=>taskMatchFilter(t,dl.taskFilter))
    .concat(tasks.filter(t=>!taskMatchFilter(t,dl.taskFilter) && t.id===dl.selectedTaskId));
  if(!view.length){
    box.innerHTML=`<div class="muted" style="font-size:12px;padding:6px 0">`
      +`当前筛选下没有任务记录（共 ${tasks.length} 条，可切换上方筛选）。</div>`;
    return;
  }
  const folded=!dl.tasksExpanded && view.length>TASK_PREVIEW;
  const shown=folded?view.slice(0,TASK_PREVIEW):view;
  box.innerHTML=shown.map(t=>{
    const isCurrent=(t.id===currentId)&&busy;
    const runLabel=isCurrent?"进行中":(t.status==="done"?"再次运行":"继续");
    const bl=(t.blacklist||[]).length;
    const legacy=bl>0;
    const selected=t.id===dl.selectedTaskId;
    const cls=["task-card",legacy?"legacy":"",selected?"sel":""].filter(Boolean).join(" ");
    return `<div data-task-id="${escapeHtml(t.id)}" data-task-select="${escapeHtml(t.id)}" class="${cls}"
      title="${legacy?`该任务遗留 ${bl} 个黑名单文件，可点选后「黑名单转重试」`:"点击可查看该任务快照"}">
      <div style="flex:1;min-width:260px">
        <div><b class="task-name">${escapeHtml(t.name||"未命名任务")}</b>
          <span class="pill task-state ${taskPillClass(t)}">${escapeHtml(taskState(t))}</span>
          ${legacy?`<span class="task-badge">遗留黑名单 ${bl}</span>`:""}
          ${selected?`<span class="task-badge sel-badge">当前查看</span>`:""}</div>
        <div class="muted" style="font-size:11.5px;margin-top:3px">${escapeHtml(taskParamText(t))}</div>
        <div class="muted task-stats" style="font-size:11.5px;margin-top:2px">${escapeHtml(taskStatsText(t))}</div>
        ${taskRetryText(t)?`<div class="muted" style="font-size:11.5px;margin-top:2px">${escapeHtml(taskRetryText(t))}</div>`:""}
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <button class="ghost" data-task-detail="${escapeHtml(t.id)}" style="padding:5px 10px"
          title="查看该任务的完成情况、拉黑与重试明细">详情</button>
        <button class="ghost" data-task-continue="${escapeHtml(t.id)}" style="padding:5px 12px"
          ${busy?"disabled":""}
          title="按原参数重新扫描收藏并跳过已下载文件">${runLabel}</button>
        <button class="ghost" data-task-del="${escapeHtml(t.id)}" style="padding:5px 10px"
          ${isCurrent?"disabled":""} title="只删除任务记录，不删除已下载文件">删除记录</button>
      </div></div>`;
  }).join("") + (view.length>TASK_PREVIEW
    ? `<div class="task-more"><button class="ghost" type="button" data-task-expand
        style="padding:5px 12px">${folded?`展开全部（共 ${view.length} 条）`:"收起"}</button></div>`
    : "");
}
/* 当前点选查看的任务记录（未选 = 跟随实时任务） */
function selectedTask(){
  if(!dl.selectedTaskId) return null;
  return _tasksCache.find(t=>t.id===dl.selectedTaskId)||null;
}
function selectTask(id){
  dl.selectedTaskId=(dl.selectedTaskId===id)?null:id;  // 再点一次取消选中
  dl.lastKey=""; dl.histKey=""; dl.page=1;
  renderTasks(_tasksCache);
  if(dl.lastJob) renderJob(dl.lastJob);
}
/* 历史任务快照：没有实时文件清单，只回显统计、消息与黑名单口径，
 * 顶部「失败转黑名单 / 黑名单转重试」随之作用在该任务上。 */
function renderHistTask(t,job){
  const s=t.stats||{}, bl=(t.blacklist||[]).length;
  const d=dedupCounts(s);
  const total=s.total!=null?s.total:0, checked=s.checked||0;
  const busy=!!(job&&TASK_LIVE.has(job.status));
  // 轮询每秒都会走到这里；同一任务同一份数据不必重绘（避免列表闪动）
  const key=[t.id,t.status,t.message,checked,total,bl,JSON.stringify(s),busy].join("#");
  if(key===dl.histKey) return;
  dl.histKey=key;
  const pill=$("statePill");
  pill.className="pill "+taskPillClass(t);
  pill.textContent=taskState(t);
  $("counterRow").innerHTML=[["任务",t.name||"未命名任务"],
    ["已完成",`${checked}/${s.total!=null?s.total:"?"}`],
    ["下载",s.downloaded||0],["跳过",d.plain],
    ["判重跳过",d.pre],["下载后 hash 判重",d.post],
    ["超大",s.too_large||0],["取消",s.cancelled||0],["失败",s.failed||0],["拉黑",bl],
    ["重试轮次",s.retry_rounds||0],["目录",t.library_name||"—"]]
    .map(([k,v])=>`<span>${k} <b>${escapeHtml(v)}</b></span>`).join("");
  $("estimateRow").style.display="none";
  $("progressBar").style.width=(total?Math.round(checked*100/total):0)+"%";
  $("retryRow").style.display="none";
  $("messageLine").textContent=(t.message||"")
    +(bl?`　（该任务遗留 ${bl} 个黑名单，可点「黑名单转重试」）`:"");
  $("btnStart").disabled=busy; $("btnIncremental").disabled=busy;
  // 这里展示的永远不是正在跑的那个任务，暂停/结束按钮不应对着历史快照生效
  $("btnStop").disabled=true; $("btnPause").disabled=true;
  $("btnPause").textContent="暂停下载";
  $("btnBlacklistAll").disabled=true;
  $("btnBlacklistAll").textContent="失败转黑名单";
  $("btnUnblacklistAll").disabled=!bl;
  $("btnUnblacklistAll").textContent=bl?`黑名单转重试（${bl}）`:"黑名单转重试";
  $("fileRows").innerHTML=`<tr><td colspan="${colSpan()}" class="empty">`
    +`正在查看历史任务「${escapeHtml(t.name||"未命名任务")}」的快照，没有实时文件清单。`
    +` 再次点该任务卡片可取消选中，回到实时任务。</td></tr>`;
  $("pager").innerHTML="";
}
let _tasksSeq=0;
let _tasksCache=[];
async function loadTasks(){
  const seq=++_tasksSeq;
  try{
    const lib=$("libSelect").value;
    const r=await fetch("/api/tasks"+(lib?`?library=${encodeURIComponent(lib)}`:""));
    const d=await r.json();
    if(!d.ok || seq!==_tasksSeq) return;
    _tasksCache=d.tasks||[];
    if(dl.selectedTaskId && !_tasksCache.some(t=>t.id===dl.selectedTaskId)){
      dl.selectedTaskId=null;  // 选中的记录被删除/切库后自动回到实时视图
    }
    renderTasks(_tasksCache);
  }catch(e){ /* 网络抖动下一轮再说 */ }
}
/* 任务详情弹窗：展示完成情况、拉黑与重试口径，持久化后随时可查 */
function fmtTaskTime(v){
  if(!v) return "—";
  return String(v).replace("T"," ");
}
function showTaskDetail(id){
  const t=_tasksCache.find(x=>x.id===id);
  if(!t){ toast("任务记录不存在或已刷新，请稍后重试"); return; }
  const s=t.stats||{};
  // 运行中优先用实时 job 数据；拉黑数实时取自 files，持久化取自 stats/task["blacklist"]
  const live=(dl.lastJob&&dl.lastJob.task_id===id)?dl.lastJob:null;
  const liveStatus=(k)=> (live&&live.counters&&live.counters[k]!=null)?live.counters[k]:null;
  const liveBlacklisted=live?(live.files||[]).filter(f=>f.status==="blacklisted").length:null;
  const n=(k)=> liveStatus(k)!=null ? liveStatus(k) : (s[k]||0);
  const checked=live?(live.checked||0):(s.checked||0);
  const total=live&&live.total!=null?live.total:(s.total!=null?s.total:"?");
  const blacklisted=liveBlacklisted!=null?liveBlacklisted:(s.blacklisted!=null?s.blacklisted:(t.blacklist||[]).length);
  const d=dedupCounts(live?live.counters:s);
  $("taskTitle").textContent="任务详情 · "+(t.name||"未命名任务");
  $("taskSummary").innerHTML=[
    ["状态",taskState(t)],
    ["完成",`${checked}/${total}`],
    ["下载",n("downloaded")],["跳过",d.plain],
    ["判重跳过",d.pre],["下载后 hash 判重",d.post],["拉黑",blacklisted],
    ["失败",n("failed")],["超大",n("too_large")],["取消",n("cancelled")],
    ["重试轮次",s.retry_rounds||0],["补回",s.recovered||0],["剩余",t.unfinished||0],
  ].map(([k,v])=>`<span>${k} <b>${escapeHtml(v)}</b></span>`).join("");
  $("taskMeta").textContent="创建 " + fmtTaskTime(t.created_at)
    + " · 结束 " + fmtTaskTime(t.finished_at)
    + "　" + taskParamText(t);
  $("taskMessage").textContent=t.message||"";
  const bl=t.blacklist||[];
  $("taskBlacklistWrap").style.display=bl.length?"":"none";
  $("taskBlacklistHint").textContent=bl.length?`共 ${bl.length} 个消息 ID（本次任务不再下载）`:"";
  $("taskBlacklist").textContent=bl.join("、");
  // 详情弹窗内的整批「黑名单转重试」：只作用在该任务自己的黑名单上
  dl.detailTaskId=t.id;
  const retryBtn=$("taskRetryBlacklist");
  retryBtn.disabled=!bl.length;
  retryBtn.textContent=bl.length?`黑名单转重试（${bl.length}）`:"黑名单转重试";
  retryBtn.title=bl.length
    ? `把这 ${bl.length} 个文件移出黑名单并重开任务重下（整批处理）`
    : "该任务没有遗留黑名单";
  renderTaskRetries(t.retries||[]);
  if(!$("taskModal").open) $("taskModal").showModal();
}
const RETRY_STATE_LABEL={running:"进行中",retrying:"重试中",done:"已完成",error:"出错"};
function renderTaskRetries(rs){
  const wrap=$("taskRetriesWrap");
  if(!wrap) return;
  wrap.style.display=rs.length?"":"none";
  if(!rs.length) return;
  $("taskRetriesHint").textContent=`共 ${rs.length} 次（黑名单转重试）`;
  $("taskRetries").innerHTML=rs.map((r,i)=>{
    const s=r.stats||{};
    const state=r.status==="done"?"ok":(r.status==="error"?"warn":
      (r.status==="running"||r.status==="retrying"?"run":""));
    const bits=[`文件 ${s.total!=null?s.total:((r.msg_ids||[]).length)}`];
    if(s.downloaded) bits.push(`下载 ${s.downloaded}`);
    if(s.failed) bits.push(`失败 ${s.failed}`);
    if(s.skipped) bits.push(`跳过 ${s.skipped}`);
    if(s.cancelled) bits.push(`取消 ${s.cancelled}`);
    const msgIds=(r.msg_ids||[]).join("、");
    return `<div style="padding:6px 0;border-top:1px solid rgba(255,255,255,.07)">
      <div><b>第 ${i+1} 次</b>
        <span class="pill ${state}">${escapeHtml(RETRY_STATE_LABEL[r.status]||r.status||"—")}</span>
        <span class="muted" style="font-size:11.5px;margin-left:6px">
          ${escapeHtml(fmtTaskTime(r.started_at||r.created_at))} → ${escapeHtml(fmtTaskTime(r.finished_at))}
        </span></div>
      <div class="muted" style="font-size:11.5px;margin-top:2px">${escapeHtml(bits.join(" · "))}</div>
      ${r.message?`<div class="muted" style="font-size:11.5px;margin-top:2px">${escapeHtml(r.message)}</div>`:""}
      ${msgIds?`<details style="margin-top:2px"><summary class="muted" style="font-size:11.5px;cursor:pointer">消息 ID（${(r.msg_ids||[]).length}）</summary>
        <div class="muted" style="font-size:11.5px;margin-top:4px;word-break:break-all">${escapeHtml(msgIds)}</div></details>`:""}
    </div>`;
  }).join("");
}
async function continueTask(id){
  const r=await fetch(`/api/tasks/${encodeURIComponent(id)}/continue`,{method:"POST"});
  const d=await r.json();
  if(!d.ok){ toast(d.error||"继续失败"); return; }
  dl.selectedTaskId=null;  // 继续任务即回到实时视图
  dl.lastKey=""; dl.page=1;
  toast("已开始继续任务，正在重新扫描收藏...");
  loadTasks();
}
/* 任务卡片按实时任务数据刷新，避免持久化节流导致统计滞后 */
function liveStatsText(job){
  const c=job.counters||{}, bits=[];
  if(job.total!=null) bits.push(`共 ${job.total}`);
  bits.push(`已完成 ${job.checked||0}/${job.total!=null?job.total:"?"}`);
  if(c.downloaded) bits.push(`下载 ${c.downloaded}`);
  if(c.skipped) bits.push(`跳过 ${c.skipped}`);
  if(c.blacklisted) bits.push(`拉黑 ${c.blacklisted}`);
  if(c.failed) bits.push(`失败 ${c.failed}`);
  if(c.too_large) bits.push(`超大 ${c.too_large}`);
  if(job.remaining) bits.push(`剩余 ${job.remaining}`);
  return bits.join(" · ");
}
function syncLiveTask(job){
  if(!job||!job.task_id) return;
  const row=document.querySelector(`[data-task-id="${job.task_id}"]`);
  if(!row) return;
  const pill=row.querySelector(".task-state");
  if(pill){
    const label=(job.status==="done"&&job.unfinished)
      ? "已结束（未完成）" : (TASK_STATE_LABEL[job.status]||job.status);
    pill.textContent=label;
    pill.className="pill task-state "+taskPillFor(job.status, job.unfinished);
  }
  const stats=row.querySelector(".task-stats");
  if(stats) stats.textContent=liveStatsText(job);
}
async function deleteTask(id){
  const r=await fetch(`/api/tasks/${encodeURIComponent(id)}`,{method:"DELETE"});
  const d=await r.json();
  if(!d.ok){ toast(d.error||"删除失败"); return; }
  toast("已删除任务记录（本地文件未删除）");
  loadTasks();
}
/* 汇总重试：把当前媒体库所有任务遗留的黑名单合并成一个新任务。
 * 只作用于当前选中的媒体库（黑名单 ID 属于各自的库会话，不能跨库混跑）。 */
async function retryAllBlacklist(){
  const lib=$("libSelect").value;
  if(!lib || lib==="all"){ toast("请先在上方选择一个具体的下载目录"); return; }
  const ids=taskBlacklistIds(_tasksCache);
  if(!ids.size){ toast("当前媒体库没有遗留的黑名单文件"); return; }
  const tip=`将把 ${ids.size} 个黑名单文件合并成一个新的下载任务重新下载，\n`
    +`并从原任务的黑名单里移除。\n\n确定继续吗？`;
  if(!confirm(tip)) return;
  const btn=$("btnRetryAllBlacklist");
  btn.disabled=true;
  try{
    const r=await fetch("/api/blacklist/retry-all",{method:"POST",
      body:JSON.stringify({library_id:lib})});
    const d=await r.json();
    if(!d.ok){ toast(d.error||"重试失败"); return; }
    dl.selectedTaskId=null;
    dl.lastKey=""; dl.page=1;
    toast(`已开始重试 ${d.count} 个黑名单文件`);
    await loadTasks();
  }catch(e){ toast("重试失败："+e.message); }
  finally{ btn.disabled=false; }
}

function buildKindChips(){
  const box=$("kindChips"); box.innerHTML="";
  KINDS.forEach(k=>{
    const el=document.createElement("span");
    el.className="chip"+(dl.kinds.has(k)?" on":"");
    el.textContent=KIND_LABEL[k];
    el.onclick=()=>{ dl.kinds.has(k)?dl.kinds.delete(k):dl.kinds.add(k); el.classList.toggle("on"); };
    box.appendChild(el);
  });
}

function fileRow(f,i,allPaused){
  const pct=f.size?Math.min(100,Math.round(f.received*100/f.size)):0;
  const tags=(f.tags||[]).map(t=>`<span class="tag">${escapeHtml(t)}</span>`).join("")||'<span class="muted">—</span>';
  const bar=f.status==="downloading"&&f.size?`<div class="bar" style="height:5px;margin-top:6px"><i style="width:${pct}%"></i></div>`:"";
  const rate=(f.status==="downloading"&&f.speed>0)
    ? `<div class="muted" style="font-size:11.5px;margin-top:3px">${fmtSpeed(f.speed)}${f.eta!=null?" · 剩 "+fmtEta(f.eta):""}</div>`
    : "";
  const cancelBtn=`<button class="ghost" data-cancel="${f.id}" style="padding:5px 10px">取消</button>`;
  const blacklistBtn=`<button class="ghost" data-blacklist="${f.id}" style="padding:5px 10px">加入黑名单</button>`;
  const unblacklistBtn=`<button class="ghost" data-unblacklist="${f.id}" style="padding:5px 10px">移出黑名单</button>`;
  const canRetry=f.status==="failed"||f.status==="missing";
  let act="";
  if(allPaused){
    // 全局暂停时只能整体继续，单条按钮没有意义
    act=(f.status==="pending"||f.status==="downloading"||f.status==="paused")?cancelBtn+blacklistBtn:"";
  }else if(f.status==="pending"||f.status==="downloading"){
    act=cancelBtn+blacklistBtn+`<button class="ghost" data-pause="${f.id}" style="padding:5px 10px">暂停</button>`;
  }else if(f.status==="paused"){
    act=`<button class="ghost" data-resume="${f.id}" style="padding:5px 10px">继续</button>`+cancelBtn+blacklistBtn;
  }else if(f.status==="blacklisted"){
    act=unblacklistBtn;
  }else if(canRetry){
    // 失败默认无限重试，这里只保留手动拉黑，避免与「失败转黑名单」重复
    act=blacklistBtn;
  }
  return `<tr${dl.hiddenCols.has("name")?` title="${escapeHtml(f.name||'(文本消息)')}"`:""}><td class="muted c-idx">${i}</td>
    <td class="c-name"><div class="name" title="${escapeHtml(f.name||'')}">${escapeHtml(f.name||'(文本消息)')}</div>
        <div class="muted" style="font-size:11.5px">${escapeHtml(f.caption||'')}</div></td>
    <td class="muted c-kind">${KIND_LABEL[f.kind]||f.kind}</td>
    <td class="muted c-size">${fmtSize(f.size)}</td><td class="c-tags">${tags}</td>
    <td class="c-status"><span class="pill ${STATUS_CLASS[f.status]||''}" title="${escapeHtml(f.error||'')}">${STATUS_LABEL[f.status]||f.status}${bar?' '+pct+'%':''}</span>${bar}${rate}</td>
    <td style="white-space:nowrap">${act}</td></tr>`;
}

/* ===================== 列显隐（表头「列」按钮） =====================
 * 只控制展示，不影响筛选/分页/操作列（操作列常驻，避免无从下手）。
 * 选择存 localStorage，刷新与下次打开都沿用。 */
const COL_DEFS=[
  {key:"idx",   label:"序号"},
  {key:"name",  label:"文件"},
  {key:"kind",  label:"类型"},
  {key:"size",  label:"大小"},
  {key:"tags",  label:"标签"},
  {key:"status",label:"状态"},
];
const COL_STORE="dl.hiddenCols";
dl.hiddenCols=new Set();
try{
  const raw=localStorage.getItem(COL_STORE);
  if(raw) JSON.parse(raw).forEach(k=>{ if(COL_DEFS.some(c=>c.key===k)) dl.hiddenCols.add(k); });
}catch(e){ /* 存储不可用时按默认全显示 */ }

/* 空态行的 colspan 要跟着可见列数走（含常驻的操作列） */
function colSpan(){ return COL_DEFS.length+1-dl.hiddenCols.size; }
function saveCols(){
  try{ localStorage.setItem(COL_STORE, JSON.stringify([...dl.hiddenCols])); }catch(e){}
}
function applyCols(){
  const tbl=$("fileTable"); if(!tbl) return;
  tbl.dataset.hide=[...dl.hiddenCols].join(" ");
  const hidden=COL_DEFS.filter(c=>dl.hiddenCols.has(c.key)).map(c=>c.label);
  const lbl=$("colBtnLabel");
  if(lbl) lbl.textContent = hidden.length ? `列 · 隐藏 ${hidden.length}` : "列";
  const hint=$("colHint");
  if(hint) hint.innerHTML = hidden.length
    ? `已隐藏：${escapeHtml(hidden.join("、"))} · <a href="#" id="colShowAll">全部显示</a>`
    : "";
  document.querySelectorAll("#fileRows td.empty").forEach(td=>{ td.colSpan=colSpan(); });
  saveCols();
}
function ensureColPop(){
  let pop=$("colPop");
  if(pop) return pop;
  pop=document.createElement("div");
  pop.id="colPop"; pop.className="status-pop col-pop"; pop.hidden=true;
  document.body.appendChild(pop);
  return pop;
}
function renderColPop(){
  const pop=ensureColPop();
  pop.innerHTML=`<div class="sp-head">显示列 <span class="muted">· 勾选控制表格列</span></div>`
    +COL_DEFS.map(c=>`<label><input type="checkbox" data-col="${c.key}"${dl.hiddenCols.has(c.key)?"":" checked"}> ${escapeHtml(c.label)}</label>`).join("")
    +`<div class="col-actions">
        <button class="ghost" type="button" data-col-action="all" style="padding:4px 10px;font-size:12px">全部显示</button>
        <button class="ghost" type="button" data-col-action="reset" style="padding:4px 10px;font-size:12px">恢复默认</button>
      </div>`;
  return pop;
}
function hideColPop(){ const pop=$("colPop"); if(pop) pop.hidden=true; }
/* 改列后强制重绘一次：行上的 title（隐藏「文件」时兜底显示名称）随列设置变化 */
function refreshRows(){ dl.lastKey=""; if(dl.lastJob) renderJob(dl.lastJob); }
function toggleColPop(){
  const pop=ensureColPop();
  if(!pop.hidden){ pop.hidden=true; return; }
  renderColPop();
  const btn=$("colBtn"), r=btn.getBoundingClientRect();
  pop.style.left=Math.max(8,Math.min(r.right-214,window.innerWidth-222))+"px";
  pop.style.top=(r.bottom+6)+"px";
  pop.hidden=false;
}

/* ===================== 状态筛选（表头点选） ===================== */
function ensureStatusPop(){
  let pop=$("statusPop");
  if(pop) return pop;
  pop=document.createElement("div");
  pop.id="statusPop"; pop.className="status-pop"; pop.hidden=true;
  document.body.appendChild(pop);
  return pop;
}
function hideStatusPop(){ const pop=$("statusPop"); if(pop) pop.hidden=true; }
function statusCounts(files){
  const m=new Map();
  (files||[]).forEach(f=>m.set(f.status,(m.get(f.status)||0)+1));
  return m;
}
function renderStatusPop(files){
  const pop=ensureStatusPop(), counts=statusCounts(files);
  const extra=[...counts.keys()].filter(s=>!STATUS_ORDER.includes(s));
  const keys=STATUS_ORDER.filter(s=>counts.has(s)).concat(extra);
  const sig=[files.length,[...dl.statusFilter].sort().join(","),
    keys.map(s=>s+":"+counts.get(s)).join(",")].join("|");
  if(pop.dataset.sig===sig) return;  // 轮询期间内容没变就不重建，避免闪动
  pop.dataset.sig=sig;
  if(!keys.length){ pop.innerHTML='<div class="muted" style="font-size:12px">当前没有文件</div>'; return; }
  const allOn=dl.statusFilter.size===0;
  pop.innerHTML=`<div class="sp-head">按状态筛选 <span class="muted">· 可多选，不选表示全部</span></div>
    <div class="chips">
      <span class="chip${allOn?" on":""}" data-status="__all">全部<span class="n">${files.length}</span></span>
      ${keys.map(s=>`<span class="chip${dl.statusFilter.has(s)?" on":""}" data-status="${escapeHtml(s)}">${escapeHtml(STATUS_LABEL[s]||s)}<span class="n">${counts.get(s)}</span></span>`).join("")}
    </div>`;
}
function updateStatusFilterUI(files){
  const lbl=$("statusFilterLabel");
  if(lbl){
    const size=dl.statusFilter.size;
    lbl.textContent = size===0 ? "状态 · 全部"
      : size===1 ? `状态 · ${STATUS_LABEL[[...dl.statusFilter][0]]||[...dl.statusFilter][0]}`
      : `状态 · ${size} 种`;
  }
  const pop=$("statusPop");
  if(pop && !pop.hidden) renderStatusPop(files);
}
function toggleStatusPop(){
  const pop=ensureStatusPop();
  if(!pop.hidden){ pop.hidden=true; return; }
  renderStatusPop((dl.lastJob&&dl.lastJob.files)||[]);
  const btn=$("statusFilterBtn"), r=btn.getBoundingClientRect();
  pop.style.left=Math.max(8,Math.min(r.left,window.innerWidth-340))+"px";
  pop.style.top=(r.bottom+6)+"px";
  pop.hidden=false;
}

function pagerHtml(page,pages,total){
  if(pages<=1) return total?`<span class="muted">共 ${total} 条</span>`:"";
  const btn=(p,label,disabled)=>
    `<button class="ghost" data-page="${p}"${disabled?" disabled":""} style="padding:4px 10px">${label}</button>`;
  return btn(1,"首页",page<=1)+btn(page-1,"上一页",page<=1)+
    `<span class="muted">第 ${page} / ${pages} 页 · 共 ${total} 条</span>`+
    btn(page+1,"下一页",page>=pages)+btn(pages,"末页",page>=pages);
}

function renderEstimate(job){
  const el=$("estimateRow"); if(!el) return;
  const e=job.estimate||{};
  if(e.pending_files==null){ el.style.display="none"; el.innerHTML=""; return; }
  const pending=e.pending_bytes||0;
  // 下完是移动（同盘 rename），任一时刻盘上只有一份，不存在 2 倍峰值
  const short=(e.disk_free!=null&&e.disk_free<pending)||
              (e.cache_free!=null&&e.cache_free<pending);
  const parts=[
    `本次待下载 <b>${e.pending_files}</b> 个 / <b>${fmtSize(pending)}</b>`,
    `已存在跳过 ${e.skipped_files||0} 个`,
  ];
  if(e.too_large_files) parts.push(`超大跳过 ${e.too_large_files} 个`);
  if(e.archived_files) parts.push(`已归档 ${e.archived_files} 个`);
  if(e.disk_free!=null) parts.push(`媒体盘可用 ${fmtSize(e.disk_free)}`);
  if(e.cache_free!=null&&!e.same_drive) parts.push(`缓存盘可用 ${fmtSize(e.cache_free)}`);
  if(short) parts.push('<span class="pill err">空间可能不足</span>');
  el.style.display="";
  el.innerHTML=parts.map(p=>`<span>${p}</span>`).join("");
}

function renderJob(job){
  dl.lastJob=job;
  if(job.status!==dl.jobStatus){ dl.jobStatus=job.status; loadTasks(); }
  syncLiveTask(job);
  renderSidebarLive(job);
  maybeShowFailReport(job);
  // 点选了某个历史任务、且它不是正在跑的那个：整页展示该任务快照
  const hist=selectedTask();
  if(hist && !(job.task_id===hist.id && TASK_LIVE.has(job.status))){
    renderHistTask(hist,job);
    return;
  }
  const busy=job.status==="running"||job.status==="scanning"||
             job.status==="retrying"||job.status==="paused";
  const paused=job.status==="paused";
  $("btnStart").disabled=busy; $("btnIncremental").disabled=busy; $("btnStop").disabled=!busy;
  $("btnPause").disabled=!busy;
  $("btnPause").textContent=paused?"继续下载":"暂停下载";
  const failedCount=(job.files||[]).filter(f=>f.status==="failed"||f.status==="missing").length;
  let blacklistedCount=(job.files||[]).filter(f=>f.status==="blacklisted").length;
  if(!blacklistedCount && !(job.files||[]).length){
    // 实时清单已清空（刷新页面/重启服务）：回退到最近一条任务记录里持久化的黑名单数
    const lib=$("libSelect").value;
    const rec=_tasksCache.find(t=>t.blacklist&&t.blacklist.length
      && (!lib||t.library_id===lib));
    blacklistedCount=rec?rec.blacklist.length:0;
  }
  $("btnBlacklistAll").disabled=!failedCount;
  $("btnBlacklistAll").textContent=failedCount?`失败转黑名单（${failedCount}）`:"失败转黑名单";
  $("btnUnblacklistAll").disabled=!blacklistedCount;
  $("btnUnblacklistAll").textContent=
    blacklistedCount?`黑名单转重试（${blacklistedCount}）`:"黑名单转重试";
  const pill=$("statePill");
  pill.className="pill "+(busy?"run":job.status==="done"?"ok":job.status==="error"?"err":"");
  pill.textContent=STATE_LABEL[job.status]||job.status;
  const c=job.counters||{};
  const dd=dedupCounts(c);
  $("counterRow").innerHTML=[["文件",job.total||0],["已处理",job.checked||0],
    ["剩余",job.remaining!=null?job.remaining:0],["下载",c.downloaded||0],
    ["跳过",dd.plain],["判重跳过",dd.pre],["下载后 hash 判重",dd.post],
    ["拉黑",blacklistedCount],
    ["超大",c.too_large||0],["取消",c.cancelled||0],["失败",c.failed||0],
    ["速度",fmtSpeed(job.speed)],["预计剩余",job.eta!=null?fmtEta(job.eta):"—"],
    ["并发",job.concurrency||"—"],
    ["停滞判定",job.stall_timeout!=null?`${job.stall_timeout}s`:"—"],
    ["尝试次数",job.max_attempts||"—"],["目录",job.library_name||"—"]]
    .map(([k,v])=>`<span>${k} <b>${escapeHtml(v)}</b></span>`).join("");
  const pct=job.total?Math.round((job.checked||0)*100/job.total):0;
  $("progressBar").style.width=pct+"%";
  renderEstimate(job);
  const retryRow=$("retryRow");
  if(job.status==="retrying"){
    retryRow.style.display=""; retryRow.innerHTML=retryInfoHtml(job);
  }else{
    retryRow.style.display="none";
  }
  $("messageLine").textContent=job.error?("错误："+job.error):(job.message||"");

  const files=job.files||[]; const tbody=$("fileRows");
  updateStatusFilterUI(files);
  if(!files.length){
    tbody.innerHTML=`<tr><td colspan="${colSpan()}" class="empty">暂无任务</td></tr>`;
    $("pager").innerHTML=""; dl.lastKey=""; return;
  }
  const view=dl.statusFilter.size?files.filter(f=>dl.statusFilter.has(f.status)):files;
  if(!view.length){
    tbody.innerHTML=`<tr><td colspan="${colSpan()}" class="empty">当前筛选状态下没有文件（共 ${files.length} 条，点表头「状态」切换）</td></tr>`;
    $("pager").innerHTML=""; dl.lastKey=""; return;
  }
  const per=dl.per, pages=Math.max(1,Math.ceil(view.length/per));
  if(dl.page>pages) dl.page=pages;
  if(dl.page<1) dl.page=1;
  const start=(dl.page-1)*per, shown=view.slice(start,start+per);
  const key=[dl.page,per,view.length,[...dl.statusFilter].sort().join(","),job.paused_all?1:0,
    [...dl.hiddenCols].sort().join(","),
    shown.map(f=>f.id+":"+f.status+":"+(f.received||0)+":"+(f.speed||0)+":"+(f.eta||0)).join("|")].join("#");
  if(key===dl.lastKey) return; dl.lastKey=key;
  tbody.innerHTML=shown.map((f,i)=>fileRow(f,start+i+1,!!job.paused_all)).join("");
  $("pager").innerHTML=pagerHtml(dl.page,pages,view.length);
}

async function startJob(incremental=false){
  const since=$("since").value, until=$("until").value;
  // 增量扫描以「上次已入库水位」为准，日期范围不参与（否则默认今天会漏掉更早的新消息）
  if(!incremental && since&&until&&since>until){ toast("开始日期不能晚于结束日期"); return; }
  if(dl.kinds.size===0){ toast("请选择至少一种类型"); return; }
  dl.selectedTaskId=null;  // 开新任务就回到实时视图
  dl.lastKey=""; dl.page=1;
  let conc=parseInt($("concurrency").value); if(!conc||conc<1)conc=2; if(conc>16)conc=16; $("concurrency").value=conc;
  // 与并发数一样随任务提交，写入任务快照；失败参数先持久化到 config 作为新任务默认值
  const dp=await saveDownloadParams(true);
  const body={ since:incremental?null:(since||null), until:incremental?null:(until||null),
    max_size:parseFloat($("maxSize").value)||null,
    limit:parseInt($("limit").value)||null, only:[...dl.kinds], overwrite:$("overwrite").checked,
    concurrency:conc, stall_timeout:dp.stall_timeout, max_attempts:dp.max_attempts,
    fail_action:$("failAction").value||"blacklist",
    incremental:incremental,
    library_id:$("libSelect").value||null };
  const r=await fetch("/api/start",{method:"POST",body:JSON.stringify(body)});
  const d=await r.json();
  toast(d.ok?(incremental?"增量下载已开始（追平上次水位即停）":"任务已开始"):(d.error||"启动失败"));
}
async function stopJob(){ await fetch("/api/stop",{method:"POST"}); toast("已请求结束，正在停止在途文件并保留断点"); }
async function cancelFile(id){
  const r=await fetch("/api/cancel",{method:"POST",body:JSON.stringify({id})});
  const d=await r.json(); toast(d.ok?"已取消该文件":(d.error||"取消失败")); dl.lastKey="";
}
async function blacklistFile(id,remove){
  const r=await fetch(remove?"/api/blacklist/remove":"/api/blacklist",
    {method:"POST",body:JSON.stringify({ids:[id]})});
  const d=await r.json();
  toast(d.ok?(remove?"已移出黑名单，文件将重新下载":"已加入黑名单，本次任务不再下载"):(d.error||"操作失败"));
  dl.lastKey="";
}
/* 一键互转：失败清单 ↔ 黑名单。任何时候可用，任务已结束时移出黑名单会重开任务。
 * 选中了历史任务时只处理该任务自己的黑名单，不会落到「最近一条任务」上。 */
async function convertAll(remove){
  const sel=selectedTask();
  const body={ids:"all"};
  if(sel) body.task_id=sel.id;
  const r=await fetch(remove?"/api/blacklist/remove":"/api/blacklist",
    {method:"POST",body:JSON.stringify(body)});
  const d=await r.json();
  if(!d.ok){ toast(d.error||"转换失败"); return; }
  toast(remove
    ? (d.mode==="job"
        ? `已重开任务，重新下载 ${d.count} 个文件`
        : `已把 ${d.count} 个文件移出黑名单并重新入队`)
    : `已把 ${d.count} 个失败文件加入黑名单`);
  if(sel && remove) dl.selectedTaskId=null;  // 该任务的黑名单已消费，回到实时任务视图
  dl.lastKey=""; dl.page=1;
  loadTasks();
}
async function postControl(url,id,okMsg){
  const r=await fetch(url,{method:"POST",body:JSON.stringify(id==null?{}:{id})});
  const d=await r.json(); toast(d.ok?okMsg:(d.error||"操作失败")); dl.lastKey="";
}
async function togglePause(){
  const paused=dl.lastJob&&dl.lastJob.status==="paused";
  await postControl(paused?"/api/resume":"/api/pause",null,
    paused?"已继续下载":"已暂停下载（在途文件已停下并保留断点）");
}
/* 重试阶段会自动无限重试，不再需要手动「重试失败」；需要停止重试时用「失败转黑名单」 */

/* ===================== 结束后的失败报告 ===================== */
const PROBLEM_STATUS=new Set(["failed","missing","cancelled","pending","downloading","paused"]);
let failShownFor=null;

function retryInfoHtml(job){
  const rt=job.retry||{};
  let tail="";
  if(rt.next_at){
    const sec=Math.max(0,Math.ceil(rt.next_at-Date.now()/1000));
    tail = sec>0 ? ` · 下次重试 <b>${sec}</b>s 后` : " · 即将开始";
  }
  return `<span>轮次 <b>${rt.round||0}</b></span><span>剩余 <b>${rt.remaining||0}</b></span>`+
         `<span>已补回 <b>${rt.recovered||0}</b>${tail}</span>`;
}

function problemLabel(f){
  if(f.stalled) return "多轮重试无进展";
  if(f.status==="failed") return f.error?String(f.error):"下载失败";
  if(f.status==="missing") return "消息缺失，无法获取";
  if(f.status==="cancelled") return "已取消 / 已结束";
  if(f.status==="paused") return "已暂停，未处理";
  if(f.status==="pending"||f.status==="downloading") return "未处理";
  return STATUS_LABEL[f.status]||f.status||"—";
}

function showFailReport(job, problems){
  const c=job.counters||{}, rt=job.retry||{};
  $("failTitle").textContent = job.finished_by_user ? "本次下载已结束" : "本次下载完成";
  $("failSummary").innerHTML=[["下载",c.downloaded||0],["失败",c.failed||0],["跳过",c.skipped||0],
    ["超大",c.too_large||0],["取消",c.cancelled||0],["未处理",job.unfinished||0],
    ["重试轮次",rt.round||0],["补回",rt.recovered||0]]
    .map(([k,v])=>`<span>${k} <b>${v}</b></span>`).join("");
  $("failHint").textContent = problems.length
    ? "失败文件的下载残片由 TDLib 内部保留；重新发起相同条件的任务会从已有进度继续。"
    : "本次没有失败文件。";
  const rows = problems.slice(0,300).map((f,i)=>{
    const pct = f.size?Math.round((f.partial||0)*100/f.size):null;
    const pctText = pct==null?fmtSize(f.partial||0):pct+"%";
    return `<tr><td class="muted">${i+1}</td>
      <td><div class="name" title="${escapeHtml(f.name||'')}">${escapeHtml(f.name||'(文本消息)')}</div></td>
      <td class="muted">${KIND_LABEL[f.kind]||f.kind}</td>
      <td class="muted">${fmtSize(f.size)}</td>
      <td class="muted">${pctText}</td>
      <td class="muted">${f.attempts||0}</td>
      <td class="muted" style="word-break:break-all">${escapeHtml(problemLabel(f))}</td></tr>`;
  }).join("")||'<tr><td colspan="7" class="empty">没有失败文件</td></tr>';
  $("failRows").innerHTML=rows+(problems.length>300
    ? `<tr><td colspan="7" class="muted" style="text-align:center;padding:12px">仅显示前 300 条，共 ${problems.length} 条</td></tr>`:"");
  if(!$("failModal").open) $("failModal").showModal();
}

function maybeShowFailReport(job){
  if(job.status!=="done") return;
  const key=job.started_at||"";
  if(!key||failShownFor===key) return;
  const problems=(job.files||[]).filter(f=>PROBLEM_STATUS.has(f.status));
  const severe=problems.some(f=>["failed","missing","pending","downloading","paused"].includes(f.status));
  if(!job.finished_by_user&&!severe) return;
  failShownFor=key;
  showFailReport(job,problems);
}

/* ===================== 媒体库选择（只读下载目标） ===================== */
let _libsCache=[];
function showLibPath(){
  const id=$("libSelect").value;
  const lib=_libsCache.find(l=>l.id===id);
  $("libPath").textContent = lib ? (lib.path + (lib.exists?"":"（离线）")) : "";
}
async function refreshLibSelect(){
  const {libraries}=await fillLibrarySelect($("libSelect"),{
    onChange: id => { showLibPath(); loadTasks(); },
  });
  _libsCache=libraries; showLibPath();
  loadTasks();  // 任务记录按当前媒体库过滤
}

/* ===================== 初始化 ===================== */
buildKindChips();
(function initDates(){ const t=new Date().toISOString().slice(0,10); $("since").value=t; $("until").value=t; })();
$("btnStart").onclick=()=>startJob(false);
$("btnIncremental").onclick=()=>startJob(true);
$("btnStop").onclick=stopJob;
/* 并发数：任务运行中修改即刻生效（调大立刻提速，调小不打断在途文件） */
$("concurrency").addEventListener("change",async e=>{
  let n=parseInt(e.target.value); if(!n||n<1)n=1; if(n>16)n=16; e.target.value=n;
  try{
    const r=await fetch("/api/concurrency",{method:"POST",body:JSON.stringify({concurrency:n})});
    const d=await r.json();
    if(!d.ok) toast(d.error||"调整失败");
    else if(d.applied) toast(`下载中并发已调整为 ${d.concurrency}`);
    else toast(d.message||"将在下次任务生效");
  }catch(err){ toast("调整失败"); }
});
/* 下载参数：停滞判定阈值与单文件尝试次数，改完即刻热生效（进行中的文件也适用） */
async function loadDownloadParams(){
  try{
    const r=await fetch("/api/download/params"); const d=await r.json();
    if(!d.ok) return;
    if(d.stall_timeout!=null) $("stallTimeout").value=d.stall_timeout;
    if(d.max_attempts!=null) $("maxAttempts").value=d.max_attempts;
  }catch(e){}
}
function readDownloadParamsFromUI(){
  let stall=parseInt($("stallTimeout").value), tries=parseInt($("maxAttempts").value);
  if(!stall)stall=60; if(stall<10)stall=10; if(stall>3600)stall=3600;
  if(!tries)tries=2; if(tries<1)tries=1; if(tries>10)tries=10;
  $("stallTimeout").value=stall; $("maxAttempts").value=tries;
  return {stall_timeout:stall, max_attempts:tries};
}
async function saveDownloadParams(quiet=false){
  const params=readDownloadParamsFromUI();
  try{
    const r=await fetch("/api/download/params",{method:"POST",body:JSON.stringify(params)});
    const d=await r.json();
    if(!d.ok){ if(!quiet)toast(d.error||"保存失败"); return params; }
    $("stallTimeout").value=d.stall_timeout; $("maxAttempts").value=d.max_attempts;
    if(!quiet) toast(`已生效：停滞 ${d.stall_timeout}s / 尝试 ${d.max_attempts} 次`);
    return {stall_timeout:d.stall_timeout, max_attempts:d.max_attempts};
  }catch(err){ if(!quiet)toast("保存失败"); return params; }
}
$("stallTimeout").addEventListener("change",()=>saveDownloadParams());
$("maxAttempts").addEventListener("change",()=>saveDownloadParams());
loadDownloadParams();

/* 文件缓存目录：只影响 TDLib 的 files_directory（下载中转），改完需重启服务 */
function renderCacheDir(d){
  const c=(d&&d.cache_dir)||{};
  const hint=$("cacheDirHint"); if(!hint) return;
  const eff=c.effective||c.default||"";
  const changed=(c.configured||"") && c.configured!==c.effective;
  hint.innerHTML=changed
    ? `当前生效：${escapeHtml(eff)}（配置已改，重启服务后切到 ${escapeHtml(c.configured)}）`
    : `当前生效：${escapeHtml(eff)}`;
}
async function loadCacheDir(){
  try{
    const r=await fetch("/api/download/params"); const d=await r.json();
    if(!d.ok) return;
    $("cacheDir").value=((d.cache_dir||{}).configured)||"";
    renderCacheDir(d);
  }catch(e){}
}
async function saveCacheDir(){
  const value=$("cacheDir").value.trim();
  $("btnSaveCache").disabled=true;
  try{
    const r=await fetch("/api/download/cache",{method:"POST",
      body:JSON.stringify({cache_dir:value})});
    const d=await r.json();
    if(!d.ok){ toast(d.error||"保存失败"); return; }
    $("cacheDir").value=((d.cache_dir||{}).configured)||"";
    renderCacheDir(d);
    toast(d.message||"已保存");
  }catch(e){ toast("保存失败："+e.message); }
  finally{ $("btnSaveCache").disabled=false; }
}
$("btnSaveCache").addEventListener("click",saveCacheDir);
loadCacheDir();

/* 代理：留空=自动探测/直连；保存前先检活，写入 config.json 并尽量热切换 */
function renderProxy(d){
  const hint=$("proxyHint"); if(!hint) return;
  const conf=(d&&d.configured)||"";
  const disp=(d&&d.display)||"直连";
  const alive=!!(d&&d.engine_alive);
  if(d&&d.error){
    hint.innerHTML=`配置有误：${escapeHtml(d.error)}`;
    return;
  }
  hint.innerHTML=conf
    ? `当前代理：${escapeHtml(disp)}${alive?"":"（引擎未启动，下次启动生效）"}`
    : `未配置，当前：${escapeHtml(disp)}（自动探测）`;
}
async function loadProxy(){
  try{
    const r=await fetch("/api/proxy"); const d=await r.json();
    if(!d.ok) return;
    $("proxy").value=d.configured||"";
    renderProxy(d);
  }catch(e){}
}
async function saveProxy(){
  const value=$("proxy").value.trim();
  const btn=$("btnSaveProxy");
  btn.disabled=true; btn.textContent="检活…";
  try{
    const r=await fetch("/api/proxy",{method:"POST",body:JSON.stringify({proxy:value})});
    const d=await r.json();
    if(!d.ok){ toast(d.error||"保存失败"); return; }
    $("proxy").value=value;
    await loadProxy();
    toast(d.message||"已保存");
  }catch(e){ toast("保存失败："+e.message); }
  finally{ btn.disabled=false; btn.textContent="保存"; }
}
$("btnSaveProxy").addEventListener("click",saveProxy);
loadProxy();
$("failClose").onclick=()=>$("failModal").close();
$("failClose2").onclick=()=>$("failModal").close();
$("failModal").addEventListener("click",e=>{ if(e.target===$("failModal")) $("failModal").close(); });
$("taskClose").onclick=()=>$("taskModal").close();
$("taskClose2").onclick=()=>$("taskModal").close();
$("taskRetryBlacklist").onclick=async()=>{
  const id=dl.detailTaskId;
  if(!id) return;
  $("taskRetryBlacklist").disabled=true;
  try{
    const r=await fetch("/api/blacklist/remove",{method:"POST",
      body:JSON.stringify({ids:"all",task_id:id})});
    const d=await r.json();
    if(!d.ok){ toast(d.error||"转换失败"); $("taskRetryBlacklist").disabled=false; return; }
    toast(d.mode==="job"?`已重开任务，重新下载 ${d.count} 个文件`
      :`已把 ${d.count} 个文件移出黑名单并重新入队`);
    if(dl.selectedTaskId===id) dl.selectedTaskId=null;
    $("taskModal").close();
    dl.lastKey=""; dl.page=1;
    await loadTasks();
    if(dl.lastJob) renderJob(dl.lastJob);
  }catch(e){ toast("转换失败："+e.message); $("taskRetryBlacklist").disabled=false; }
};
$("taskModal").addEventListener("click",e=>{ if(e.target===$("taskModal")) $("taskModal").close(); });
refreshLibSelect();
$("btnPause").onclick=togglePause;
$("btnBlacklistAll").onclick=()=>convertAll(false);
$("btnUnblacklistAll").onclick=()=>convertAll(true);
$("btnRetryAllBlacklist").onclick=retryAllBlacklist;
$("statusFilterBtn").onclick=toggleStatusPop;
$("colBtn").onclick=toggleColPop;
/* 列勾选：用 change 事件，避免 label 与 input 双触发导致状态反转 */
document.addEventListener("change",e=>{
  const cb=e.target.closest("#colPop [data-col]");
  if(!cb) return;
  const k=cb.dataset.col;
  cb.checked?dl.hiddenCols.delete(k):dl.hiddenCols.add(k);
  applyCols(); refreshRows();
});
document.addEventListener("click",e=>{
  const act=e.target.closest("#colPop [data-col-action]");
  if(act){
    dl.hiddenCols.clear();          // 全部显示 / 恢复默认（默认=全显示）
    applyCols(); refreshRows(); renderColPop();
    return;
  }
  const showAll=e.target.closest("#colShowAll");
  if(showAll){
    e.preventDefault();
    dl.hiddenCols.clear(); applyCols(); refreshRows(); renderColPop();
    return;
  }
  if(!e.target.closest("#colPop")&&!e.target.closest("#colBtn")) hideColPop();
});
applyCols();
document.addEventListener("click",e=>{
  if(!e.target.closest("#statusPop")&&!e.target.closest("#statusFilterBtn")) hideStatusPop();
});
document.addEventListener("scroll",hideStatusPop,true);
document.addEventListener("scroll",hideColPop,true);
window.addEventListener("resize",hideStatusPop);
window.addEventListener("resize",hideColPop);
document.addEventListener("click",e=>{
  const chip=e.target.closest("#statusPop [data-status]");
  if(chip){
    const s=chip.dataset.status;
    if(s==="__all") dl.statusFilter.clear();
    else if(dl.statusFilter.has(s)) dl.statusFilter.delete(s);
    else dl.statusFilter.add(s);
    dl.page=1; dl.lastKey="";
    renderStatusPop((dl.lastJob&&dl.lastJob.files)||[]);
    if(dl.lastJob) renderJob(dl.lastJob);
    return;
  }
  const td=e.target.closest("[data-task-detail]");
  if(td){ showTaskDetail(td.dataset.taskDetail); return; }
  const tf=e.target.closest("[data-task-filter]");
  if(tf){ setTaskFilter(tf.dataset.taskFilter); return; }
  if(e.target.closest("[data-task-expand]")){ setTasksExpanded(!dl.tasksExpanded); return; }
  const tc=e.target.closest("[data-task-continue]");
  if(tc){ continueTask(tc.dataset.taskContinue); return; }
  const delTask=e.target.closest("[data-task-del]");
  if(delTask){ deleteTask(delTask.dataset.taskDel); return; }
  const selCard=e.target.closest("[data-task-select]");
  if(selCard){ selectTask(selCard.dataset.taskSelect); return; }
  const c=e.target.closest("[data-cancel]");
  if(c){ cancelFile(parseInt(c.dataset.cancel)); return; }
  const bl=e.target.closest("[data-blacklist]");
  if(bl){ blacklistFile(parseInt(bl.dataset.blacklist),false); return; }
  const ubl=e.target.closest("[data-unblacklist]");
  if(ubl){ blacklistFile(parseInt(ubl.dataset.unblacklist),true); return; }
  const p=e.target.closest("[data-pause]");
  if(p){ postControl("/api/pause",parseInt(p.dataset.pause),"已暂停该文件"); return; }
  const rs=e.target.closest("[data-resume]");
  if(rs){ postControl("/api/resume",parseInt(rs.dataset.resume),"已继续该文件"); return; }
  const g=e.target.closest("[data-page]");
  if(g){ dl.page=parseInt(g.dataset.page)||1; dl.lastKey=""; if(dl.lastJob) renderJob(dl.lastJob); }
});

/* ===================== 库迁移合并：已移至媒体服务（8766） ===================== */

startPolling(renderJob);

