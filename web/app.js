/* 收藏媒体库 —— 下载端（server.py, 8765）页面脚本。
 * 依赖 app-common.js 的 $ / KINDS / KIND_LABEL / STATUS_LABEL / STATUS_CLASS /
 * fmtSize / escapeHtml / toast 等纯工具。
 * 下载页 / 清理页 各自再用本文件提供的下载/采集状态轮询与库选择（只读）。
 */

const STATE_LABEL = { idle:"空闲", scanning:"扫描中", running:"下载中", retrying:"重试中", paused:"已暂停", done:"已完成", error:"出错" };

/* 渲染侧边栏的实时状态条（下载页等都有 #sideLive 等节点）。 */
function renderSidebarLive(job){
  const busy = job.status==="running" || job.status==="scanning" ||
               job.status==="retrying" || job.status==="paused";
  const box=$("sideLive"); if(box) box.classList.toggle("on", busy);
  if($("liveState")) $("liveState").textContent = STATE_LABEL[job.status] || job.status;
  const c=job.counters || {};
  const pct = job.total ? Math.round((job.checked||0)*100/job.total) : 0;
  if($("livePct")) $("livePct").textContent = pct;
  if($("liveDl")) $("liveDl").textContent = c.downloaded || 0;
  if($("liveTotal")) $("liveTotal").textContent = job.total || 0;
  const rt = job.retry || {};
  const retrying = job.status==="retrying";
  if($("liveRetry")){
    $("liveRetry").style.display = retrying ? "" : "none";
    $("liveRetry").textContent = retrying
      ? `第 ${rt.round||0} 轮 · 剩余 ${rt.remaining||0} 个 · 补回 ${rt.recovered||0}`
      : "";
  }
}

async function fetchStatus(){
  try {
    const r=await fetch("/api/status");
    const d=await r.json();
    return d.ok ? d.job : null;
  } catch(e){ return null; }
}

/* 每 interval 毫秒拉一次 /api/status，把 job 交给回调。返回停止函数。 */
function startPolling(cb, interval=900){
  const tick = async ()=>{ const job=await fetchStatus(); if(job) cb(job); };
  tick();
  const id = setInterval(tick, interval);
  return ()=>clearInterval(id);
}

/* ===================== 媒体库（下载目标，只读） =====================
 * 库的新建/切换/删除/迁移均在媒体服务（8766），下载端仅读取用来选下载目标。 */
async function fetchLibraries(){
  const r=await fetch("/api/libraries"); const d=await r.json();
  return d.ok ? d : {libraries:[], active:null};
}

/* 渲染一个 <select> 为库列表。opts: { value:'<id>|all', includeAll:bool, onChange:fn } */
function fillLibrarySelect(select, opts={}){
  return fetchLibraries().then(({libraries, active})=>{
    const val = opts.value || active;
    select.innerHTML = "";
    if(opts.includeAll){
      const o=document.createElement("option"); o.value="all"; o.textContent="全部库（聚合）";
      if(val==="all") o.selected=true; select.appendChild(o);
    }
    libraries.forEach(l=>{
      const o=document.createElement("option"); o.value=l.id;
      o.textContent = l.name + (l.exists ? "" : "（离线）") + (l.id===active?" ★":"");
      if(val===l.id) o.selected=true;
      select.appendChild(o);
    });
    if(opts.onChange) select.onchange = ()=>opts.onChange(select.value);
    return {libraries, active};
  });
}

/* ===================== 退出服务（优雅停服） =====================
 * 唯一入口是 POST /api/shutdown（带确认字段）：服务端先结束下载/清理任务
 * （已下载文件与断点保留），再停通知与采集监听、关 socket、关 TDLib 落盘 binlog。
 * 直接杀进程会留下 td.binlog.new 与 .engine.lock，只能靠下次启动时清理。 */

const SHUTDOWN_BUSY_STATES = ["running","scanning","retrying","paused"];

function injectShutdownButton(){
  const side = document.querySelector("aside.side");
  if(!side || $("btnShutdown")) return;
  const style = document.createElement("style");
  style.textContent = `
aside.side .side-exit { padding: 0 10px 12px; }
aside.side .side-exit button { width: 100%; justify-content: center; padding: 9px 12px; font-size: 12.5px; }
@media (max-width: 720px) {
  aside.side .side-exit { padding: 0 6px 10px; }
  aside.side .side-exit button { font-size: 0; padding: 12px 0; }
  aside.side .side-exit button::before { content: "⏻"; font-size: 16px; }
}`;
  document.head.appendChild(style);

  const box = document.createElement("div");
  box.className = "side-exit";
  const btn = document.createElement("button");
  btn.id = "btnShutdown";
  btn.type = "button";
  btn.className = "ghost";
  btn.textContent = "退出服务";
  btn.title = "结束下载/清理任务后优雅关闭服务（保留断点）";
  btn.onclick = shutdownService;
  box.appendChild(btn);
  const live = $("sideLive");
  side.insertBefore(box, live || null);
}

function showShutdownOverlay(text, detail){
  let mask = $("shutdownMask");
  if(!mask){
    mask = document.createElement("div");
    mask.id = "shutdownMask";
    mask.style.cssText =
      "position:fixed;inset:0;z-index:9999;background:rgba(14,17,22,.94);" +
      "display:flex;flex-direction:column;gap:10px;align-items:center;justify-content:center;" +
      "color:#e7ecf3;font-size:14px;text-align:center;padding:24px";
    const title = document.createElement("div");
    title.id = "shutdownText";
    title.style.cssText = "font-size:16px;font-weight:600";
    const hint = document.createElement("div");
    hint.id = "shutdownHint";
    hint.style.cssText = "color:#8b98a9;font-size:12.5px";
    mask.appendChild(title);
    mask.appendChild(hint);
    document.body.appendChild(mask);
  }
  $("shutdownText").textContent = text;
  $("shutdownHint").textContent = detail || "任务已收尾，正在释放 TDLib 会话...";
}

function pollUntilStopped(){
  const timer = setInterval(async ()=>{
    try {
      const r = await fetch("/api/status", {cache:"no-store"});
      if(!r.ok) throw new Error("down");
    } catch(e){
      clearInterval(timer);
      // 遮罩层级高于 toast，重启提示直接写在遮罩里，避免看起来什么都没发生
      showShutdownOverlay("服务已停止",
        "重新运行 start_server.bat 即可再次启动，可关闭此标签页。");
    }
  }, 1500);
}

async function shutdownService(){
  const job = await fetchStatus();
  const busy = job && SHUTDOWN_BUSY_STATES.includes(job.status);
  const tip = busy
    ? "当前有任务在运行：会先结束本次任务（已下载的文件与断点保留），然后关闭服务。\n\n确定退出服务吗？"
    : "确定退出服务吗？退出后需重新运行 start_server.bat 才能再次使用。";
  if(!confirm(tip)) return;
  const btn = $("btnShutdown");
  if(btn){ btn.disabled = true; btn.textContent = "正在退出..."; }
  try {
    const r = await fetch("/api/shutdown", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({confirm: "shutdown"}),
    });
    const d = await r.json();
    if(!d.ok) throw new Error(d.error || "退出请求失败");
    showShutdownOverlay(d.accepted ? "服务正在收尾退出..." : "服务已在退出中...");
    pollUntilStopped();
  } catch(e){
    if(btn){ btn.disabled = false; btn.textContent = "退出服务"; }
    toast("退出失败：" + e.message, 4000);
  }
}

injectShutdownButton();
