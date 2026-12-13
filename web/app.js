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
