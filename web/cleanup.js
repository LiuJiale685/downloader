/* 清理收藏模块（cleanup.html 专属）
 * 流程：预览可删清单 → 勾选 / 全选 → 二次确认（输入「删除」）→ 后台分批删除 → 轮询进度。
 * 依赖 app.js 的 $ / KIND_LABEL / fmtSize / fmtDate / escapeHtml / toast /
 * fillLibrarySelect / renderSidebarLive / startPolling。
 */
const MEDIA_KINDS = ["photo", "video", "animation", "sticker", "document", "audio", "voice"];
const cl = {
  state: { library: null, since: "", until: "", kinds: new Set(MEDIA_KINDS),
           includeForwarded: false },
  items: [],
  selected: new Set(),
  mode: "ids",       // ids=删选中；all=删全部可删
  pollTimer: null,
  lastStatus: "",
};

function buildKindChips(){
  const box = $("kindChips"); box.innerHTML = "";
  MEDIA_KINDS.forEach(k => {
    const el = document.createElement("span");
    el.className = "chip" + (cl.state.kinds.has(k) ? " on" : "");
    el.textContent = KIND_LABEL[k] || k;
    el.onclick = () => {
      cl.state.kinds.has(k) ? cl.state.kinds.delete(k) : cl.state.kinds.add(k);
      el.classList.toggle("on");
    };
    box.appendChild(el);
  });
}

function renderSummary(extra){
  const size = cl.items.filter(it => cl.selected.has(it.msg_id))
    .reduce((sum, it) => sum + (it.size || 0), 0);
  const rows = [
    ["可删消息", cl.items.length], ["可删体积", fmtSize(cl.state.totalSize || 0)],
    ["已勾选", cl.selected.size], ["勾选体积", fmtSize(size)],
  ];
  if (extra) rows.push(...extra);
  $("sumRow").innerHTML = rows.map(([k, v]) =>
    `<span>${k} <b>${escapeHtml(v)}</b></span>`).join("");
  $("btnDelete").disabled = !cl.selected.size;
  $("btnDelete").textContent = cl.selected.size ? `删除选中（${cl.selected.size}）` : "删除选中";
  $("btnDeleteAll").disabled = !cl.items.length;
  $("btnDeleteAll").textContent = cl.items.length ? `删除全部可删（${cl.items.length}）` : "删除全部可删";
}

function rowHtml(it, i){
  const tags = (it.tags || []).map(t => `<span class="tag">${escapeHtml(t)}</span>`).join("")
    || '<span class="muted">—</span>';
  const checked = cl.selected.has(it.msg_id) ? " checked" : "";
  return `<tr>
    <td><input type="checkbox" data-id="${it.msg_id}"${checked} style="width:auto"></td>
    <td class="muted mono">${it.msg_id}</td>
    <td><div class="name" title="${escapeHtml(it.path)}">${escapeHtml(it.name)}</div>
        <div class="muted" style="font-size:11.5px">${escapeHtml(it.library_name || "")}</div></td>
    <td class="muted">${KIND_LABEL[it.kind] || it.kind}</td>
    <td class="muted">${fmtSize(it.size)}</td>
    <td class="muted">${fmtDate(it.date)}</td>
    <td>${tags}</td></tr>`;
}

function renderRows(){
  const tbody = $("rows");
  if (!cl.items.length){
    tbody.innerHTML = '<tr><td colspan="7" class="empty">没有可删除的消息</td></tr>';
    $("checkAll").checked = false;
    renderSummary();
    return;
  }
  tbody.innerHTML = cl.items.map(rowHtml).join("");
  const allChecked = cl.items.every(it => cl.selected.has(it.msg_id));
  $("checkAll").checked = allChecked;
  renderSummary();
}

async function loadCandidates(){
  const p = new URLSearchParams({
    library: cl.state.library || "", since: cl.state.since, until: cl.state.until,
    kinds: [...cl.state.kinds].join(","),
  });
  if (cl.state.includeForwarded) p.set("include_forwarded", "1");
  $("messageLine").textContent = "正在读取清单...";
  const r = await fetch("/api/cleanup/candidates?" + p);
  const d = await r.json();
  if (!d.ok){ toast(d.error || "读取失败"); return; }
  cl.items = d.items || [];
  cl.state.totalSize = d.size || 0;
  cl.selected.clear();
  renderRows();
  const skipped = d.skipped ? `，${d.skipped} 条因本地文件缺失/大小不符被排除` : "";
  const protectedMsg = d.protected && !cl.state.includeForwarded
    ? `，${d.protected} 条自动转发的资源已保护` : "";
  const truncated = d.truncated ? "（表格只显示前 500 条，删除时按全部清单执行）" : "";
  $("messageLine").textContent =
    `可删 ${d.count} 条 · 合计 ${fmtSize(d.size)}${skipped}${protectedMsg}${truncated}`;
}

/* ===================== 删除 ===================== */
function askConfirm(mode){
  cl.mode = mode;
  const n = mode === "all" ? cl.items.length : cl.selected.size;
  if (!n){ toast("先勾选要删除的消息"); return; }
  const size = mode === "all"
    ? cl.state.totalSize || 0
    : cl.items.filter(it => cl.selected.has(it.msg_id)).reduce((s, it) => s + (it.size || 0), 0);
  $("confirmSummary").innerHTML = [["将删除", n + " 条"], ["合计体积", fmtSize(size)]]
    .map(([k, v]) => `<span>${k} <b>${v}</b></span>`).join("");
  $("confirmInput").value = "";
  $("confirmGo").disabled = true;
  $("confirmModal").showModal();
}

async function doDelete(){
  const body = {
    library_id: cl.state.library || null,
    since: cl.state.since || null, until: cl.state.until || null,
    kinds: [...cl.state.kinds], confirm: "删除",
    include_forwarded: cl.state.includeForwarded,
  };
  if (cl.mode === "all") body.all = true;
  else body.ids = [...cl.selected];

  const r = await fetch("/api/cleanup", { method: "POST", body: JSON.stringify(body) });
  const d = await r.json();
  if (!d.ok){ toast(d.error || "删除失败"); return; }
  $("confirmModal").close();
  toast(`开始删除 ${d.count} 条消息`);
  cl.lastStatus = "";
  startCleanupPolling();
}

function renderCleanup(c){
  const running = c.status === "running";
  $("btnStopDelete").disabled = !running;
  $("btnPreview").disabled = running;
  $("btnDelete").disabled = running || !cl.selected.size;
  $("btnDeleteAll").disabled = running || !cl.items.length;
  const pct = c.total ? Math.round((c.done || 0) * 100 / c.total) : 0;
  $("progressBar").style.width = pct + "%";
  if (c.error) $("messageLine").textContent = "错误：" + c.error;
  else if (c.message) $("messageLine").textContent = c.message;
  renderSummary([["已删除", c.deleted || 0]]);
  if (c.status === "done" || c.status === "error") refuseRepeats(c);
}

function refuseRepeats(c){
  if (cl.lastStatus === c.status + (c.finished_at || "")) return;
  cl.lastStatus = c.status + (c.finished_at || "");
  stopCleanupPolling();
  if (c.status === "done"){
    toast(c.message || "删除完成");
    loadCandidates();  // 刷新清单，已删的不会再出现
  } else {
    toast(c.error || "删除失败");
    loadCandidates();
  }
}

function startCleanupPolling(){
  stopCleanupPolling();
  const tick = async () => {
    try {
      const r = await fetch("/api/cleanup/status");
      const d = await r.json();
      if (d.ok) renderCleanup(d.cleanup);
    } catch (e) { /* 忽略瞬时失败 */ }
  };
  tick();
  cl.pollTimer = setInterval(tick, 900);
}

function stopCleanupPolling(){
  if (cl.pollTimer){ clearInterval(cl.pollTimer); cl.pollTimer = null; }
}

async function stopDelete(){
  await fetch("/api/cleanup/stop", { method: "POST" });
  toast("已请求停止，正在结束当前批次");
}

/* ===================== 事件绑定 ===================== */
$("rows").addEventListener("change", e => {
  const box = e.target.closest('input[type="checkbox"][data-id]');
  if (!box) return;
  const id = parseInt(box.dataset.id);
  box.checked ? cl.selected.add(id) : cl.selected.delete(id);
  renderSummary();
});
$("checkAll").addEventListener("change", e => {
  if (e.target.checked) cl.items.forEach(it => cl.selected.add(it.msg_id));
  else cl.selected.clear();
  renderRows();
});
$("btnPreview").onclick = loadCandidates;
$("includeForwarded").addEventListener("change", e => {
  cl.state.includeForwarded = e.target.checked;
  loadCandidates();
});
$("btnDelete").onclick = () => askConfirm("ids");
$("btnDeleteAll").onclick = () => askConfirm("all");
$("btnStopDelete").onclick = stopDelete;
$("since").addEventListener("change", e => { cl.state.since = e.target.value; });
$("until").addEventListener("change", e => { cl.state.until = e.target.value; });
$("confirmInput").addEventListener("input", e => {
  $("confirmGo").disabled = e.target.value.trim() !== "删除";
});
$("confirmClose").onclick = () => $("confirmModal").close();
$("confirmCancel").onclick = () => $("confirmModal").close();
$("confirmModal").addEventListener("click", e => {
  if (e.target === $("confirmModal")) $("confirmModal").close();
});
$("confirmGo").onclick = doDelete;

/* ===================== 初始化 ===================== */
buildKindChips();
renderSummary();
fillLibrarySelect($("libSelect"), {
  includeAll: true,
  onChange: id => { cl.state.library = id; loadCandidates(); },
}).then(({ active }) => {
  if (!cl.state.library) cl.state.library = active;
  loadCandidates();
});
startPolling(renderSidebarLive);
startCleanupPolling();
