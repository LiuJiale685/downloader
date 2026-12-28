/* 采集页（watch.html 专属）
 * 依赖 app.js 的 $ / fmtSize / fmtDate / escapeHtml / toast / renderSidebarLive / startPolling。
 *
 * 数据来自四组接口：
 *   GET  /api/watch/status     采集配置 + 当前窗口/今日汇总（命中/重复等） + 最近一条命中
 *   GET  /api/watch/history    每日汇总 + 明细（可按日期过滤） + 窗口对账（含命中/重复）
 *   GET  /api/watch/reconcile  单个对账窗口下钻：命中文件清单 + 是否重复
 *   POST /api/watch/test       只读检测：群信息 + 群内最新一条消息 + 白名单成员是否在群内
 *   POST /api/watch/config     先检测再保存目标群/白名单，并热重启监听线程
 *   POST /api/watch/restart    仅重启监听线程
 * 台账由随 Web 进程同住的监听线程写入。
 */

const wv = {
  filterDate:"", timer:null, filled:false, busy:false, recKey:"",
  // 表单里展示的是“录入时的名称”，真实编码留在这几个字段里，保存时回填
  targetCode:"", targetShown:"", senderCodes:[], senderShown:[],
};

const W_STATUS_LABEL = {
  pending:"待转发", forwarded:"已转发", dry_run:"已命中（dry-run）",
  failed:"转发失败", missed:"撤回未转",
};
const W_STATUS_CLASS = {
  forwarded:"ok", dry_run:"run", pending:"", failed:"err", missed:"err",
};

function statusPill(st){
  const cls = W_STATUS_CLASS[st] || "";
  return `<span class="pill ${cls}">${escapeHtml(W_STATUS_LABEL[st] || st || "—")}</span>`;
}

/* 一组 (标签, 值) 拼成 .stats 行 */
function statBits(pairs){
  return pairs.map(([k,v]) => `<span>${escapeHtml(k)} <b>${v}</b></span>`).join("");
}

function agoText(s){
  if(s == null) return "—";
  if(s < 60) return `${s} 秒前`;
  if(s < 3600) return `${Math.floor(s/60)} 分钟前`;
  if(s < 86400) return `${Math.floor(s/3600)} 小时前`;
  return `${Math.floor(s/86400)} 天前`;
}

/* ===================== 当前状态 ===================== */
function renderStatus(d){
  const cfg = d.config || {};
  const led = d.ledger || {};
  $("nowText").textContent = d.now ? `服务器时间 ${fmtDate(d.now)}` : "";

  // 监听器状态（跑在 Web 进程里，配置改了会热重启）
  const lsn = d.listener || {};
  const lsnEl = $("cfgListen");
  if(lsn.running){
    lsnEl.className = "pill ok";
    lsnEl.textContent = "监听运行中";
    lsnEl.title = lsn.started_at ? `启动于 ${fmtDate(lsn.started_at)}` : "";
  } else {
    lsnEl.className = lsn.error ? "pill err" : "pill warn";
    lsnEl.textContent = cfg.enabled ? "监听未运行" : "配置未启用";
    lsnEl.title = lsn.error || "";
  }
  $("cfgTargetName").textContent = cfg.target_title
    ? `当前：${cfg.target_title}（chat_id ${cfg.target_chat_id}）`
    : (cfg.target_chat_id ? `当前：chat_id ${cfg.target_chat_id}` : "尚未配置目标群");

  // 表单只在首次加载（或刚保存完）时回填，避免轮询把正在编辑的内容覆盖掉
  if(!wv.filled){
    fillForm(cfg.target_chat_id, cfg.target_title,
             cfg.sender_allow, cfg.sender_labels);
    $("watchDryRun").checked = !!cfg.dry_run;
    wv.filled = true;
  }

  const bits = [];
  bits.push(cfg.enabled
    ? `<span class="pill ok">配置已启用</span>`
    : `<span class="pill warn">配置未启用</span>`);
  bits.push(cfg.dry_run
    ? `<span class="pill run">dry-run（只判定不转发）</span>`
    : `<span class="pill ok">真转发</span>`);
  bits.push(led.exists
    ? `<span class="pill ok">台账已就绪 · 更新于 ${agoText(led.updated_ago_s)}</span>`
    : `<span class="pill err">尚无台账</span>`);
  if(!cfg.target_chat_id) bits.push(`<span class="muted">未配置目标群</span>`);
  $("stateRow").innerHTML = bits.join("");

  // 配置摘要
  const labels = cfg.sender_labels || {};
  const allow = cfg.sender_allow || [];
  const cfgBits = [
    ["目标群", cfg.target_chat_id
      ? `${escapeHtml(cfg.target_title || "（无群名）")}<span class="muted mono" style="font-size:11px"> chat_id ${escapeHtml(String(cfg.target_chat_id))}</span>`
      : "—"],
    ["白名单", allow.length
      ? allow.map(id => {
          const name = labels[id];
          return name && name !== String(id)
            ? `${escapeHtml(name)}<span class="muted mono" style="font-size:11px"> ${escapeHtml(String(id))}</span>`
            : `<span class="mono">${escapeHtml(String(id))}</span>`;
        }).join("、")
      : "—"],
    ["相册策略", escapeHtml(cfg.album_strategy || "—")],
    ["发送窗口", escapeHtml((cfg.windows || []).join(" / ") || "—")],
    ["对账延迟", `${cfg.reconcile_delay_min != null ? cfg.reconcile_delay_min : "—"} 分钟`],
    ["限速", `${cfg.max_forwards_per_minute != null ? cfg.max_forwards_per_minute : "—"} 条/分`],
    ["台账", `<span class="mono">${escapeHtml(led.path || "—")}</span>`],
  ];
  const cfgBox = $("curWinRow");
  if(!led.exists){
    cfgBox.innerHTML = `<span class="muted">台账文件不存在：监听还没产出过命中，或者监听未启动。`;
  } else if(!d.current_window){
    cfgBox.innerHTML = statBits(cfgBits);
  } else {
    const w = d.window_stats || {};
    cfgBox.innerHTML = statBits(cfgBits) + `<span style="flex-basis:100%;height:0"></span>` + statBits([
      ["本窗口命中", `${w.hits || 0}`],
      ["本窗口体积", fmtSize(w.bytes || 0)],
      ["已转发", `${w.forwarded || 0}`],
      ["失败", `${w.failed || 0}`],
      ["撤回未转", `${w.missed || 0}`],
    ]);
  }

  const cur = d.current_window;
  $("curWinLabel").textContent = cur ? cur.label : "—";
  $("curWinLabel").className = "pill" + (cur ? " run" : "");
  $("curWinRange").textContent = cur
    ? `${fmtDate(cur.start)} → ${fmtDate(cur.end)}`
    : "当前没有已知的发送窗口";

  const td = d.today_stats;
  $("todayRow").innerHTML = td
    ? statBits([
        ["命中", `${td.hits || 0}`],
        ["重复（库里已存在）", `${td.duplicates || 0}`],
        ["体积", fmtSize(td.bytes || 0)],
        ["已转发", `${td.forwarded || 0}`],
        ["失败", `${td.failed || 0}`],
        ["撤回未转", `${td.missed || 0}`],
      ])
    : `<span class="muted">暂无今日数据</span>`;
}

/* ===================== 历史 ===================== */
function renderDays(days){
  const tb = $("dayRows");
  if(!days || !days.length){
    tb.innerHTML = `<tr><td colspan="5" class="empty">暂无记录</td></tr>`;
    return;
  }
  tb.innerHTML = days.map(d => {
    const on = wv.filterDate === d.date ? " style=\"background:var(--panel-2)\"" : "";
    return `<tr${on}>
      <td><a href="#" data-day="${escapeHtml(d.date)}" style="color:var(--accent);text-decoration:none">${escapeHtml(d.date)}</a></td>
      <td>${d.hits || 0}</td>
      <td>${fmtSize(d.bytes || 0)}</td>
      <td>${d.failed || 0}</td>
      <td>${d.missed || 0}</td>
    </tr>`;
  }).join("");
  tb.querySelectorAll("[data-day]").forEach(a => {
    a.onclick = ev => {
      ev.preventDefault();
      setFilter(a.dataset.day);
    };
  });
}

function renderHits(hits){
  $("hitCount").textContent = `${(hits || []).length} 条`;
  const tb = $("hitRows");
  if(!hits || !hits.length){
    tb.innerHTML = `<tr><td colspan="5" class="empty">暂无记录</td></tr>`;
    return;
  }
  tb.innerHTML = hits.map(h => `<tr>
    <td class="mono">${escapeHtml(fmtDate(h.created_at))}</td>
    <td>${escapeHtml(h.kind || "—")}</td>
    <td>${h.file_size ? fmtSize(h.file_size) : "—"}</td>
    <td title="${escapeHtml(h.file_name || "")}">${escapeHtml(h.file_name || "—")}</td>
    <td>${statusPill(h.status)}</td>
  </tr>`).join("");
}

function renderReconcile(rows){
  const tb = $("recRows");
  if(!rows || !rows.length){
    tb.innerHTML = `<tr><td colspan="4" class="empty">暂无对账记录</td></tr>`;
    return;
  }
  tb.innerHTML = rows.map(r => {
    const zero = /^zero/.test(r.result || "");
    const on = wv.recKey === r.key ? " style=\"background:var(--panel-2)\"" : "";
    const dup = (r.duplicates == null) ? "—" : `${r.duplicates} 个`;
    const stat = (r.hits == null)
      ? `<span class="muted">—</span>`
      : `<a href="#" data-rec="${escapeHtml(r.key)}" style="color:var(--accent);text-decoration:none">命中 ${r.hits} 个 · 重复 ${dup}</a>`;
    return `<tr${on}>
      <td class="mono">${escapeHtml(r.key || "—")}</td>
      <td class="mono">${escapeHtml(fmtDate(r.checked_at))}</td>
      <td>${stat}</td>
      <td>${zero ? `<span class="pill err">零命中（告警）</span>`
                 : `<span class="pill ok">${escapeHtml(r.result || "ok")}</span>`}</td>
    </tr>`;
  }).join("");
  tb.querySelectorAll("[data-rec]").forEach(a => {
    a.onclick = ev => {
      ev.preventDefault();
      openRecDetail(a.dataset.rec);
    };
  });
}

/* ===================== 对账下钻 ===================== */
async function openRecDetail(key){
  if(!key) return;
  wv.recKey = key;
  const card = $("recDetailCard");
  card.style.display = "";
  $("recDetailKey").textContent = key;
  $("recDetailStat").textContent = "加载中…";
  $("recDetailRows").innerHTML = `<tr><td colspan="6" class="empty">加载中…</td></tr>`;
  try{
    const r = await fetch(`/api/watch/reconcile?key=${encodeURIComponent(key)}`).then(x => x.json());
    if(!r.ok){
      $("recDetailStat").textContent = r.error || "读取失败";
      $("recDetailRows").innerHTML = `<tr><td colspan="6" class="empty">${escapeHtml(r.error || "读取失败")}</td></tr>`;
      return;
    }
    $("recDetailStat").textContent = `该窗口命中 ${r.hits} 个文件，其中 ${r.duplicates} 个库里已存在`;
    const files = r.files || [];
    if(!files.length){
      $("recDetailRows").innerHTML = `<tr><td colspan="6" class="empty">该窗口没有命中文件</td></tr>`;
      return;
    }
    $("recDetailRows").innerHTML = files.map(f => `<tr>
      <td class="mono">${escapeHtml(fmtDate(f.created_at))}</td>
      <td class="mono">${escapeHtml(String(f.msg_id == null ? "—" : f.msg_id))}</td>
      <td>${escapeHtml(f.kind || "—")}</td>
      <td>${f.size ? fmtSize(f.size) : "—"}</td>
      <td title="${escapeHtml(f.file_name || "")}">${escapeHtml(f.file_name || "—")}</td>
      <td>${f.duplicate ? `<span class="pill warn">重复</span>` : `<span class="pill ok">新增</span>`}</td>
    </tr>`).join("");
  }catch(e){
    $("recDetailStat").textContent = "网络错误";
    $("recDetailRows").innerHTML = `<tr><td colspan="6" class="empty">读取失败</td></tr>`;
  }
}

function closeRecDetail(){
  wv.recKey = "";
  $("recDetailCard").style.display = "none";
}

/* ===================== 目标群与白名单 ===================== */
const HINT_DEFAULT = "检测会读取群信息、拉取群内最新一条消息、并核对成员是否在群内（是否管理员只作提示）；保存前一定会先检测。";

function probePayload(force){
  const refs = formRefs();
  return {
    target: refs.target,
    senders: refs.senders,
    dry_run: $("watchDryRun").checked,
    force: !!force,
  };
}

/* 表单里显示名称、真实编码藏在 wv 里：没改动的内容按名称还原成编码提交，
   新增/改动的内容按手填的 user_id / @用户名 原样提交。 */
function formRefs(){
  const tv = $("watchTarget").value.trim();
  const target = (wv.targetCode && tv === wv.targetShown) ? wv.targetCode : tv;
  const sv = $("watchSenders").value.trim();
  const senders = wv.senderCodes.length ? mapNamesToCodes(sv) : sv;
  return {target, senders};
}

function mapNamesToCodes(text){
  const map = new Map();
  wv.senderShown.forEach((name, i) => { if(!map.has(name)) map.set(name, wv.senderCodes[i]); });
  return text.split(/[,，;；]+/).map(s => s.trim()).filter(Boolean)
    .map(t => map.get(t) || t).join(", ");
}

/* 把目标群/白名单回填进表单：名称进输入框，编码进下方小字 */
function fillForm(targetId, targetTitle, allow, labels){
  const ids = (allow || []).map(String);
  const names = ids.map(id => (labels && labels[id]) || id);
  wv.targetCode = targetId ? String(targetId) : "";
  wv.targetShown = wv.targetCode
    ? ((targetTitle || "").trim() || wv.targetCode) : "";
  wv.senderCodes = ids;
  wv.senderShown = names;
  $("watchTarget").value = wv.targetShown;
  $("watchSenders").value = names.join(", ");
  $("watchTargetCode").textContent = wv.targetCode ? `chat_id：${wv.targetCode}` : "";
  $("watchSendersCode").textContent = ids.length
    ? `user_id：${ids.map((id, i) => (names[i] === id ? id : `${names[i]} ${id}`)).join("、")}`
    : "";
}

function setBusy(busy, text){
  ["btnWatchSearch","btnWatchTest","btnWatchSave","btnWatchRestart"].forEach(id => {
    const el = $(id); if(el) el.disabled = busy;
  });
  wv.busy = busy;
  $("watchHint").textContent = text || HINT_DEFAULT;
}

function checkRow(c){
  const cls = c.ok === true ? "ok"
    : (c.ok === false ? (c.level === "warn" ? "warn" : "err") : "");
  const icon = c.ok === true ? "✓" : (c.ok === false ? (c.level === "warn" ? "!" : "✕") : "·");
  return `<div style="display:flex;gap:9px;align-items:baseline;padding:3px 0">
    <span class="pill ${cls}" style="min-width:20px;justify-content:center">${icon}</span>
    <span style="font-size:12.5px;min-width:180px">${escapeHtml(c.name)}</span>
    <span class="muted" style="font-size:12px">${escapeHtml(c.detail || "")}</span>
  </div>`;
}

function chatBlock(chat){
  if(!chat) return "";
  const bits = [
    ["群名", chat.title || "（无标题）"],
    ["chat_id", String(chat.id)],
    ["类型", chat.is_supergroup ? "超级群" : (chat.type || "—")],
    ["成员", chat.member_count ? `${chat.member_count} 人` : "—"],
    ["用户名", chat.username ? "@" + chat.username : "—"],
  ];
  const warn = chat.protected
    ? `<div class="pill warn" style="margin:6px 0">群已开启「禁止转发/保存内容」，转发会被拒</div>`
    : "";
  return `<div class="stats" style="margin-bottom:6px">${bits.map(([k,v]) =>
    `<span>${escapeHtml(k)} <b>${escapeHtml(String(v))}</b></span>`).join("")}</div>${warn}`;
}

function latestBlock(m){
  if(!m) return `<div class="muted" style="font-size:12px;margin:8px 0">没有读到群内消息</div>`;
  const who = m.sender_id == null
    ? "匿名 / 以群身份发言"
    : `${m.sender_name || "未命名"}${m.sender_username ? " @" + m.sender_username : ""} · ${m.sender_id}`;
  return `<div style="border:1px solid var(--line);border-radius:10px;padding:10px 12px;margin:10px 0">
    <div class="muted" style="font-size:11.5px;margin-bottom:6px">群内最新一条消息</div>
    <div style="font-size:12.5px;line-height:1.75">
      <div>${escapeHtml(who)}</div>
      <div class="mono">msg ${m.id} · ${escapeHtml(fmtDate(m.date))} · ${escapeHtml(m.kind || "—")}${
        m.size ? " · " + fmtSize(m.size) : ""}</div>
      <div class="muted" style="margin-top:4px">${
        m.text ? escapeHtml(m.text)
               : "（无文本 · " + escapeHtml(m.content_type || "未知内容") + "）"}</div>
    </div>
  </div>`;
}

function sendersBlock(list){
  if(!list || !list.length) return "";
  const cell = v => v === true ? `<span class="pill ok">可</span>`
    : (v === false ? `<span class="pill err">否</span>` : `<span class="muted">—</span>`);
  return `<table class="files" style="table-layout:fixed">
    <thead><tr>
      <th style="width:190px">白名单成员</th>
      <th style="width:120px">user_id</th>
      <th style="width:110px">群内身份</th>
      <th style="width:110px">删他人消息</th>
      <th style="width:90px">发言</th>
      <th>说明</th>
    </tr></thead>
    <tbody>${list.map(s => `<tr>
      <td>${escapeHtml(s.input || s.name || s.username || "—")}${
        s.name && s.name !== s.input
          ? `<span class="muted" style="font-size:11px"> ${escapeHtml(s.name)}</span>` : ""}</td>
      <td class="mono">${escapeHtml(s.user_id == null ? "—" : String(s.user_id))}</td>
      <td>${s.status
        ? `<span class="pill ${s.in_chat === false ? "err"
            : (s.is_admin ? "ok" : "warn")}">${escapeHtml(s.status)}</span>`
        : "—"}</td>
      <td>${cell(s.can_delete_messages)}</td>
      <td>${cell(s.can_post_messages)}</td>
      <td class="muted" style="font-size:12px">${escapeHtml(s.error || "")}</td>
    </tr>`).join("")}</tbody>
  </table>`;
}

function renderProbe(d){
  const box = $("watchResult");
  if(!box) return;
  if(d.error && !(d.checks || []).length){
    box.innerHTML = `<div class="pill err">检测失败</div>
      <div class="muted" style="font-size:12.5px;margin-top:8px">${escapeHtml(d.error)}</div>`;
    return;
  }
  box.innerHTML = `${d.ok ? `<div class="pill ok">检测通过</div>`
                          : `<div class="pill err">检测未通过</div>`}
    <div style="margin:10px 0 0">${chatBlock(d.chat)}</div>
    ${latestBlock(d.latest)}
    <div style="border-top:1px solid var(--line);padding-top:10px">
      ${(d.checks || []).map(checkRow).join("")}
    </div>
    <div style="margin-top:12px;overflow:auto;max-height:32vh">${sendersBlock(d.senders)}</div>
    ${d.ok ? "" : `<div style="margin-top:12px">
      <button class="ghost" id="btnWatchForce">仍要保存（忽略检测失败）</button></div>`}`;
  const force = $("btnWatchForce");
  if(force) force.onclick = () => saveConfig(true);
}

function renderChatList(d){
  const box = $("watchChatList");
  if(!box) return;
  if(!d.ok){
    box.innerHTML = `<span class="pill err">搜索失败</span>
      <span class="muted" style="font-size:12px;margin-left:8px">${escapeHtml(d.error || "")}</span>`;
    return;
  }
  const list = d.chats || [];
  if(!list.length){
    box.innerHTML = `<span class="muted" style="font-size:12px">
      没有匹配的超级群。可直接填 chat_id 或 t.me 链接，或换个关键字再搜。</span>`;
    return;
  }
  box.innerHTML = `<div class="muted" style="font-size:11.5px;margin-bottom:6px">点一行填入目标群</div>
    <div class="chips">${list.map(c => `<button class="chip" data-cid="${escapeHtml(String(c.id))}" data-title="${escapeHtml(c.title || "")}">
      ${escapeHtml(c.title || "(无标题)")}<span class="n">${escapeHtml(String(c.id))}</span></button>`
    ).join("")}</div>`;
  box.querySelectorAll("[data-cid]").forEach(btn => {
    btn.onclick = () => {
      const title = (btn.dataset.title || "").trim();
      wv.targetCode = btn.dataset.cid;
      wv.targetShown = title || btn.dataset.cid;
      $("watchTarget").value = wv.targetShown;
      $("watchTargetCode").textContent = `chat_id：${btn.dataset.cid}`;
      wv.filled = true;
      toast("已填入群组，点「检测接入」验证", 2500);
    };
  });
}

async function searchChats(){
  const q = $("watchTarget").value.trim();
  setBusy(true, q ? `正在搜索「${q}」…` : "正在列出最近的超级群…");
  try{
    const r = await fetch(`/api/watch/chats?q=${encodeURIComponent(q)}&limit=20`);
    const d = await r.json();
    renderChatList(d);
    if(!d.ok) toast(d.error || "搜索失败", 4000);
  }catch(e){
    toast("搜索失败：" + e.message, 4000);
  }finally{
    setBusy(false);
  }
}

async function testAccess(){
  const body = probePayload(false);
  if(!body.target){ toast("请先填写目标群"); return; }
  setBusy(true, "正在检测：解析群组、拉取最新消息、核对成员是否在群内…");
  try{
    const r = await fetch("/api/watch/test", {method:"POST", body:JSON.stringify(body)});
    const d = await r.json();
    renderProbe(d);
    toast(d.ok ? "检测通过" : "检测未通过，见下方明细", 3000);
  }catch(e){
    toast("检测失败：" + e.message, 4000);
  }finally{
    setBusy(false);
  }
}

function applySaved(s){
  fillForm(s.target_chat_id, s.target_title, s.sender_allow, s.sender_labels);
  $("watchDryRun").checked = !!s.dry_run;
  wv.filled = true;
}

async function saveConfig(force){
  const body = probePayload(force);
  if(!body.target){ toast("请先填写目标群"); return; }
  if(!body.senders){ toast("请至少填写一个白名单成员"); return; }
  setBusy(true, force ? "正在强制保存并重启监听…" : "正在检测并保存…");
  try{
    const r = await fetch("/api/watch/config", {method:"POST", body:JSON.stringify(body)});
    const d = await r.json();
    if(d.result) renderProbe(d.result);
    if(!d.ok){ toast(d.error || "保存失败", 5000); return; }
    if(d.saved) applySaved(d.saved);
    const lsn = d.listener || {};
    toast(lsn.running ? "已保存，监听已用新配置重启"
                     : `已保存，但监听未运行：${lsn.error || "配置未启用"}`, 5000);
    loadStatus();
  }catch(e){
    toast("保存失败：" + e.message, 4000);
  }finally{
    setBusy(false);
  }
}

async function restartListener(){
  setBusy(true, "正在重启监听…");
  try{
    const r = await fetch("/api/watch/restart", {method:"POST"});
    const d = await r.json();
    if(!d.ok){ toast(d.error || "重启失败", 4000); return; }
    const lsn = d.listener || {};
    toast(lsn.running ? "监听已重启"
                     : `监听未运行：${lsn.error || "配置未启用"}`, 5000);
    loadStatus();
  }catch(e){
    toast("重启失败：" + e.message, 4000);
  }finally{
    setBusy(false);
  }
}

/* ===================== 拉取 ===================== */
async function loadStatus(){
  try{
    const r = await fetch("/api/watch/status");
    const d = await r.json();
    if(d.ok) renderStatus(d);
  }catch(e){ /* 轮询失败静默，下一轮再试 */ }
}

async function loadHistory(){
  const qs = new URLSearchParams();
  qs.set("limit", "300");
  if(wv.filterDate) qs.set("date", wv.filterDate);
  try{
    const r = await fetch(`/api/watch/history?${qs.toString()}`);
    const d = await r.json();
    if(!d.ok) return;
    renderDays(d.days || []);
    renderHits(d.hits || []);
    renderReconcile(d.reconcile || []);
    if(!d.exists){
      $("dayRows").innerHTML = `<tr><td colspan="5" class="empty">尚无台账：监听启动后采到第一条记录才会有数据</td></tr>`;
    }
  }catch(e){ /* 静默 */ }
}

function reload(){ loadStatus(); loadHistory(); }

function setFilter(date){
  wv.filterDate = date || "";
  $("filterDate").value = wv.filterDate;
  loadHistory();
}

function init(){
  $("btnRefresh").onclick = () => { reload(); toast("已刷新", 1200); };
  $("filterDate").onchange = () => setFilter($("filterDate").value);
  $("btnClearDate").onclick = () => setFilter("");
  $("btnRecDetailClose").onclick = closeRecDetail;
  // 目标群与白名单：搜索 / 检测 / 保存并应用 / 重启监听
  $("btnWatchSearch").onclick = searchChats;
  $("btnWatchTest").onclick = testAccess;
  $("btnWatchSave").onclick = () => saveConfig(false);
  $("btnWatchRestart").onclick = restartListener;
  ["watchTarget","watchSenders"].forEach(id => {
    $(id).addEventListener("input", () => { wv.filled = true; });
  });
  $("watchDryRun").addEventListener("change", () => { wv.filled = true; });
  // 侧边栏实时条（与其它页共享 /api/status）
  startPolling(renderSidebarLive, 2000);
  reload();
  wv.timer = setInterval(() => { if(!wv.busy) reload(); }, 5000);
}

document.addEventListener("DOMContentLoaded", init);
