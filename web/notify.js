/* 通知页（notify.html 专属）
 * 依赖 app.js 的 $ / escapeHtml / toast / renderSidebarLive / startPolling。
 *
 *   GET  /api/notify/status  当前 notify 配置（secret 只回传是否已设置）+ 调度线程状态
 *   POST /api/notify/config  保存配置并热重启调度线程
 *   POST /api/notify/test    用页面当前填写的值发一条测试消息
 *   POST /api/health/check   立即跑一轮自检，结果只回页面（不发钉钉）
 */

const nv = { timer:null, filled:false, busy:false, healthBusy:false };

const HEALTH_LABEL = { ok:"正常", warn:"注意", fail:"异常" };
const HEALTH_CLASS = { ok:"ok", warn:"warn", fail:"err" };

function statBits(pairs){
  return pairs.map(([k,v]) => `<span>${escapeHtml(k)} <b>${v}</b></span>`).join("");
}

/* 表单只在首次加载（或保存完）时回填，避免轮询覆盖正在编辑的内容 */
function fillForm(cfg){
  $("cfgEnabled").checked = !!cfg.enabled;
  $("cfgWebhook").value = cfg.webhook_url || "";
  $("cfgSecret").value = "";
  $("cfgMobiles").value = (cfg.at_mobiles || []).join(", ");
  $("cfgAtAll").checked = !!cfg.at_all;
  $("cfgOnJobDone").checked = !!cfg.on_job_done;
  $("cfgOnReconcile").checked = !!cfg.on_reconcile;
  $("cfgOnStartup").checked = !!cfg.on_startup;
  $("cfgQuietStart").value = cfg.quiet_start || "";
  $("cfgQuietEnd").value = cfg.quiet_end || "";
  $("cfgInterval").value = cfg.hourly_interval_h;
  $("cfgOnlyActive").checked = !!cfg.hourly_only_when_active;
  $("cfgSlackMin").value = cfg.slack_min;
  nv.filled = true;
}

function renderStatus(d){
  const cfg = d.config || {};
  const pill = $("runPill");
  if(d.running){
    pill.className = "pill ok";
    pill.textContent = "调度运行中";
  } else {
    pill.className = cfg.enabled ? "pill err" : "pill warn";
    pill.textContent = cfg.enabled ? "调度未运行" : "未启用";
  }

  const bits = [];
  if(!cfg.enabled) bits.push(`<span class="pill warn">未启用</span>`);
  else if(!cfg.webhook_url) bits.push(`<span class="pill err">缺少 Webhook</span>`);
  else if(d.running) bits.push(`<span class="pill ok">通知已启用</span>`);
  else bits.push(`<span class="pill warn">已配置但调度未运行</span>`);
  bits.push(cfg.on_job_done
    ? `<span class="pill ok">任务完成通知：开</span>`
    : `<span class="pill">任务完成通知：关</span>`);
  bits.push(cfg.on_reconcile
    ? `<span class="pill ok">采集对账通知：开</span>`
    : `<span class="pill">采集对账通知：关</span>`);
  bits.push(cfg.on_startup
    ? `<span class="pill ok">启动通知：开</span>`
    : `<span class="pill">启动通知：关</span>`);
  bits.push(`<span class="muted">小时通知 每 ${cfg.hourly_interval_h} 小时</span>`);
  bits.push(`<span class="muted">静默 ${cfg.quiet_start}–${cfg.quiet_end}</span>`);
  if(d.last_error) bits.push(`<span class="pill err" title="${escapeHtml(d.last_error)}">上次发送失败</span>`);
  $("stateRow").innerHTML = bits.join(" ");

  const sp = $("secretPill");
  sp.className = "pill" + (cfg.secret_set ? " ok" : "");
  sp.textContent = cfg.secret_set ? "已设置加签密钥" : "未设置加签密钥";
  $("nextHint").textContent = d.next ? `下次：${d.next}` : "";

  const summary = [
    ["Webhook", cfg.webhook_url ? `<span class="mono">${escapeHtml(cfg.webhook_url)}</span>` : "—"],
    ["加签", cfg.secret_set ? "已设置" : "未设置"],
    ["@手机号", (cfg.at_mobiles || []).length ? escapeHtml((cfg.at_mobiles || []).join("、")) : "—"],
    ["@所有人", cfg.at_all ? "是" : "否"],
    ["静默时段", `${cfg.quiet_start}–${cfg.quiet_end}`],
    ["小时间隔", `每 ${cfg.hourly_interval_h} 小时`],
    ["仅有任务/新增才发", cfg.hourly_only_when_active ? "是" : "否"],
    ["补发窗口", `${cfg.slack_min} 分钟`],
    ["任务完成通知", cfg.on_job_done ? "开启" : "关闭"],
    ["采集对账通知", cfg.on_reconcile ? "开启" : "关闭"],
    ["启动通知", cfg.on_startup ? "开启" : "关闭"],
  ];
  $("summaryRow").innerHTML = statBits(summary);

  if(!nv.filled) fillForm(cfg);
}

function payload(){
  const mobiles = $("cfgMobiles").value
    .split(/[,，]/).map(s => s.trim()).filter(Boolean);
  const body = {
    enabled: $("cfgEnabled").checked,
    webhook_url: $("cfgWebhook").value.trim(),
    at_mobiles: mobiles,
    at_all: $("cfgAtAll").checked,
    on_job_done: $("cfgOnJobDone").checked,
    on_reconcile: $("cfgOnReconcile").checked,
    on_startup: $("cfgOnStartup").checked,
    quiet_start: $("cfgQuietStart").value,
    quiet_end: $("cfgQuietEnd").value,
    hourly_interval_h: $("cfgInterval").value,
    hourly_only_when_active: $("cfgOnlyActive").checked,
    slack_min: $("cfgSlackMin").value,
  };
  const secret = $("cfgSecret").value.trim();
  if(secret) body.secret = secret;
  return body;
}

function showResult(ok, text){
  $("notifyResult").innerHTML = ok
    ? `<div class="pill ok">${escapeHtml(text)}</div>`
    : `<div class="pill err">${escapeHtml(text)}</div>`;
}

function healthItem(c){
  const name = c.name || "";
  const detail = c.detail || "";
  if(!detail) return name;
  if(name.startsWith("采集账号")) return name + detail;
  return `${name} —— ${detail}`;
}

function renderHealth(d){
  const checks = d.checks || [];
  const bits = [];
  bits.push(d.status === "ok"
    ? `<span class="pill ok">总体正常</span>`
    : `<span class="pill ${HEALTH_CLASS[d.status] || "warn"}">总体${HEALTH_LABEL[d.status] || d.status}</span>`);
  bits.push(`<span class="muted">${escapeHtml(d.summary || "")}${
    d.proxy ? " · 代理 " + escapeHtml(d.proxy) : ""}</span>`);
  checks.forEach(c => {
    const cls = HEALTH_CLASS[c.status] || "";
    bits.push(`<span class="pill ${cls}" title="${escapeHtml(c.detail)}">${
      escapeHtml(c.name)}：${escapeHtml(HEALTH_LABEL[c.status] || c.status)}</span>`);
  });
  $("healthRow").innerHTML = bits.join(" ");
  const details = checks.filter(c => c.status !== "ok")
    .map(c => healthItem(c));
  if(details.length){
    const box = document.createElement("div");
    box.className = "muted";
    box.style.cssText = "font-size:12px;margin-top:10px;line-height:1.75;flex-basis:100%";
    box.textContent = details.join("；");
    $("healthRow").appendChild(box);
  }
}

async function runHealthCheck(){
  if(nv.healthBusy) return;
  nv.healthBusy = true;
  const btn = $("btnHealthCheck");
  btn.disabled = true;
  btn.textContent = "自检中…";
  $("healthRow").innerHTML = `<span class="muted">正在自检（联网校验最多几秒）…</span>`;
  try{
    const r = await fetch("/api/health/check", {method:"POST"});
    const d = await r.json();
    if(!d.ok){ $("healthRow").innerHTML =
      `<span class="pill err">${escapeHtml(d.error || "自检失败")}</span>`; return; }
    renderHealth(d);
    toast("自检完成", 1800);
  }catch(e){
    $("healthRow").innerHTML = `<span class="pill err">自检失败：${escapeHtml(e.message)}</span>`;
  }finally{
    nv.healthBusy = false;
    btn.disabled = false;
    btn.textContent = "立即自检";
  }
}

async function saveConfig(){
  const body = payload();
  if(body.enabled && !body.webhook_url){
    toast("开启通知前请先填写 Webhook 地址", 3500);
    return;
  }
  setBusy(true, "正在保存并应用…");
  try{
    const r = await fetch("/api/notify/config", {method:"POST", body:JSON.stringify(body)});
    const d = await r.json();
    if(!d.ok){ showResult(false, d.error || "保存失败"); toast(d.error || "保存失败", 5000); return; }
    renderStatus(d);
    fillForm(d.config || {});  // 保存成功后用服务端规范化结果回填（起止填反会被交换）
    showResult(true, d.running ? "已保存，通知调度已启动" : "已保存（当前未启用通知）");
    toast("已保存", 2000);
  }catch(e){
    toast("保存失败：" + e.message, 4000);
  }finally{
    setBusy(false);
  }
}

async function sendTest(){
  const body = payload();
  if(!body.webhook_url){ toast("请先填写 Webhook 地址", 3000); return; }
  setBusy(true, "正在发送测试消息…");
  try{
    const r = await fetch("/api/notify/test", {method:"POST", body:JSON.stringify(body)});
    const d = await r.json();
    if(!d.ok){ showResult(false, d.error || "发送失败"); toast(d.error || "发送失败", 5000); return; }
    showResult(true, "测试消息已发送，请到钉钉群确认");
    toast("测试消息已发送", 3000);
  }catch(e){
    toast("发送失败：" + e.message, 4000);
  }finally{
    setBusy(false);
  }
}

function clearSecret(){
  const body = payload();
  body.clear_secret = true;
  setBusy(true, "正在清除加签密钥…");
  fetch("/api/notify/config", {method:"POST", body:JSON.stringify(body)})
    .then(r => r.json())
    .then(d => {
      if(!d.ok){ showResult(false, d.error || "清除失败"); return; }
      renderStatus(d);
      fillForm(d.config || {});
      showResult(true, "已清除加签密钥");
    })
    .catch(e => toast("清除失败：" + e.message, 4000))
    .finally(() => setBusy(false));
}

function setBusy(flag, hint){
  nv.busy = flag;
  const btn = $("btnNotifySave");
  btn.disabled = flag;
  btn.textContent = flag ? "处理中…" : "保存并应用";
  $("notifyHint").textContent = hint || "保存的是整页配置，保存后会热重启通知调度线程，无需重启服务。";
}

async function loadStatus(){
  try{
    const r = await fetch("/api/notify/status");
    const d = await r.json();
    if(d.ok) renderStatus(d);
  }catch(e){ /* 轮询失败静默 */ }
}

function init(){
  $("btnRefresh").onclick = () => { loadStatus(); toast("已刷新", 1200); };
  $("btnNotifySave").onclick = saveConfig;
  $("btnNotifyTest").onclick = sendTest;
  $("btnHealthCheck").onclick = runHealthCheck;
  $("btnClearSecret").onclick = clearSecret;
  ["cfgEnabled","cfgWebhook","cfgSecret","cfgMobiles","cfgAtAll","cfgOnJobDone",
   "cfgOnReconcile","cfgOnStartup","cfgQuietStart","cfgQuietEnd","cfgInterval",
   "cfgOnlyActive","cfgSlackMin"].forEach(id => {
    $(id).addEventListener("input", () => { nv.filled = true; });
    $(id).addEventListener("change", () => { nv.filled = true; });
  });
  startPolling(renderSidebarLive, 2000);
  loadStatus();
  nv.timer = setInterval(() => { if(!nv.busy) loadStatus(); }, 5000);
}

document.addEventListener("DOMContentLoaded", init);
