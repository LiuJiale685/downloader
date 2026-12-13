/* 收藏媒体库 —— 两个服务共用的纯工具与常量（无网络请求）。
 * 下载端页面先加载 app-common.js + app.js；
 * 媒体端页面先加载 app-common.js + app-media.js。各自再加载本页脚本。
 */

const $ = id => document.getElementById(id);

const KINDS = ["photo","video","animation","sticker","audio","voice","document","text"];
const KIND_LABEL = { photo:"图片", video:"视频", animation:"动图", sticker:"贴纸", audio:"音频", voice:"语音", document:"文件", text:"文本" };
const STATUS_LABEL = { pending:"等待", downloading:"下载中", downloaded:"已下载", exists:"已存在",
  skipped:"跳过", too_large:"超大跳过", cancelled:"已取消", failed:"失败", missing:"消息缺失",
  deleted_remote:"云端已删", paused:"已暂停", archived:"已归档", blacklisted:"已拉黑" };
const STATUS_CLASS = { downloaded:"ok", exists:"ok", skipped:"", too_large:"warn",
  cancelled:"warn", failed:"err", missing:"err", downloading:"run", pending:"",
  deleted_remote:"warn", paused:"warn", archived:"warn", blacklisted:"warn" };

function escapeHtml(s){
  return String(s==null?"":s).replace(/[&<>"']/g,
    c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
}
function fmtSize(n){
  if(n==null) return "—";
  const u=["B","KB","MB","GB"]; let v=n,i=0;
  while(v>=1024 && i<u.length-1){ v/=1024; i++; }
  return (i===0 ? v : v.toFixed(1)) + u[i];
}
function fmtSpeed(n){
  if(n==null || n<=0) return "—";
  return fmtSize(n)+"/s";
}
/* 秒 → 时:分:秒 / 分:秒 */
function fmtEta(sec){
  if(sec==null || !isFinite(sec)) return "—";
  sec=Math.max(0,Math.round(sec));
  const h=Math.floor(sec/3600), m=Math.floor(sec%3600/60), s=sec%60;
  const p=n=>String(n).padStart(2,"0");
  return h ? `${h}:${p(m)}:${p(s)}` : `${m}:${p(s)}`;
}
function fmtDuration(sec){ return fmtEta(sec); }
function fmtDate(s){
  if(!s) return "—";
  const d=new Date(s), p=n=>String(n).padStart(2,"0");
  return `${d.getFullYear()}-${p(d.getMonth()+1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
}

let toastTimer=null;
function toast(msg, ms){
  const el=$("toast"); if(!el) return;
  el.textContent=msg; el.classList.add("show");
  clearTimeout(toastTimer);
  toastTimer=setTimeout(()=>el.classList.remove("show"), ms||2000);
}
