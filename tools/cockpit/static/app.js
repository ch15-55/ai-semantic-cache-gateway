"use strict";

const $ = id => document.getElementById(id);
const $$ = sel => [...document.querySelectorAll(sel)];
const node = (tag, text, cls) => {
  const n = document.createElement(tag);
  if (text !== undefined) n.textContent = text;
  if (cls) n.className = cls;
  return n;
};
const put = (id, text) => {$(id).textContent = text;};
const num = (v, d = 1) => Number.isFinite(v) ? v.toLocaleString("zh-CN", {minimumFractionDigits:d,maximumFractionDigits:d}) : "—";
const pct = v => Number.isFinite(v) ? num(v) + "%" : "—";
const ratio = v => Number.isFinite(v) ? pct(v * 100) : "—";
const clock = new Intl.DateTimeFormat("zh-CN",{timeZone:"Asia/Shanghai",hourCycle:"h23",hour:"2-digit",minute:"2-digit",second:"2-digit"});
const dateTime = new Intl.DateTimeFormat("zh-CN",{timeZone:"Asia/Shanghai",dateStyle:"medium",timeStyle:"short"});
const colors = ["#60e4c0","#63baf0","#e6ae6b","#b9a1fc"];
const tabs = {monitor:"实时监控",v3:"集群与预算",preflight:"拓扑与预检",gateway:"网关运维",bench:"压测编排",chat:"对话沙盒",theater:"答辩剧场",history:"历史与证据"};
const states = {idle:"等待发压",running:"运行中",stopping:"停止派发，正在排空",done:"已完成",aborted:"已中止",failed:"失败"};
let token = "", tab, site, preflight, configLoaded, configLoading, timer, monitorTurn = 0;
let recentJob, renderedRun, history = [], chat, toastTimer;
const graphs=new Map();

function toast(text, error=false) {
  const box=$("toast");
  box.classList.toggle("error",error);
  box.hidden=false;
  box.textContent=text;
  clearTimeout(toastTimer);
  toastTimer=setTimeout(()=>{box.hidden=true;},error?6800:3300);
}
function badge(text,kind="") {return node("span",text,"badge "+kind);}
function lamp(id,kind,textId,text) {$(id).className="lamp "+kind;put(textId,text);}
function cockpitRequest(path,method="GET",data,signal) {
  const headers={};
  if (method!=="GET" && token) headers["X-Cockpit-Admin-Token"]=token;
  if (data!==undefined) headers["Content-Type"]="application/json";
  return fetch(path,{method,headers,signal,cache:"no-store",body:data===undefined?undefined:JSON.stringify(data)});
}
async function api(path,method="GET",data,signal) {
  const res=await cockpitRequest(path,method,data,signal);
  if (!res.ok) {
    const err=await res.json().catch(()=>({}));
    if (res.status===401 && !$("auth-dialog").open) $("auth-dialog").showModal();
    throw new Error(err.error || "请求失败（HTTP "+res.status+"）");
  }
  return res;
}
const json=async (...args)=>(await api(...args)).json();
function action(button,fn) {
  if (button?.disabled) return;
  if (button) button.disabled=true;
  Promise.resolve().then(fn).catch(e=>{if(e.name!=="AbortError")toast(e.message,true);}).finally(()=>{
    if(button)button.disabled=false;
    setJobButtons(recentJob);
  });
}
function selectTab(next) {
  if (!Object.hasOwn(tabs,next)) next="monitor";
  if (tab===next) return;
  tab=next;
  $$("[data-tab]").forEach(a=>{
    if(a.dataset.tab===tab)a.setAttribute("aria-current","page");
    else a.removeAttribute("aria-current");
  });
  Object.keys(tabs).forEach(t=>{$("page-"+t).hidden=t!==tab;});
  put("page-label",tabs[tab]);
  window.CockpitV2?.select(tab);
  managePoll();
  if (tab==="gateway") {
    if (!configLoaded) loadEditor().catch(e=>put("config-state",e.message));
    const seen=site;
    if (!preflight) json("/api/preflight").then(r=>{if (site===seen && !preflight)renderMocks(r.origins);}).catch(()=>{});
  }
  if (tab==="history") loadHistory().catch(e=>put("history-status",e.message));
  if (tab==="bench" && recentJob) renderJob(recentJob);
  window.scrollTo(0,0);
}
function managePoll() {
  clearTimeout(timer);
  monitorTurn++;
  if (tab==="monitor" && !document.hidden) poll(monitorTurn);
  window.CockpitV3?.managePoll();
}
async function poll(turn) {
  const start=performance.now();
  try {
    const result=await json("/api/monitor");
    if(turn===monitorTurn)renderMonitor(result);
  } catch {
    if(turn===monitorTurn)lamp("gateway-lamp","bad","gateway-telemetry","网关采样中断");
  } finally {
    if(turn===monitorTurn)timer=setTimeout(()=>poll(turn),Math.max(100,1000-(performance.now()-start)));
  }
}

const keyFields=["gateway_key","gateway_admin_key","direct_key","redis_key"];
const siteFields=["gateway","model","redis","embedding","reranker","gateway_binary","config_path"];
function renderSettings(data) {
  site=data.site;
  const f=$("site-form").elements;
  for(const k of siteFields)f[k].value=site[k];
  for(let i=0;i<4;i++)f["origin-"+i].value=site.origins[i]?.url || "";
  for(const k of keyFields) {
    f[k].value="";
    f[k].placeholder=data["has_"+k]?"已设置 · 留空保留":"未设置";
  }
  $("clear-keys").checked=false;
  const sel=$("knee-form").elements.origin, old=sel.value;
  sel.replaceChildren(...site.origins.map(n=>new Option(n.id,n.id)));
  if(site.origins.some(n=>n.id===old))sel.value=old;
  put("hero-model","模型 "+site.model);
  put("hero-nodes",site.origins.length+" 个 Direct 副本");
}
$("site-form").addEventListener("submit",e=>{
  e.preventDefault();
  action(e.submitter,async()=>{
    const f=$("site-form").elements;
    const data=Object.fromEntries(siteFields.map(k=>[k,f[k].value.trim()]));
    data.origins=Array.from({length:4},(_,i)=>({id:"origin-"+i,url:f["origin-"+i].value.trim()})).filter(n=>n.url);
    for(const k of keyFields)if(f[k].value || $("clear-keys").checked)data[k]=f[k].value;
    renderSettings(await json("/api/settings","PUT",data));
    configLoaded=false;preflight=undefined;
    renderMocks([]);
    const row=tr(["拓扑已变更，请重新执行预检"]);row.firstChild.colSpan=4;
    $("probe-rows").replaceChildren(row);
    $("apply-kv").disabled=true;
    put("preflight-note","等待执行");put("site-state","拓扑已更新");
    toast("现场拓扑已保存");
  });
});
function tr(values) {
  const row=node("tr");
  for(const value of values){
    const cell=node("td");
    if(value instanceof Node)cell.append(value);
    else cell.textContent=value;
    row.append(cell);
  }
  return row;
}
function table(names,rows) {
  const wrap=node("div",undefined,"table-wrap"), t=node("table"), th=node("thead"), r=node("tr"), b=node("tbody");
  r.append(...names.map(n=>node("th",n)));th.append(r);b.append(...rows);t.append(th,b);wrap.append(t);return wrap;
}
function renderMocks(origins) {
  const mocks=origins.filter(n=>n.kind==="mock");
  $("mock-controls").hidden=mocks.length===0;
  $("mock-rows").replaceChildren(...mocks.map(n=>{
    const line=node("div",undefined,"mock-row"), buttons=node("div",undefined,"actions");
    for (const [command,label] of [["down","下线"],["up","恢复"],["reset","复位"]]) {
      const b=node("button",label);
      b.addEventListener("click",()=>action(b,async()=>{await json("/api/origins/"+n.id+"/"+command,"POST");toast(n.id+" · "+label+"已执行");}));
      buttons.append(b);
    }
    line.append(node("span",n.id),buttons);return line;
  }));
}
$("preflight-run").addEventListener("click",e=>action(e.currentTarget,async()=>{
  put("preflight-note","正在探测");
  try {preflight=await json("/api/preflight");}
  catch(error){put("preflight-note","探测失败");throw error;}
  const names={ok:["正常","good"],warn:["待核验","warn"],error:["异常","bad"]};
  $("probe-rows").replaceChildren(...preflight.rows.map(r=>{
    const status=node("div",undefined,"status-cell"), [label,cls]=names[r.status];
    status.append(node("i",undefined,"lamp "+cls),node("span",label));
    return tr([r.label,status,num(r.elapsed_ms,0)+" ms",r.detail]);
  }));
  const kv=preflight.recommended_kv_capacity_tokens;
  const count=preflight.origins.filter(n=>n.healthy).length;
  put("preflight-note",count+" / "+preflight.origins.length+" 副本健康 · 目标上下文 "+num(preflight.context_target,0)+(kv?" · KV 推荐 "+num(kv,0)+" tokens":""));
  $("apply-kv").disabled=!kv;
  renderMocks(preflight.origins);
}));

const fields=[
  ["每实例 KV 容量","routing.kv_capacity_tokens","number"],
  ["每实例并发上限","routing.max_concurrency_per_instance","number"],
  ["L3 与上游并行","cache.l3.overlap_upstream","bool"],
  ["L3 运行模式","cache.l3.mode","mode"],
  ["L3 提示词上限","cache.l3.max_prompt_tokens","number"],
  ["保留二级亲和","routing.affinity_queue_spill.sticky_secondary","bool"],
  ["上游明文 HTTP/2","upstream.unencrypted_http2","bool"]
];
function renderEditor(config) {
  const profiles={main:"PPU32K 主模板",compat:"兼容模板",cpu:"CPU 兜底"};
  put("config-template",profiles[config.template] || "现场 YAML");
  $$("[data-template]").forEach(b=>b.classList.toggle("active",b.dataset.template===(config.template || "file")));
  $("config-fields").replaceChildren(...fields.map(([label,key,type])=>{
    const l=node("label"), inp=node(type==="number"?"input":"select");
    inp.name=key;
    if(type==="number"){inp.type="number";inp.step="1";inp.min="0";inp.placeholder="保留现有设置";}
    else{
      inp.append(new Option("保留现有设置",""));
      if(type==="bool")inp.append(new Option("启用","true"),new Option("关闭","false"));
      else inp.append(new Option("enforce","enforce"),new Option("shadow","shadow"));
    }
    inp.value=config.fields[key]===undefined?"":String(config.fields[key]);
    inp.dataset.original=inp.value;
    l.append(node("span",label),node("code",key),inp);return l;
  }));
  put("config-state",config.managed_config?(config.running_config===config.managed_config?"受管网关使用此版本":"已校验 · 下次启动生效"):"编辑后由网关验证");
  $("config-state").title=config.managed_config || "";
  configLoaded=true;
}
function loadEditor() {
  if(!configLoading)configLoading=json("/api/config").then(renderEditor).finally(()=>{configLoading=undefined;});
  return configLoading;
}
function editValues() {
  return Object.fromEntries(fields.flatMap(([,key,type])=>{
    const input=$("config-form").elements[key];
    if(!input?.value || input.value===input.dataset.original)return [];
    return [[key,type==="number"?Number(input.value):type==="bool"?input.value==="true":input.value]];
  }));
}
async function changeConfig(data) {
  put("config-state","正在运行 gateway -check-config");
  try {
    renderEditor(await json("/api/config","PUT",data));
    toast(data.restart?"配置已校验，受管网关已重启":"配置已校验并保存");
  } catch(e) {put("config-state",e.message);throw e;}
}
async function fillEditor(key,value) {
  location.hash="gateway";
  selectTab("gateway");
  if(!configLoaded)await loadEditor();
  const n=$("config-form").elements[key];n.value=value;n.focus();n.scrollIntoView({block:"center"});
  toast("已填入推荐值，请校验并保存");
}
$("apply-kv").addEventListener("click",e=>action(e.currentTarget,()=>fillEditor("routing.kv_capacity_tokens",preflight.recommended_kv_capacity_tokens)));
$("apply-knee").addEventListener("click",e=>action(e.currentTarget,()=>fillEditor("routing.max_concurrency_per_instance",recentJob.result.recommended_concurrency)));
$("config-form").addEventListener("submit",e=>{e.preventDefault();action(e.submitter,()=>changeConfig({fields:editValues()}));});
$("config-restart").addEventListener("click",e=>{if($("config-form").reportValidity())action(e.currentTarget,()=>changeConfig({fields:editValues(),restart:true}));});
$$("[data-template]").forEach(b=>b.addEventListener("click",()=>action(b,()=>changeConfig({template:b.dataset.template}))));
$$("[data-gateway]").forEach(b=>b.addEventListener("click",()=>action(b,async()=>{
  const result=await json("/api/gateway/"+b.dataset.gateway,"POST");
  renderProcess(result.process);
  if(["start","restart"].includes(b.dataset.gateway))await loadEditor();
  toast("网关操作已完成");
})));
$("detail-load").addEventListener("click",e=>action(e.currentTarget,async()=>{
  const data=await json("/api/gateway/details/"+$("detail-name").value);
  $("diagnostics").hidden=false;put("diagnostics",JSON.stringify(data,null,2));
}));
function renderProcess(p) {
  if(!p)return;
  $("process-label").className="badge"+(p.running?" good":"");
  put("process-label",p.running?"本地运行 · PID "+p.pid:"未托管");
  for(const b of $$("[data-gateway=start],[data-gateway=stop]"))b.disabled=b.dataset.gateway==="start"?p.running:!p.running;
}

function line(name,color,get,dash=false){return {name,color,get,dash};}
function axisMax(values){
  const max=values.reduce((v,n)=>Number.isFinite(n)?Math.max(v,n):v,0);
  if(max<=0)return 1;
  const p=10**Math.floor(Math.log10(max));
  return ([1,2,2.5,5,10].find(n=>n*p>=max*1.03) || 10)*p;
}
function legend(id,series){
  const el=$("legend-"+id);
  if(!el)return;
  el.replaceChildren(...series.map(s=>{
    const item=node("span"), dot=node("i");
    dot.style.backgroundColor=s.color;item.append(dot,s.name);return item;
  }));
}
function graph(id,points,series,options={}){
  const names=series.map(s=>s.name).join(";");
  if(graphs.get(id)?.names!==names)legend(id,series);
  graphs.set(id,{points,series,options,names});
  draw(id);
}
function draw(id){
  const value=graphs.get(id), canvas=$("chart-"+id);
  if(!value || !canvas)return;
  const {width:w,height:h}=canvas.getBoundingClientRect();
  if(w<30 || h<30)return;
  const dpr=Math.min(devicePixelRatio || 1,2);
  if(canvas.width!==Math.round(w*dpr) || canvas.height!==Math.round(h*dpr)){
    canvas.width=Math.round(w*dpr);canvas.height=Math.round(h*dpr);
  }
  const c=canvas.getContext("2d"), {points,series,options:o}=value;
  c.setTransform(dpr,0,0,dpr,0,0);c.clearRect(0,0,w,h);
  const l=42,r=w-(o.right?41:13),t=11,b=h-23;
  const hi=o.fixed || axisMax(series.filter(s=>!s.dash).flatMap(s=>points.map(s.get)));
  const end=points.length?Date.parse(points.at(-1).time):Date.now();
  const start=end-(o.window || 120000);
  const x=p=>l+Math.max(0,Math.min(1,(Date.parse(p.time)-start)/(end-start)))*(r-l);
  const y=(v,max)=>b-Math.min(1,Math.max(0,v/max))*(b-t);
  c.font="10px Consolas, monospace";c.strokeStyle="#27384b";c.fillStyle="#93a9bc";c.textAlign="right";
  for(let i=0;i<=4;i++){
    const yp=t+(b-t)*i/4, v=hi*(1-i/4);
    c.beginPath();c.moveTo(l,yp);c.lineTo(r,yp);c.stroke();
    c.fillText(o.fixed?Math.round(v*100)+"%":Number(v.toPrecision(3)),l-6,yp+4);
    if(o.right){c.textAlign="left";c.fillText((100-i*25)+"%",r+5,yp+4);c.textAlign="right";}
  }
  c.textAlign="center";
  for(let i=0;i<=4;i++){
    const xp=l+(r-l)*i/4;
    c.fillText(i===4?"现在":"−"+Math.round((end-start)*(4-i)/4000)+"s",xp,b+16);
    if(i>0 && i<4){c.beginPath();c.moveTo(xp,t);c.lineTo(xp,b);c.stroke();}
  }
  if(!points.some(p=>series.some(s=>Number.isFinite(s.get(p))))){
    c.font="12px sans-serif";c.fillText("等待有效采样",(l+r)/2,(t+b)/2);return;
  }
  c.save();c.beginPath();c.rect(l-2,t-2,r-l+4,b-t+4);c.clip();
  series.forEach((s,idx)=>{
    const max=s.dash&&o.right?1:hi;
    const get=p=>{
      if(!o.stack)return s.get(p);
      const parts=series.slice(0,idx+1).map(line=>line.get(p));
      return parts.every(Number.isFinite)?parts.reduce((a,b)=>a+b,0):null;
    };
    const segment=points=>{
      if(!points.length || o.stack && !points.some(p=>s.get(p)>0))return;
      c.beginPath();
      points.forEach((p,i)=>{const xx=x(p),yy=y(get(p),max);if(i)c.lineTo(xx,yy);else c.moveTo(xx,yy);});
      c.lineWidth=1.7;c.strokeStyle=s.color;c.setLineDash(s.dash?[4,4]:[]);
      if(!o.stack)c.stroke();
      if(o.stack && points.length>1){
        for(const p of [...points].reverse())c.lineTo(x(p),y(get(p)-s.get(p),max));
        c.closePath();c.fillStyle=s.color+"80";c.fill();
      }
      if(points.length===1){const p=points[0];c.beginPath();c.arc(x(p),y(get(p),max),2.4,0,Math.PI*2);c.fillStyle=s.color;c.fill();}
    };
    let run=[];
    for(const p of points){if(Number.isFinite(get(p)))run.push(p);else{segment(run);run=[];}}
    segment(run);
  });
  c.restore();
}
const observer=new ResizeObserver(entries=>entries.forEach(e=>draw(e.target.id.slice(6))));
$$("canvas").forEach(c=>observer.observe(c));
function renderMonitor(m){
  const p=m.point, miss=Object.entries(m.sources).filter(([,v])=>v!=="ok");
  const sourceNames={metrics:"Prometheus",cache:"缓存",instances:"实例",pressure:"压力"};
  lamp("gateway-lamp",miss.length===4?"bad":miss.length?"warn":"good","gateway-telemetry",miss.length?"缺少 "+miss.map(([k])=>sourceNames[k]).join("、")+" 数据":"网关观测在线");
  put("sample-time",clock.format(new Date(m.time)));
  put("kpi-rps",num(p.rps));put("kpi-ttft",num(p.ttft_p99_ms));put("kpi-tpot",num(p.tpot_ms,2));
  put("kpi-hit",p.hit_rates?ratio(p.hit_rates.reduce((a,b)=>a+b,0)):"—");
  put("kpi-layers",["L1","L2","L3"].map((k,i)=>k+" "+ratio(p.hit_rates?.[i])).join(" · "));
  put("kpi-cv",ratio(m.cv));
  put("kpi-errors",["errors_5xx","rejected_429","l3_breaker_skips"].map(k=>num(m.prometheus[k],0)).join(" / "));
  const c=m.comparison;
  put("baseline-label",c.id?(c.matches_site?"Direct 客户端 → 网关采样 · 现场参考":"基线与当前拓扑不匹配"):"等待 Direct 基线");
  $("baseline-label").title=c.id || "";
  for(const [id,v,max] of [["ttft",c.ttft_p99_reduction_pct,30],["tpot",c.tpot_reduction_pct,20]]){
    put("live-"+id,pct(v));$("bar-"+id).value=Number.isFinite(v)?Math.min(max,Math.max(0,v)):0;
  }
  $("live-badge").className="badge"+(c.excellent_30_20?" good":"");
  put("live-badge",c.excellent_30_20?"30/20 卓越达标":c.id?"采样对照":"待对照");
  graph("flow",m.history,[line("RPS",colors[0],p=>p.rps),line("在途",colors[1],p=>p.in_flight)]);
  graph("ttft",m.history,[line("P50",colors[0],p=>p.ttft_p50_ms),line("P95",colors[1],p=>p.ttft_p95_ms),line("P99",colors[2],p=>p.ttft_p99_ms)]);
  graph("cache",m.history,["L1","L2","L3"].map((n,i)=>line(n,colors[i],p=>p.hit_rates?.[i])),{fixed:1,stack:true});
  const ids=[...new Set(m.history.flatMap(p=>Object.keys(p.nodes)))].sort();
  graph("replicas",m.history,ids.flatMap((id,i)=>[
    line(id+" 在途",colors[i%4],p=>p.nodes[id]?.inflight),line(id+" KV",colors[i%4],p=>p.nodes[id]?.kv,true)
  ]),{right:true});
  $("replicas").replaceChildren(...(m.replicas.length?m.replicas.map(v=>replica(v,m.configured_limit)):[node("div","等待 /debug/instances","empty")]));
  window.CockpitV2?.monitor(m.v2);
}
function replica(r,limit){
  const card=node("article",undefined,"panel replica"), head=node("div",undefined,"panel-head"), dt=node("div",undefined,"progress-caption"), dl=node("dl"), bar=node("progress");
  const s=r.signals, kv=s.backend_kv_cache_usage_valid?(s.backend_kv_cache_usage || 0):null;
  head.append(node("h3",r.id),badge(r.healthy?"健康":"不可用",r.healthy?"good":"bad"));
  dt.append(node("span","KV 水位"),node("strong",ratio(kv)));
  bar.max=1;bar.value=kv || 0;bar.setAttribute("aria-label",r.id+" KV 使用率");
  for(const [k,v] of [["熔断状态",r.breaker || "—"],["在途 / 上限",s.inflight+" / "+(r.slots ?? limit ?? "—")+(r.slots==null && limit!=null?" (YAML)":"")],
    ["前缀命中率",ratio(s.backend_prefix_cache_hit_rate_valid?(s.backend_prefix_cache_hit_rate || 0):null)],
    ["EWMA TTFT",s.samples>0?num(s.ewma_ttft_ms)+" ms":"—"],["EWMA TPOT",s.ewma_tpot_valid?num(s.ewma_tpot_ms,2)+" ms/tok":"—"]]){
    dl.append(node("dt",k),node("dd",v));
  }
  card.append(head,dt,bar,dl);
  window.CockpitV2?.replica(card,r.soft_pd);
  return card;
}
function updatePair(){
  const f=$("pair-form").elements;
  $("trace-path").hidden=f.workload.value!=="local";
  f.trace_path.required=f.workload.value==="local";
  $("trace-timing").hidden=f.workload.value==="generated"||f.mode.value!=="open";
  if($("trace-timing").hidden)f.use_trace_timing.checked=false;
  $("pair-rate").hidden=f.mode.value!=="open"||f.use_trace_timing.checked;
  $$(".repeat-option").forEach(e=>{e.hidden=f.workload.value!=="generated";});
}
$("pair-form").addEventListener("change",updatePair);
for(const kind of ["pair","knee"]){
  const form=$(kind+"-form");
  form.addEventListener("submit",e=>{
    e.preventDefault();
    action(e.submitter,async()=>{
      const data={kind};
      for(const f of form.querySelectorAll("input[name],select[name]")){
        if(f.name==="levels")data.levels=f.value.split(/[,，\s]+/).filter(Boolean).map(Number);
        else if(f.type==="checkbox")data[f.name]=f.checked;
        else data[f.name]=f.type==="number"?Number(f.value):f.value;
      }
      renderJob(await json("/api/benchmark","POST",data));toast("压测任务已启动");
    });
  });
}
$("bench-stop").addEventListener("click",e=>action(e.currentTarget,async()=>renderJob(await json("/api/benchmark/stop","POST"))));
function setJobButtons(j){
  const busy=j && ["running","stopping"].includes(j.status);
  $$(".start-bench").forEach(b=>{b.disabled=Boolean(busy);});
  $("bench-stop").disabled=!busy || j.status==="stopping";
}
function renderJob(j){
  if(!j)return;
  recentJob=j;
  setJobButtons(j);
  put("bench-phase",j.phase || states[j.status] || j.status);
  put("bench-counts",j.id?states[j.status]+" · 派发 "+j.offered+" · 完成 "+j.completed+" · 在途 "+j.in_flight+" · 欠发 "+j.client_dropped:"尚无运行");
  const ms=Date.now()-Date.parse(j.phase_started);
  $("bench-progress").value=j.phase_seconds?Math.max(0,Math.min(100,ms/10/j.phase_seconds)):j.result?100:0;
  if(tab==="bench")graph("bench",j.series || [],[
    line("RPS",colors[0],p=>p.rps),line("在途",colors[1],p=>p.in_flight),
    line("TTFT P99 (ms)",colors[2],p=>p.ttft_p99_ms),line("TPOT (ms/tok)",colors[3],p=>p.mean_tpot_ms)
  ]);
  $("bench-results").hidden=!j.result;
  if(j.result && renderedRun!==j.result.id){
    renderedRun=j.result.id;renderResult(j.result);
    if(tab==="history")loadHistory().catch(e=>put("history-status",e.message));
  }
}
function runLinks(id){
  const div=node("div",undefined,"table-actions");
  for(const [file,label] of [["report.md","Markdown 战报"],["evidence.zip","下载证据 ZIP"]]){
    const a=node("a",label);a.href="/api/runs/"+encodeURIComponent(id)+"/"+file;div.append(a);
  }
  return div;
}
function renderResult(r){
  const children=[];
  put("bench-result-state",r.error || r.id);
  $("apply-knee").hidden=!r.recommended_concurrency;
  if(r.comparison){
    const c=r.comparison, flags=node("div",undefined,"result-flags");
    flags.append(
      badge("TTFT P99 "+pct(c.ttft_p99_reduction_pct),c.ttft_p99_reduction_pct>=30?"good":""),
      badge("同回源 TPOT "+pct(c.tpot_reduction_pct),c.tpot_reduction_pct>=20?"good":""),
      badge(c.same_inputs?"同输入已核对":"输入集合有差异",c.same_inputs?"good":"warn"),
      badge(c.isolation_confirmed?"复位已确认":"复位待确认",c.isolation_confirmed?"good":"warn"),
      badge(c.excellent_30_20?"30/20 卓越达标":c.eligible?"30/20 未达标":"30/20 证据不足",c.excellent_30_20?"good":"warn"),
      badge("纯回源配对 "+c.paired_origin_samples)
    );
    children.push(flags);
  }
  if(r.knee_reason)children.push(node("p",(r.recommended_concurrency?"建议并发 "+r.recommended_concurrency+" · ":"")+r.knee_reason,"dim"));
  if(r.options.kind==="knee" && r.arms?.length){
    const canvas=node("canvas"), key=node("div",undefined,"legend");
    canvas.id="chart-knee";canvas.setAttribute("aria-label","并发拐点曲线");key.id="legend-knee";
    children.push(key,canvas);
  }
  children.push(table(["阶段","成功 / 发压","RPS","TTFT P99 (ms)","TPOT (ms/tok)","D12 剔除","回答核验 / 错答","排空"],
    (r.arms || []).map(m=>tr([m.name,m.success+" / "+m.offered,num(m.rps),num(m.ttft_ms.p99),num(m.tpot_ms_per_token.mean,2),
      (m.offered-m.tpot_ms_per_token.n)+" / "+m.offered,m.expected_checked+" / "+m.wrong_answers,m.drain_timed_out?"超时":num(m.drain_seconds,2)+" s"]))));
  children.push(runLinks(r.id));
  $("bench-result-body").replaceChildren(...children);
  redrawKnee();
}
function redrawKnee(){
  const canvas=$("chart-knee");
  if(!canvas || !canvas.clientWidth)return;
  const r=recentJob.result, m=r.arms, w=canvas.clientWidth, h=150, c=canvas.getContext("2d");
  canvas.width=w;canvas.height=h;
  const spec=[line("RPS",colors[0],p=>p.rps),line("TTFT P99 (ms)",colors[1],p=>p.ttft_ms.p99),line("TPOT (ms/tok)",colors[2],p=>p.tpot_ms_per_token.mean)];
  legend("knee",spec);
  const l=30,right=w-29,b=h-22,t=17;
  const x=i=>m.length===1?(right+l)/2:l+i*(right-l)/(m.length-1);
  c.strokeStyle="#294052";c.fillStyle="#a1b6c8";c.font="11px Consolas";c.textAlign="center";
  for(let i=0;i<=4;i++){const yy=t+(b-t)*i/4;c.beginPath();c.moveTo(l,yy);c.lineTo(right,yy);c.stroke();}
  m.forEach((p,i)=>{
    if(p.concurrency===r.recommended_concurrency){
      c.save();c.setLineDash([4,4]);c.strokeStyle=colors[0];c.beginPath();c.moveTo(x(i),t);c.lineTo(x(i),b);c.stroke();c.restore();
    }
    c.fillText("C="+p.concurrency,x(i),h-5);
  });
  for(const s of spec){
    const max=axisMax(m.map(s.get));let previous;
    c.strokeStyle=s.color;c.fillStyle=s.color;c.lineWidth=1.7;
    m.forEach((p,i)=>{
      const v=s.get(p);
      if(!Number.isFinite(v)){previous=null;return;}
      const xx=x(i),yy=b-(b-t)*v/max;
      if(previous){c.beginPath();c.moveTo(...previous);c.lineTo(xx,yy);c.stroke();}
      c.beginPath();c.arc(xx,yy,3,0,Math.PI*2);c.fill();c.fillText(num(v),Math.max(25,Math.min(w-24,xx)),Math.max(10,yy-6));
      previous=[xx,yy];
    });
  }
}
window.addEventListener("resize",redrawKnee);

async function loadHistory(){
  const data=await json("/api/runs");
  history=data.runs;put("history-status",history.length+" 次归档运行");
  if(!history.length){const row=tr(["暂无归档"]);row.firstChild.colSpan=4;$("history-rows").replaceChildren(row);}
  else $("history-rows").replaceChildren(...history.map(r=>{
    const id=node("div"), actions=runLinks(r.id);
    id.append(node("span",r.id,"mono"),node("small",dateTime.format(new Date(r.started))));
    if(r.id===data.baseline_id)actions.append(badge("当前 Direct 基线","good"));
    else if(r.status==="done" && r.options.kind==="pair" && r.arms?.length===2 && r.arms[0].ttft_ms.n){
      const b=node("button","设为基线");
      b.addEventListener("click",()=>action(b,async()=>{await json("/api/baseline","PUT",{id:r.id});await loadHistory();toast("Direct 基线已保存");}));
      actions.append(b);
    }
    return tr([id,r.options.kind==="knee"?"拐点快扫":"双臂 · "+(r.options.mode==="open"?"开环":"闭环"),
      badge(states[r.status]||r.status,r.status==="done"?"good":r.status==="failed"?"bad":"warn"),actions]);
  }));
  for(const [i,id] of ["compare-a","compare-b"].entries()){
    const sel=$(id),old=sel.value;
    sel.replaceChildren(new Option("选择运行",""),...history.map(r=>new Option(r.id,r.id)));
    sel.value=history.some(r=>r.id===old)?old:history[i]?.id || "";
  }
  compareHistory();
}
function compareHistory(){
  const [a,b]=["compare-a","compare-b"].map(k=>history.find(r=>r.id===$(k).value));
  const target=$("history-comparison");
  if(!a || !b){target.replaceChildren(node("div","选择两次归档运行","empty"));return;}
  const names=[...new Set([...(a.arms || []),...(b.arms || [])].map(m=>m.name))];
  const rows=[tr(["状态",states[a.status],states[b.status]]),
    tr(["TTFT P99 降幅",pct(a.comparison?.ttft_p99_reduction_pct),pct(b.comparison?.ttft_p99_reduction_pct)]),
    tr(["同回源 TPOT 降幅",pct(a.comparison?.tpot_reduction_pct),pct(b.comparison?.tpot_reduction_pct)])];
  for (const n of names)for (const [k,get] of [
    ["成功 / 发压",m=>m?m.success+" / "+m.offered:"—"],["RPS",m=>num(m?.rps)],["TTFT P99 (ms)",m=>num(m?.ttft_ms.p99)],
    ["TPOT 平均 (ms/tok)",m=>num(m?.tpot_ms_per_token.mean,2)],["D12 有效样本",m=>num(m?.tpot_ms_per_token.n,0)]
  ])rows.push(tr([n+" · "+k,get(a.arms?.find(m=>m.name===n)),get(b.arms?.find(m=>m.name===n))]));
  target.replaceChildren(table(["指标",a.id,b.id],rows));
}
$("compare-a").addEventListener("change",compareHistory);
$("compare-b").addEventListener("change",compareHistory);
$("refresh-history").addEventListener("click",e=>action(e.currentTarget,loadHistory));

function chatEvent(event,data,panel){
  if(event==="start"){
    const card=node("article",undefined,"panel"),list=$("chat-results");
    card.append(node("h2",data.label),node("small",data.prompt),node("div","等待响应","chat-answer"),node("div",undefined,"chat-meta"));
    list.prepend(card);while(list.children.length>12)list.lastChild.remove();
    return card;
  }
  if(!panel)return panel;
  if(event==="text")panel.querySelector(".chat-answer").textContent=data;
  if(event==="headers" || event==="result"){
    const s=data.sample || {...data.headers,http_status:data.http_status};
    const kv=[["HTTP",s.http_status],["X-Cache-Status",s.cache_status],["缓存层",s.cache_layer],["回源节点",s.backend_id],
      ["缓存结局",s.cache_outcome],["路由策略",s.route_strategy],["Request ID",s.request_id],
      ["首字",Number.isFinite(s.ttft_ms)?num(s.ttft_ms)+" ms":null],["TPOT",Number.isFinite(s.tpot_ms)?num(s.tpot_ms,2)+" ms/tok":null],
      ["语义耗时",s.semantic_query_ms===undefined?null:s.semantic_query_ms+" ms"]];
    if(event==="result")kv.push(["SSE",s.ok?"完整":s.tpot_reason],["语义判定",data.semantic_reason],
      ["答案核验",data.answer_correct===null?"无已核验结果":data.answer_correct?"通过":"不通过"],
      ["负例是否回源",data.negative_returned_to_origin===null?null:data.negative_returned_to_origin?"已回源":"未回源"]);
    panel.querySelector(".chat-meta").replaceChildren(...kv.map(([k,v])=>node("span",k+" · "+(v ?? "—"))));
  }
  return panel;
}
async function runChat(preset,prompt=""){
  if(chat)return;
  chat=new AbortController();
  $("chat-stop").disabled=false;
  $("chat-results").querySelector(".empty")?.remove();
  let panel;
  try{
    const res=await api("/api/chat","POST",{preset,prompt},chat.signal);
    const reader=res.body.getReader(), decoder=new TextDecoder();
    let buffer="";
    for(;;){
      const {value,done}=await reader.read();buffer+=decoder.decode(value,{stream:!done});
      for(let i=buffer.indexOf("\n\n");i>=0;i=buffer.indexOf("\n\n")){
        const match=/^event: ([^\n]+)\ndata: (.*)$/s.exec(buffer.slice(0,i));buffer=buffer.slice(i+2);
        if(match)panel=chatEvent(match[1],JSON.parse(match[2]),panel);
      }
      if(done)break;
    }
  }catch(e){if(e.name==="AbortError")toast("对话已停止");else throw e;}
  finally{chat=undefined;$("chat-stop").disabled=true;}
}
$$("[data-preset]").forEach(b=>b.addEventListener("click",()=>action(b,()=>runChat(b.dataset.preset))));
$("chat-form").addEventListener("submit",e=>{e.preventDefault();action(e.submitter,()=>runChat("custom",$("chat-form").elements.prompt.value));});
$("chat-stop").addEventListener("click",()=>chat?.abort());

$("auth-open").addEventListener("click",()=>$("auth-dialog").showModal());
$("auth-form").addEventListener("submit",e=>{
  if(e.submitter?.value==="save"){token=$("auth-input").value;toast("管理令牌已用于当前页面");}
  $("auth-input").value="";
});
$("auth-dialog").addEventListener("close",()=>{$("auth-input").value="";});
$("fullscreen").addEventListener("click",()=>{
  const p=document.fullscreenElement?document.exitFullscreen():document.documentElement.requestFullscreen();
  p.catch(()=>toast("当前浏览器未开启全屏权限",true));
});
window.addEventListener("hashchange",()=>{selectTab(location.hash.slice(1));if(tab==="bench")redrawKnee();});
document.addEventListener("visibilitychange",managePoll);
const tick=()=>put("clock",clock.format(new Date())+" CST");
setInterval(tick,1000);tick();
const updates=new EventSource("/api/events");
updates.onopen=()=>lamp("connection-lamp","good","connection-text","已连接");
updates.onerror=()=>lamp("connection-lamp","bad","connection-text","重连中");
updates.addEventListener("state",e=>{const state=JSON.parse(e.data);renderProcess(state.process);renderJob(state.benchmark);window.CockpitV2?.state(state.v2);});
updates.addEventListener("logs",e=>{
  const view=$("gateway-logs");
  view.textContent=JSON.parse(e.data).map(line=>clock.format(new Date(line.time))+" ["+line.stream+"] "+line.text).join("\n");
  if($("log-follow").checked)view.scrollTop=view.scrollHeight;
});
json("/api/settings").then(renderSettings).catch(e=>toast(e.message,true));
selectTab(location.hash.slice(1));
updatePair();
