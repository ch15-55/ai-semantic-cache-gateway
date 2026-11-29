"use strict";

window.CockpitV2 = (() => {
  const pd = {prefill_isolated:"隔离长预填充", decode_protected:"保护解码", prefix_exempt:"前缀豁免", fallback:"回退"};
  const tools = {allowed_readonly:"允许只读", denied_write:"拒绝写入", denied_all:"拒绝全部", denied_invalid:"拒绝无效"};
  const events = {stored:"BlockStored", removed:"BlockRemoved", cleared:"AllBlocksCleared"};
  const tiers = ["gold", "silver", "best-effort"];
  const tuneNames = ["全链路探测与 KV 读取", "首副本快速拐点扫描", "生成并校验 PPU32K 配置", "当前网关 20 秒烟测"];
  const actNames = ["毫秒级精确命中", "语义复用与零误命中护栏", "多轮前缀与 KV 实时同步", "软 PD 防干扰与工具策略", "SLO 护航与故障自愈"];
  const stateLabel = {idle:"待启动", running:"运行中", done:"已完成", failed:"失败", canceled:"已取消", verified:"已验证", observed:"已观测", warning:"待核验"};
  const tone = {done:"good", verified:"good", running:"warn", warning:"warn", failed:"bad", canceled:"warn"};
  const live = {autotune:{state:"idle"}, theater:{state:"idle"}};
  const history = {};
  const pending = new Set();
  let stamp;

  const integer = v => num(v ?? 0, 0);
  const ms = v => Number.isFinite(v) ? num(v) + " ms" : "—";
  const compactMs = v => Number.isFinite(v) ? num(v) : "—";
  const seconds = v => Number.isFinite(v) ? num(v / 1000) + " s" : "—";
  const flags = v => badge(stateLabel[v] || v, tone[v] || "");
  const empty = text => node("p", text, "v2-muted");
  function pair(k, v) {
    const el = node("div", undefined, "v2-pair");
    el.append(node("span", k), node("strong", v));
    return el;
  }
  function counts(container, values, labels, share = false) {
    const total = Object.keys(labels).reduce((n, k) => n + (values?.[k] ?? 0), 0);
    for (const [k, label] of Object.entries(labels)) {
      const value = values?.[k] ?? 0;
      const text = integer(value) + (share ? " · " + pct(total ? value * 100 / total : 0) : "");
      container.append(pair(label, text));
    }
  }
  function monitor(data) {
    const v = data || {};
    const kv = v.kv_events || {};
    const online = kv.connected > 0;
    $("kv-lamp").className = "lamp" + (online ? " good" : kv.observed ? " warn" : "");
    const kvStatus = kv.observed ? integer(kv.connected) + "/" + integer(kv.instances?.length) + " 同步在线" : "未启用 / 未观测";
    const kc = $("engine-kv");
    kc.replaceChildren(pair("确认驻留块", integer(kv.confirmed_blocks)), empty(kvStatus));
    counts(kc, kv.events, events);
    const pc = $("engine-pd");
    pc.replaceChildren(empty(v.soft_pd_decisions ? "按路由决策累计" : "未启用 / 未观测"));
    counts(pc, v.soft_pd_decisions, pd, true);
    const sc = $("engine-slo");
    sc.replaceChildren();
    for (const tier of tiers) {
      const value = v.slo?.[tier];
      const p = node("progress");
      p.max = 1;
      p.value = value?.goodput_ratio ?? 0;
      p.setAttribute("aria-label", tier + " Goodput");
      const wrap = node("div", undefined, "slo-tier");
      wrap.append(pair(tier, value?.goodput_ratio == null ? "未观测" : ratio(value.goodput_ratio)), p,
        empty("快丢 " + integer(value?.outcomes?.shed)));
      sc.append(wrap);
    }
    const tc = $("engine-tool");
    const l3 = v.l3 || {};
    const mode = !l3.observed || !l3.enabled ? "未启用 / 未观测" : l3.shadow ? "Shadow" : "Enforce";
    tc.replaceChildren(pair("混合 L3", mode));
    if (l3.enabled) tc.append(empty("语义命中 " + integer(l3.semantic_hits) + " · 熔断跳过 " + integer(l3.breaker_skips)));
    counts(tc, v.tool_policy, tools);
  }
  function replica(card, pdState) {
    const label = node("div", undefined, "v2-replica");
    label.append(badge(pdState?.role || "Soft-PD 未启用", pdState ? "pd-role" : ""));
    if (pdState) label.append(node("span", "预填充 " + integer(pdState.prefill_inflight_tokens) +
      " tok · 解码 " + integer(pdState.active_decode), "v2-muted"));
    card.append(label);
  }

  const current = kind => history[kind] || live[kind];
  function setControls() {
    const busy = pending.size > 0 || Object.values(live).some(v => v.state === "running");
    $("autotune-start").disabled = busy;
    $("theater-start").disabled = busy;
    $("autotune-cancel").disabled = live.autotune.state !== "running" || pending.has("autotune");
    $("theater-cancel").disabled = live.theater.state !== "running" || pending.has("theater");
    $("autotune-apply").disabled = busy || !!history.autotune || !live.autotune.recommendation ||
      live.autotune.state !== "done" || !!live.autotune.applied;
    $$("[data-theater-act]").forEach(button => {button.disabled = busy;});
  }
  async function change(kind, suffix, payload) {
    pending.add(kind);
    setControls();
    try {
      const result = await json("/api/" + kind + suffix, "POST", payload);
      if (suffix === "" && result.id) {
        history[kind] = undefined;
        $(kind + "-history").value = "";
        if (live[kind].id !== result.id) live[kind] = {id:result.id, state:"running", steps:[]};
      }
      if (result.applied) {
        live[kind] = result;
        configLoaded = false;
        toast("已应用受管配置，网关已重启");
      }
      render(kind);
    } catch (e) {
      toast(e.message, true);
    } finally {
      pending.delete(kind);
      setControls();
    }
  }
  async function loadHistory(kind) {
    const picker = $(kind + "-history");
    try {
      const ids = await json("/api/" + kind + "/history");
      const selected = picker.value;
      picker.replaceChildren(node("option", "当前运行"));
      picker.firstChild.value = "";
      for (const id of ids) {
        const item = node("option", id);
        item.value = id;
        picker.append(item);
      }
      picker.value = ids.includes(selected) ? selected : "";
    } catch (e) {
      toast(e.message, true);
    }
  }
  async function selectHistory(kind, id) {
    try {
      const value = id ? await json("/api/" + kind + "/history/" + encodeURIComponent(id)) : undefined;
      if ($(kind + "-history").value !== id) return;
      history[kind] = value;
      render(kind);
    } catch (e) {
      toast(e.message, true);
    }
  }
  function v2Status(kind, v) {
    const id = kind + "-state";
    $(id).className = "badge " + (tone[v.state] || "");
    put(id, [stateLabel[v.state], v.applied ? "已应用" : "", v.elapsed_ms ? seconds(v.elapsed_ms) : "", v.error].filter(Boolean).join(" · "));
  }
  function duration(step) {
    const el = node("small", step?.elapsed_ms ? seconds(step.elapsed_ms) : "—");
    if (step?.state === "running" && step.started_at) el.dataset.v2Started = step.started_at;
    return el;
  }
  function renderTune(v) {
    if (v.guidance) put("autotune-guidance", v.guidance);
    const steps = tuneNames.map((title, i) => {
      const step = v.steps?.find(s => s.number === i + 1);
      const item = node("li", undefined, "tune-step");
      item.dataset.state = step?.state || "idle";
      const header = node("div", undefined, "v2-step-head");
      header.append(node("span", String(i + 1), "tune-number"), flags(step?.state || "idle"), duration(step));
      item.append(header, node("h3", title));
      if (step?.note) item.append(empty(step.note));
      return item;
    });
    $("autotune-steps").replaceChildren(...steps);
    const results = $("autotune-results");
    const p = v.recommendation;
    const smoke = v.steps?.find(s => s.number === 4)?.evidence;
    const scan = v.steps?.find(s => s.number === 2)?.evidence;
    results.hidden = !p && !smoke && !scan;
    results.replaceChildren();
    if (scan?.seconds_per_level) {
      const row = node("div", undefined, "v2-summary");
      row.append(pair("单档秒数 / 排空秒数", scan.seconds_per_level + " / " + scan.drain_seconds),
        pair("并发保守系数", scan.capacity_percent + "%"));
      results.append(row);
    }
    if (p) {
      const mode = {degraded_exact:"降级为精确缓存", disabled:"未启用", enforce:"Enforce", shadow:"Shadow"};
      const summary = node("div", undefined, "v2-summary");
      for (const [name, value] of [
        ["已探测副本", integer(p.origins)], ["上下文上限", integer(p.max_context) + " tokens"],
        ["单副本 KV 预算", integer(p.kv_capacity_tokens) + " tokens"], ["扫描拐点 / 推荐并发", p.knee_concurrency + " / " + p.max_concurrency_per_instance],
        ["L2 / L3", p.l2 + " / " + (mode[p.l3] || p.l3)], ["配置校验退出码", integer(p.check_config_exit_code)]
      ]) summary.append(pair(name, value));
      results.append(summary, empty(p.config + " · " + v.id));
    }
    if (smoke) {
      const row = node("div", undefined, "v2-summary smoke");
      row.append(pair("HTTP 200 成功率", ratio(smoke.http_200_rate) + " · " + smoke.http_200 + "/" + smoke.requests.length),
        pair("端到端 P95", ms(smoke.latency_ms.p95)), pair("异常", integer(smoke.anomalies)));
      results.append(row);
    }
  }

  function renderRequest(r, compact) {
    const row = node("div", undefined, "theater-request");
    const cache = [r.cache_status, r.cache_layer].filter(Boolean).join(" ");
    const status = cache ? r.http_status + " · " + cache : r.http_status ? "HTTP " + r.http_status : "连接失败";
    const main = node("div", undefined, "theater-request-title");
    main.append(node("span", r.label), badge(status, r.ok ? r.cache_status === "HIT" ? "good" : "" : "bad"));
    const view = node("div", [r.backend_id, ms(r.elapsed_ms),
      r.ttft_ms != null ? "TTFT " + compactMs(r.ttft_ms) + " ms" : ""].filter(Boolean).join(" · "), "theater-timing");
    row.title = [r.request_id, r.cache_outcome, r.route_strategy].filter(Boolean).join(" · ");
    row.append(main, view);
    if (r.answer && !compact) row.append(node("p", r.answer, "theater-answer"));
    return row;
  }
  function renderActEvidence(card, e, act) {
    const items = node("div", undefined, "theater-requests");
    const visible = act === 5 ? e.requests?.filter((r, i) => i < 4 || (r.label === "恢复后路由" && r.backend_id === e.failover?.node)).slice(0, 5) : e.requests;
    for (const request of visible || []) items.append(renderRequest(request, act >= 4));
    card.append(items);
    if (e.kv_before?.observed) {
      const states = [e.kv_before, ...e.kv_rounds];
      card.append(pair("KV 确认块", states.map(k => integer(k.confirmed_blocks)).join(" → ")));
      card.append(pair("BlockStored 累计", states.map(k => integer(k.events?.stored)).join(" → ")));
    }
    if (e.soft_pd_delta) {
      const metrics = node("div", undefined, "theater-metrics");
      counts(metrics, e.soft_pd_delta, pd);
      card.append(metrics);
    }
    if (e.tool_policy_delta) {
      const metrics = node("div", undefined, "theater-metrics");
      counts(metrics, e.tool_policy_delta, tools);
      card.append(metrics);
    }
    if (e.failover?.node) {
      card.append(pair(e.failover.node, [e.failover.down?.breaker, e.failover.recovered?.breaker].filter(Boolean).join(" → ") || "未观测"));
    }
    if (e.slo) {
      const slo = node("div", undefined, "theater-metrics");
      for (const tier of tiers) {
        const t = e.slo[tier];
        slo.append(pair(tier, ratio(t?.goodput_ratio) + " · 快丢 " + integer(t?.outcomes?.shed)));
      }
      card.append(slo);
    }
  }
  function renderTheater(v) {
    $("theater-acts").replaceChildren(...actNames.map((title, i) => {
      const step = v.steps?.find(s => s.number === i + 1);
      const card = node("article", undefined, "panel theater-card");
      card.dataset.act = String(i + 1);
      const tag = node("small", "第 " + (i + 1) + " 幕", "act-index");
      const durationLabel = duration(step);
      durationLabel.classList.add("act-time");
      const button = node("button", "运行此幕", "quiet play-act");
      button.type = "button";
      button.dataset.theaterAct = String(i + 1);
      button.addEventListener("click", () => change("theater", "", {act:i + 1}));
      const head = node("div", undefined, "act-head");
      head.append(tag, flags(step?.state || "idle"), durationLabel);
      card.append(head, node("h2", title));
      if (step?.note) card.append(node("p", step.note, "act-conclusion"));
      if (step?.evidence) renderActEvidence(card, step.evidence, i + 1);
      card.append(button);
      return card;
    }));
  }
  function render(kind) {
    const v = current(kind);
    v2Status(kind, v);
    if (kind === "autotune") renderTune(v);
    else renderTheater(v);
    setControls();
  }
  function state(next) {
    if (!next) return;
    const refresh = JSON.stringify(next);
    if (refresh === stamp) return;
    stamp = refresh;
    for (const kind of Object.keys(live)) {
      const last = live[kind];
      if (!next[kind]) continue;
      live[kind] = next[kind];
      if (!history[kind]) render(kind);
      if (live[kind].state !== "running" && (last.id !== live[kind].id || last.state !== live[kind].state)) loadHistory(kind);
    }
    setControls();
  }
  function select(tab) {
    if (tab === "preflight") loadHistory("autotune");
    if (tab === "theater") loadHistory("theater");
  }
  $("autotune-form").addEventListener("submit", e => {
    e.preventDefault();
    const form = e.currentTarget.elements;
    const levels = form.levels.value.trim().split(/[\s,，]+/).map(Number);
    if (levels.some(n => !Number.isInteger(n) || n <= 0)) {
      toast("请输入用空格或逗号分隔的并发档", true);
      return;
    }
    change("autotune", "", {levels, seconds_per_level:Number(form.seconds.value)});
  });
  $("autotune-apply").addEventListener("click", () => {
    const id = live.autotune.id;
    if (id) change("autotune", "/" + encodeURIComponent(id) + "/apply");
  });
  $("theater-start").addEventListener("click", () => change("theater", "", {act:0}));
  for (const kind of Object.keys(live)) {
    $(kind + "-cancel").addEventListener("click", () => change(kind, "/cancel"));
    $(kind + "-history").addEventListener("change", e => selectHistory(kind, e.currentTarget.value));
    render(kind);
  }
  setInterval(() => {
    document.querySelectorAll("[data-v2-started]").forEach(e => {
      e.textContent = seconds(Math.max(0, Date.now() - Date.parse(e.dataset.v2Started)));
    });
  }, 400);
  select(location.hash.slice(1));
  return {monitor, replica, select, state};
})();
