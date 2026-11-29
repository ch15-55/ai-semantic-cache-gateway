"use strict";

window.CockpitV3 = (() => {
  const count = value => num(value ?? 0, 0);
  const money = value => Number.isFinite(value) ? value.toLocaleString("zh-CN", {
    minimumFractionDigits: 2, maximumFractionDigits: 6
  }) : "—";
  const layerStatus = {success: "成功", disabled: "未启用", error: "失败"};
  const breakers = {closed: "闭合", open: "断开", half_open: "半开"};
  const quotas = {ok: ["正常", "good"], warning: ["≥80% 预警", "warn"], exhausted: ["已耗尽", "bad"]};
  const piiRules = {phone: "手机号", id_card: "身份证", email: "邮箱", api_key: "API 密钥"};
  const protocols = ["/v1/chat/completions", "/v1/responses", "/v1/messages"];
  let pollTimer, pollController, budgetRevision = 0, budgetRefreshing = false;

  function labeled(tag, content, id, className) {
    const element = node(tag, content, className);
    if (id) element.id = id;
    return element;
  }

  function pairs(rows) {
    const dl = node("dl", undefined, "v3-pairs");
    for (const [name, value, id, className] of rows) {
      dl.append(node("dt", name, className), labeled("dd", value, id));
    }
    return dl;
  }

  function highlights(rows) {
    const panel = node("div", undefined, "v3-highlights");
    for (const [name, value, id] of rows) {
      const item = node("div");
      item.append(node("small", name), labeled("strong", value, id));
      panel.append(item);
    }
    return panel;
  }

  function renderCascade(c) {
    $("v3-cascade").replaceChildren(
      highlights([["Fast 直出", count(c.fast_direct), "v3-cascade-fast"], ["升级 Strong", count(c.escalated), "v3-cascade-upgrades"]]),
      pairs([
        ["Fast 升级率", ratio(c.escalation_rate), "v3-cascade-rate"],
        ["拒答 / 截断拦截", count(c.refusal_blocked) + " / " + count(c.truncated_blocked)],
        ["Fast / Strong 估算成本", money(c.estimated_fast_cost) + " / " + money(c.estimated_strong_cost)],
        ["估算节省", money(c.estimated_savings)]
      ])
    );
  }

  function renderCluster(c) {
    const entries = [["Embedding", c.l3_pools.embedding], ["Reranker", c.l3_pools.reranker]];
    const detail = node("details");
    detail.open = $("v3-pool-details")?.open ?? false;
    detail.id = "v3-pool-details";
    const list = node("ul", undefined, "v3-pool-list");
    for (const [role, pool] of entries) {
      for (const item of pool) list.append(node("li", role + " · " + item.endpoint + " · " + breakers[item.breaker]));
    }
    detail.append(node("summary", "查看节点熔断状态"), list);
    detail.hidden = !list.children.length;
    $("v3-cluster").replaceChildren(highlights([["本机持有的共享租约", count(c.inflight_leases)]]), pairs([
      ["分布式准入拒绝", count(c.rejected)],
      ["Singleflight 节省回源", count(c.singleflight_saved)],
      ...entries.map(([role, pool]) => [role, pool.length ? pool.filter(item => item.ready).length + " / " + pool.length + " 可用" : "未配置"])
    ]), detail);
  }

  function renderPD(pd, slo) {
    const pool = value => value.nodes ? value.ready + "/" + value.nodes + " 就绪 · " + count(value.inflight) + " 在途" : "无节点";
    $("v3-pd").replaceChildren(pairs([
      ["Prefill 池", pd.enabled ? pool(pd.prefill) : "未启用"],
      ["Decode 池", pd.enabled ? pool(pd.decode) : "未启用"],
      ["回退统一池", count(pd.fallbacks)]
    ]), node("p", "SLO 放行完成 / 快丢", "v3-caption"), pairs(
      [["Gold", "gold"], ["Silver", "silver"], ["Bronze", "bronze"]].map(([name, tier]) =>
        [name, count(slo[tier].allowed) + " / " + count(slo[tier].shed)])
    ));
  }

  function renderProtocols(p) {
    const endpoint = path => p.endpoints[path];
    $("v3-protocols").replaceChildren(
      node("p", "请求 / 缓存命中", "v3-caption"),
      pairs(protocols.map(path => [path, count(endpoint(path).requests) + " / " + count(endpoint(path).hits), null, "v3-path"])),
      node("p", "推理与缓存事件", "v3-caption"),
      pairs([
        ["CoT 思考轨", count(p.reasoning_tracks)],
        ["工具结果命中 / 绕过", count(p.tool_result_hits) + " / " + count(p.tool_result_bypasses)],
        ["多模态 L3 跳过", count(p.multimodal_l3_skipped)]
      ])
    );
  }

  function renderBudget(ledger) {
    const body = $("v3-budget-rows");
    if (ledger.source !== "ok" || !ledger.enabled || !Object.keys(ledger.tenants).length) {
      const row = node("tr");
      const cell = node("td", ledger.message || (ledger.enabled ? "暂无租户用量" : "预算未启用"));
      cell.colSpan = 7;
      row.append(cell);
      body.replaceChildren(row);
      put("v3-budget-date", ledger.source === "ok" ? "账本已刷新" : "账本不可用");
      return;
    }
    put("v3-budget-date", ledger.date + " · " + ledger.timezone);
    const rows = Object.entries(ledger.tenants).sort(([a], [b]) => a.localeCompare(b, "zh-CN"));
    body.replaceChildren(...rows.map(([tenant, value]) => {
      const row = node("tr", undefined, "v3-" + value.status);
      row.dataset.tenant = tenant;
      row.dataset.status = value.status;
      const label = node("th", tenant);
      label.scope = "row";
      const usd = node("td", money(value.spent_usd) + " / " + (value.daily_usd_limit ? money(value.daily_usd_limit) : "不限"), "v3-numeric");
      usd.dataset.spent = value.spent_usd;
      if (value.daily_usd_limit) {
        const bar = node("progress");
        bar.value = Math.min(1, value.usd_usage_ratio);
        bar.max = 1;
        bar.setAttribute("aria-label", tenant + " 日预算使用率 " + ratio(value.usd_usage_ratio));
        usd.append(bar);
      }
      const status = node("td");
      status.append(badge(...quotas[value.status]));
      status.title = "USD " + ratio(value.usd_usage_ratio) + " · TPM " + ratio(value.tpm_usage_ratio) + "（含预留）";
      const saved = node("td", money(value.saved_usd), "v3-numeric");
      saved.dataset.saved = value.saved_usd;
      row.append(label, usd, status, node("td", value.remaining_usd === null ? "不限" : money(value.remaining_usd), "v3-numeric"),
        saved, node("td", money(value.unbilled_usd), "v3-numeric"),
        node("td", count(value.current_tpm) + " / " + (value.tpm_limit ? count(value.tpm_limit) : "不限"), "v3-numeric"));
      return row;
    }));
  }

  function renderOverview(data, revision) {
    const time = Date.parse(data.sampled_at);
    put("v3-sample", data.sources.metrics === "ok" ? "Prometheus 已连接 · " + clock.format(time) + " CST" : "Prometheus 采样不可用");
    put("v3-generation", "配置代次 " + count(data.generation));
    renderCascade(data.cascade);
    renderCluster(data.cluster);
    renderPD(data.physical_pd, data.slo);
    renderProtocols(data.protocols);
    $("v3-pii").replaceChildren(
      highlights([["累计处理", count(data.pii.total), "v3-pii-total"]]),
      pairs(Object.entries(piiRules).map(([rule, label]) => [label, count(data.pii.rules[rule]), "v3-pii-" + rule]))
    );
    put("v3-budget-denied", "429 拒绝 · 日预算 " + count(data.budget_rejected.budget_exceeded) + " · TPM " + count(data.budget_rejected.tpm_exceeded));
    if (!budgetRefreshing && revision === budgetRevision) renderBudget(data.budget);
    const restricted = ["not_configured", "target_changed", "local_only", "transport"].includes(data.budget.source);
    put("v3-operations-status", restricted ? data.budget.message : "");
  }

  async function poll(controller) {
    const revision = budgetRevision;
    try {
      const data = await json("/api/v3/overview", "GET", undefined, controller.signal);
      if (controller === pollController) renderOverview(data, revision);
    } catch {
      if (controller === pollController) put("v3-sample", "遥测连接中断，等待下一次采样");
    } finally {
      if (controller === pollController) pollTimer = setTimeout(() => poll(controller), 5000);
    }
  }

  function managePoll() {
    clearTimeout(pollTimer);
    pollController?.abort();
    pollController = null;
    if (tab === "v3" && !document.hidden) {
      pollController = new AbortController();
      poll(pollController);
    }
  }

  const report = (element, state, title, ...content) => {
    element.hidden = false;
    element.dataset.state = state;
    element.replaceChildren(node("h4", title), ...content);
  };

  async function mutation(path, payload) {
    const response = await cockpitRequest(path, "POST", payload);
    const data = await response.json();
    if (response.status === 401 && data.error === "需要控制台管理令牌" && !$("auth-dialog").open) {
      $("auth-dialog").showModal();
    }
    return {response, data};
  }

  function errorText(data) {
    return typeof data.error === "string" ? data.error : data.error?.message || "网关操作失败";
  }

  async function submitTags(event) {
    event.preventDefault();
    const form = event.currentTarget, button = $("v3-tags-submit"), receipt = $("v3-tags-receipt");
    if (button.disabled) return;
    const tags = form.elements.tags.value.split(/[,，]/).map(value => value.trim());
    if (tags.some(value => !value)) {
      report(receipt, "bad", "请填写非空标签，多个标签用逗号隔开");
      return;
    }
    button.disabled = true;
    report(receipt, "pending", "正在执行标签失效");
    try {
      const {response, data} = await mutation("/api/v3/invalidate-tags", {tenant: form.elements.tenant.value.trim(), tags});
      if (!data.layer_outcomes) {
        report(receipt, "bad", "HTTP " + response.status + " · 失效失败", node("p", errorText(data)));
        return;
      }
      const layers = ["L1", "L2", "L3"].map(layer => [layer + " 清除", count(data[layer.toLowerCase() + "_deleted"]) +
        " · " + (layerStatus[data.layer_outcomes[layer]] || "未知")]);
      const generations = node("ul");
      for (const [layer, versions] of Object.entries(data.tag_generations || {})) {
        for (const [tag, version] of Object.entries(versions)) {
          generations.append(node("li", layer + " · " + tag + " · " + version));
        }
      }
      const content = [pairs([["耗时 / ms", num(data.duration_ms, 2)], ...layers])];
      if (generations.children.length) {
        const detail = node("details");
        detail.open = true;
        detail.append(node("summary", "标签代次"), generations);
        content.push(detail);
      }
      report(receipt, response.ok ? "good" : "bad", response.ok ? "标签失效成功" : "HTTP " + response.status + " · 部分失效", ...content);
    } catch {
      report(receipt, "bad", "失效请求连接中断，请查看网关状态");
    } finally {
      button.disabled = false;
    }
  }

  async function submitReload(event) {
    event.preventDefault();
    const feedback = $("v3-reload-feedback"), receipt = $("v3-reload-receipt");
    const buttons = [$("v3-reload-submit"), $("v3-reload-validate")];
    if (buttons[0].disabled) return;
    let patch;
    try {
      patch = JSON.parse($("v3-patch").value);
      if (!patch || typeof patch !== "object" || Array.isArray(patch)) throw new SyntaxError();
    } catch {
      report(feedback, "bad", "请填写有效的 JSON 补丁对象");
      return;
    }
    const validate = event.submitter?.value === "validate";
    buttons.forEach(button => {button.disabled = true;});
    report(feedback, "pending", validate ? "正在预校验" : "正在应用热更新");
    try {
      const {response, data} = await mutation("/api/v3/config/reload", {patch, validate_only: validate});
      const generation = response.headers.get("X-RouteCache-Config-Generation");
      if (!response.ok) {
        const rollback = generation ? "回滚 · 保持代次 " + generation : "配置未应用";
        const title = "HTTP " + response.status + " · " + (response.status === 400 ? rollback : "热更新失败");
        report(feedback, "bad", title, node("p", errorText(data)));
        return;
      }
      const details = pairs([
        ["generation", generation ?? count(data.generation), validate ? null : "v3-reload-generation"],
        ["变更节", data.changed_sections.join("、") || "无"],
        ["inflight_preserved", String(data.inflight_preserved), validate ? null : "v3-inflight-preserved"]
      ]);
      if (validate) {
        report(feedback, "good", "预校验通过 · 等待应用", details);
      } else {
        feedback.hidden = true;
        report(receipt, "good", "热更新成功", details);
        put("v3-generation", "配置代次 " + (generation ?? count(data.generation)));
      }
    } catch {
      report(feedback, "bad", "热更新响应中断，请刷新确认配置代次");
    } finally {
      buttons.forEach(button => {button.disabled = false;});
    }
  }

  $("v3-budget-refresh").addEventListener("click", async event => {
    const button = event.currentTarget;
    button.disabled = budgetRefreshing = true;
    budgetRevision++;
    try {
      renderBudget(await (await cockpitRequest("/api/v3/budget")).json());
    } catch {
      put("v3-budget-date", "刷新失败，等待下一次采样");
    } finally {
      budgetRevision++;
      button.disabled = budgetRefreshing = false;
    }
  });
  $("v3-jump").addEventListener("click", event => {
    event.preventDefault();
    $("v3-operations").scrollIntoView();
  });
  $("v3-preset-weights").addEventListener("click", () => {
    $("v3-patch").value = JSON.stringify({routing: {weights: {concurrency: 0.45}}}, null, 2);
  });
  $("v3-preset-concurrency").addEventListener("click", () => {
    $("v3-patch").value = JSON.stringify({routing: {max_concurrency_per_instance: 16}}, null, 2);
  });
  $("v3-tags-form").addEventListener("submit", submitTags);
  $("v3-reload-form").addEventListener("submit", submitReload);
  return {managePoll};
})();
window.CockpitV3.managePoll();
