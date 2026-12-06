/* Eviction-policy drill panel for the original migration-demo page.
 *
 * Each browser page tracks its own job id; the server serializes runs on the
 * shared isolated drill Redis and gives every job its own cap + clean seed.
 * Polling renders the step-by-step timeline, eviction ledger, OOM rejects and
 * the access-heat snapshot as events arrive.
 */
(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);

  const UNIT_FACTOR = { bytes: 1, kib: 1024, mib: 1024 * 1024 };
  const POLICY_LABEL = {
    "allkeys-lru": "allkeys-lru（所有键均可淘汰）",
    "volatile-lru": "volatile-lru（仅带 TTL 键可淘汰）",
  };
  const STATUS_LABEL = {
    queued: "排队中", running: "运行中", completed: "已完成",
    incomplete: "未完成（断连）", error: "已拒绝/出错",
  };

  let catalog = null;
  let currentJobId = null;
  let pollHandle = null;
  let running = false;
  let lastParams = null;

  const esc = (v) =>
    String(v ?? "").replace(/[&<>"']/g, (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

  const kibText = (bytes) => {
    const k = Number(bytes || 0) / 1024;
    return (k >= 1024 ? (k / 1024).toFixed(2) + " MiB" : k.toFixed(1) + " KiB");
  };

  async function getJSON(url) {
    const res = await fetch(url, { headers: { Accept: "application/json" } });
    return res.json();
  }

  async function postJSON(url, body) {
    const res = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/json" },
      body: JSON.stringify(body || {}),
    });
    return { status: res.status, data: await res.json().catch(() => ({})) };
  }

  // ------------------------------------------------------------------ catalog
  function renderCatalog() {
    const sel = $("ev-hot");
    sel.innerHTML = "";
    for (const item of catalog.catalog) {
      const opt = document.createElement("option");
      opt.value = item.key;
      opt.textContent = `${item.key} · ${item.kind_label} · 近1h访问 ${item.profile_hits_1h} 次 · ${item.heat_label}`;
      if (item.default_hot) opt.selected = true;
      sel.appendChild(opt);
    }
    $("ev-cap-value").value = catalog.default_cap_kib;
    const info = catalog.sample_design || {};
    const lines = [
      `初始批次：${(info.seed_ttl_sessions || []).length} 个带 TTL 会话（${info.session_ttl_s}s）：${(info.seed_ttl_sessions || []).join(", ")}`,
      `初始批次：${(info.seed_no_ttl_indexes || []).length} 个无 TTL 账号会话索引：${(info.seed_no_ttl_indexes || []).join(", ")}`,
      `新增写入：${(info.new_ttl_sessions || []).length} 条新 TTL 会话 + ${(info.new_no_ttl_indexes || []).length} 条新无 TTL 账号索引`,
      `访问顺序：${info.access_steps || ""}`,
      `写入顺序：${info.write_steps || ""}`,
      info.note || "",
    ].filter(Boolean);
    $("ev-script-info").innerHTML = lines.map((l) => `<li>${esc(l)}</li>`).join("");
  }

  async function loadCatalog() {
    try {
      catalog = await getJSON("/api/eviction/catalog");
      renderCatalog();
    } catch (e) {
      $("ev-banner").innerHTML = bannerHTML("error", "无法加载演练样例目录：" + esc(e));
    }
    loadRecommend();
    loadHealth();
  }

  async function loadRecommend() {
    try {
      const rec = await getJSON("/api/eviction/recommend");
      if (rec && rec.ok) {
        $("ev-cap-unit").value = "kib";
        $("ev-cap-value").value = rec.recommended_cap_kib;
        const btn = document.querySelector('.ev-presets button[data-kib="1080"]');
        if (btn) btn.classList.add("preset-rec");
      }
    } catch {
      /* static default remains usable */
    }
  }

  async function loadHealth() {
    const pill = $("ev-health-pill");
    try {
      const h = await getJSON("/api/eviction/health");
      if (h.ok) {
        pill.className = "pill ev-health ok";
        pill.textContent = `演练 Redis 在线 · ${h.redis_version} · ${h.host}:${h.port}${h.busy ? " · 有任务运行" : ""}`;
      } else {
        pill.className = "pill ev-health bad";
        pill.textContent = "演练 Redis 不可达";
      }
    } catch {
      pill.className = "pill ev-health bad";
      pill.textContent = "演练 Redis 状态未知";
    }
  }

  // --------------------------------------------------------------------- form
  function readCapBytes() {
    const value = Number($("ev-cap-value").value);
    const unit = $("ev-cap-unit").value;
    if (!Number.isFinite(value) || value <= 0) throw new Error("请填写大于 0 的内存上限");
    const bytes = Math.round(value * (UNIT_FACTOR[unit] || 1));
    if (bytes > 16 * 1024 * 1024 * 1024) throw new Error("内存上限最大 16 GiB");
    return bytes;
  }

  function setRunningUI(on) {
    running = on;
    $("ev-run").disabled = on;
    $("ev-run").textContent = on ? "试跑进行中…" : "开始两轮试跑";
    $("ev-hot").disabled = on;
    $("ev-cap-value").disabled = on;
    $("ev-cap-unit").disabled = on;
    $("ev-delay").disabled = on;
    document.querySelectorAll(".ev-presets button").forEach((b) => (b.disabled = on));
  }

  function bannerHTML(kind, html) {
    return `<div class="ev-banner ev-banner-${kind}"><div>${html}</div></div>`;
  }

  function actionButtons(params) {
    const p = params || lastParams;
    if (!p) return "";
    return `<div class="ev-banner-actions">
      <button type="button" class="primary ev-rerun-btn">从干净样例重跑（同上限/同样例）</button>
    </div>`;
  }

  async function startRun(params) {
    if (running) return;
    const body = {
      cap_bytes: params.capBytes,
      hot_key: params.hotKey,
      step_delay_ms: params.delayMs,
    };
    lastParams = params;
    $("ev-banner").innerHTML = "";
    $("ev-results").innerHTML = "";
    $("ev-progress").className = "ev-progress";
    $("ev-progress").innerHTML = `<span class="ev-spinner"></span> 正在提交试跑任务…`;
    const r = await postJSON("/api/eviction/run", body);
    if (r.status !== 202 || !r.data.ok) {
      $("ev-progress").className = "ev-progress hidden";
      $("ev-banner").innerHTML = bannerHTML("error", "提交失败：" + esc(r.data.error || r.status));
      return;
    }
    currentJobId = r.data.job_id;
    setRunningUI(true);
    poll();
  }

  function onSubmit(event) {
    event.preventDefault();
    let capBytes;
    try {
      capBytes = readCapBytes();
    } catch (e) {
      $("ev-banner").innerHTML = bannerHTML("error", esc(e.message));
      return;
    }
    const hotKey = $("ev-hot").value;
    const delayMs = Math.max(0, Math.min(2000, Number($("ev-delay").value) || 60));
    startRun({ capBytes, hotKey, delayMs });
  }

  // -------------------------------------------------------------------- poll
  function poll() {
    clearTimeout(pollHandle);
    pollHandle = setTimeout(async () => {
      if (!currentJobId) return;
      let snap;
      try {
        snap = await getJSON(`/api/eviction/jobs/${currentJobId}`);
      } catch {
        pollHandle = setTimeout(poll, 1000);
        return;
      }
      renderJob(snap);
      if (["completed", "incomplete", "error"].includes(snap.status)) {
        setRunningUI(false);
        loadHealth();
        return;
      }
      poll();
    }, 450);
  }

  // ------------------------------------------------------------------ render
  function renderJob(snap) {
    renderBanner(snap);
    renderProgress(snap);
    renderResults(snap);
  }

  function renderBanner(snap) {
    const box = $("ev-banner");
    if (snap.status === "error" && snap.error_code === "CAP_TOO_SMALL") {
      const sug = snap.preflight && snap.preflight.suggested_cap_bytes;
      box.innerHTML = `<div class="ev-banner ev-banner-warn">
        <div><b>上限装不下初始数据：</b>${esc(snap.error)}</div>
        <div class="ev-banner-actions">
          ${sug ? `<button type="button" class="primary ev-use-suggested" data-cap="${sug}">采用建议上限 ${kibText(sug)} 并重跑</button>` : ""}
          <button type="button" class="ghost ev-rerun-btn">调整后手动重跑</button>
        </div>
      </div>`;
      const btn = box.querySelector(".ev-use-suggested");
      if (btn) {
        btn.addEventListener("click", () => {
          const p = lastParams || {
            capBytes: Number($("ev-cap-value").value) * (UNIT_FACTOR[$("ev-cap-unit").value] || 1),
            hotKey: $("ev-hot").value, delayMs: Number($("ev-delay").value) || 60,
          };
          startRun({ ...p, capBytes: Number(btn.dataset.cap) });
        });
      }
      box.querySelector(".ev-rerun-btn").addEventListener("click", () => box.innerHTML = "");
      return;
    }
    if (snap.status === "error" && snap.error_code === "DRILL_REDIS_UNREACHABLE") {
      box.innerHTML = `<div class="ev-banner ev-banner-error">
        <div><b>演练 Redis 断连：</b>${esc(snap.error)}<br>请确认 <code>drill-redis</code>（本地为 127.0.0.1:6390）已恢复，再从干净样例重跑。</div>
        <div class="ev-banner-actions">
          <button type="button" class="ghost ev-health-recheck">重新检测连接</button>
          <button type="button" class="primary ev-rerun-btn">从干净样例重跑</button>
        </div>
      </div>`;
      bindRerunAndHealth(box);
      return;
    }
    if (snap.status === "incomplete") {
      const bad = snap.rounds.filter((r) => r.status === "incomplete")
        .map((r) => `${r.policy}（${esc(r.error || "连接中断")}）`);
      box.innerHTML = `<div class="ev-banner ev-banner-error">
        <div><b>演练 Redis 断连，以下轮次未完成：</b>${bad.join("；")}。
          已完成的轮次结果保留在下方；恢复演练 Redis 后可从干净样例重跑（每次提交都会 FLUSHALL 并重新播种）。</div>
        <div class="ev-banner-actions">
          <button type="button" class="ghost ev-health-recheck">重新检测连接</button>
          <button type="button" class="primary ev-rerun-btn">从干净样例重跑</button>
        </div>
      </div>`;
      bindRerunAndHealth(box);
      return;
    }
    if (snap.status === "completed") {
      box.innerHTML = `<div class="ev-banner ev-banner-ok"><div><b>两轮试跑完成。</b>任务 ${esc(snap.job_id)} · 演练 Redis ${esc(snap.params.redis)} · 上限 ${kibText(snap.params.cap_bytes)} · 热样例 ${esc(snap.params.hot_key)}</div></div>`;
    } else {
      box.innerHTML = "";
    }
  }

  function bindRerunAndHealth(scope) {
    const rerun = scope.querySelector(".ev-rerun-btn");
    if (rerun) rerun.addEventListener("click", () => {
      const p = lastParams || {
        capBytes: readCapBytesSafe(),
        hotKey: $("ev-hot").value,
        delayMs: Number($("ev-delay").value) || 60,
      };
      startRun(p);
    });
    const recheck = scope.querySelector(".ev-health-recheck");
    if (recheck) recheck.addEventListener("click", async () => {
      await loadHealth();
      const h = await getJSON("/api/eviction/health");
      if (h.ok && lastParams) startRun(lastParams);
    });
  }

  function readCapBytesSafe() {
    try { return readCapBytes(); } catch { return catalog ? catalog.default_cap_bytes : 1080 * 1024; }
  }

  function renderProgress(snap) {
    const box = $("ev-progress");
    if (snap.status === "completed" || snap.status === "error") {
      box.className = "ev-progress hidden";
      box.innerHTML = "";
      return;
    }
    box.className = "ev-progress";
    const cur = snap.current || {};
    let phase = "";
    if (snap.status === "queued" || (!cur.round && cur.phase === "prepare")) {
      phase = snap.status === "queued"
        ? "排队中：另一个页面/任务正在使用共享的演练 Redis；服务端串行执行，本页仍使用自己的上限与数据。"
        : "正在连接演练 Redis、播种干净样例…";
    } else {
      const roundLabel = cur.round === "allkeys-lru" ? "第 1 轮 allkeys-lru"
        : cur.round === "volatile-lru" ? "第 2 轮 volatile-lru" : (cur.round || "");
      phase = `${roundLabel} · ${cur.label || cur.phase || ""}（${cur.index}/${cur.total || "?"} 步）`;
    }
    box.innerHTML = `<span class="ev-spinner"></span><span>${esc(phase)}</span>`;
  }

  function typeBadge(kind) {
    if (kind === "no-ttl-index") return `<span class="ev-tag ev-tag-idx">无TTL索引</span>`;
    return `<span class="ev-tag ev-tag-ttl">TTL会话</span>`;
  }

  function renderComparison(snap) {
    const rounds = snap.rounds;
    const a = rounds.find((r) => r.policy === "allkeys-lru");
    const v = rounds.find((r) => r.policy === "volatile-lru");
    const cell = (r, fn) => (r && r.status === "completed" ? fn(r) : `<span class="dim">${r ? esc(r.status) : "—"}</span>`);
    const row = (label, fa, fv) => `<tr><th>${label}</th><td>${cell(a, fa)}</td><td>${cell(v, fv)}</td></tr>`;
    const notes = (snap.comparison && snap.comparison.notes) || [];
    return `
      <div class="ev-compare-wrap">
        <h3>两轮对比（同一上限 ${kibText(snap.params.cap_bytes)}、同一批样例、同一操作顺序）</h3>
        <table class="ev-compare">
          <thead><tr><th>指标</th><th>allkeys-lru</th><th>volatile-lru</th></tr></thead>
          <tbody>
            ${row("实际淘汰键数", (r) => `<b>${r.evicted_count}</b>`, (r) => `<b>${r.evicted_count}</b>`)}
            ${row("　其中无 TTL 账号索引", (r) => `<span class="ev-num-idx">${r.no_ttl_evicted_count}</span>`, (r) => `<span class="ev-num-ok">${r.no_ttl_evicted_count}</span>`)}
            ${row("　其中带 TTL 会话", (r) => r.evicted_ttl.length, (r) => r.evicted_ttl.length)}
            ${row("OOM 被拒写入", (r) => `<span class="${r.rejected_count ? "ev-num-err" : "ev-num-ok"}">${r.rejected_count}</span>`, (r) => `<span class="${r.rejected_count ? "ev-num-err" : "ev-num-ok"}">${r.rejected_count}</span>`)}
            ${row("自然到期键", (r) => r.natural_expired.length, (r) => r.natural_expired.length)}
            ${row("轮末存活键数", (r) => r.surviving_keys.length, (r) => r.surviving_keys.length)}
            ${row("轮次耗时", (r) => `${r.duration_ms} ms`, (r) => `${r.duration_ms} ms`)}
          </tbody>
        </table>
        <ul class="ev-notes">${notes.map((n) => `<li>${esc(n)}</li>`).join("")}</ul>
      </div>`;
  }

  function renderHeatTable(r) {
    const rows = r.heat_snapshot || [];
    if (!rows.length) return `<p class="dim">无热度快照</p>`;
    return `<table class="ev-heat-table">
      <thead><tr><th>#</th><th>键</th><th>类型</th><th>最近访问步骤</th><th>OBJECT IDLETIME</th></tr></thead>
      <tbody>${rows.map((h, i) => `<tr${i === 0 ? ' class="ev-heat-top"' : ""}>
        <td>${i + 1}</td><td class="ev-key-cell">${esc(h.key)}</td><td>${typeBadge(h.kind)}</td>
        <td>${h.last_access_step ?? "—"}</td><td>${h.idletime_s === null ? "—" : h.idletime_s + " s"}</td>
      </tr>`).join("")}</tbody></table>`;
  }

  function renderLedger(r) {
    if (!r.evicted || !r.evicted.length) return `<p class="dim">本轮没有键被淘汰。</p>`;
    return `<ol class="ev-ledger">${r.evicted.map((e) => `<li>
      <span class="ev-chip ${e.kind === "no-ttl-index" ? "ev-chip-idx" : "ev-chip-ttl"}">${esc(e.key)}</span>
      ${typeBadge(e.kind)}<span class="dim">淘汰于第 ${e.at_step} 步（${esc(e.phase)}）</span>
    </li>`).join("")}</ol>`;
  }

  function renderRejects(r) {
    if (!r.rejected_writes || !r.rejected_writes.length) {
      return `<p class="dim">没有写入因内存不足被拒（淘汰为写入腾出了空间）。</p>`;
    }
    return `<ul class="ev-reject-list">${r.rejected_writes.map((w) => `<li>
      <span class="ev-reject-key">第 ${w.step} 步 · ${esc(w.key)}</span>
      <code>${esc(w.command)}</code>
      <span class="ev-err-text">${esc(w.error)}</span>
    </li>`).join("")}</ul>`;
  }

  function renderTimeline(r) {
    const rows = (r.events || []).map((e) => {
      const cls = ["ev-step", `ev-step-${e.phase || "other"}`, e.ok === false ? "ev-step-bad" : ""].join(" ");
      let body = "";
      if (e.kind === "seed") {
        body = `<span class="ev-step-title">🌱 ${esc(e.title)}</span>`;
      } else if (e.kind === "heat") {
        const top = (e.heat || []).slice(0, 3).map((h) => esc(h.key)).join("、");
        body = `<span class="ev-step-title">🔥 ${esc(e.title)}</span><div class="ev-heat-mini">最热前三：${top}</div>`;
      } else if (e.kind === "reconcile") {
        body = `<span class="ev-step-title">🧾 ${esc(e.title)}</span>`;
      } else if (e.kind === "error") {
        body = `<span class="ev-step-title ev-err-text">⚠ ${esc(e.title)}</span>`;
      } else {
        const phaseTag = e.phase === "access"
          ? `<span class="ev-phase ev-phase-access">访问</span>`
          : e.kind === "set-index"
            ? `<span class="ev-phase ev-phase-index">新增索引</span>`
            : `<span class="ev-phase ev-phase-write">新增会话</span>`;
        const reply = e.reply
          ? `<span class="ev-reply ${e.ok === false ? "ev-reply-bad" : ""}">${esc(e.reply)}</span>` : "";
        body = `${phaseTag}<span class="ev-step-title">${esc(e.title)}</span>${reply}`;
      }
      const chips = (e.evicted || []).map((k) => {
        const kind = k.startsWith("acct:") ? "ev-chip-idx" : "ev-chip-ttl";
        return `<span class="ev-chip ${kind}">淘汰 ${esc(k)}</span>`;
      }).join("");
      const rej = e.rejected
        ? `<span class="ev-chip ev-chip-oom">拒写 ${esc(e.rejected.key)}</span>` : "";
      const mem = e.used_memory ? `<span class="ev-mem">used ${kibText(e.used_memory)} / cap ${kibText(e.maxmemory)}</span>` : "";
      return `<div class="${cls}"><div class="ev-step-head"><span class="ev-seq">#${e.seq}</span>${body}</div>
        ${chips || rej ? `<div class="ev-step-flags">${chips}${rej}</div>` : ""}
        ${mem ? `<div class="ev-step-mem">${mem}</div>` : ""}</div>`;
    }).join("");
    return `<details class="ev-timeline-details" ${running ? "open" : ""}><summary>逐步时间线（${(r.events || []).length} 条事件，含每条淘汰/拒写）</summary>
      <div class="ev-timeline" id="ev-tl-${r.policy}">${rows}</div></details>`;
  }

  function renderRoundCard(r) {
    const isBad = r.status !== "completed";
    const usedPct = r.used_memory_end && r.cap_bytes ? Math.min(100, (r.used_memory_end / r.cap_bytes) * 100) : 0;
    return `<article class="ev-round ev-round-${r.policy} ev-round-status-${r.status}">
      <header class="ev-round-head">
        <div><h4>${esc(POLICY_LABEL[r.policy] || r.policy)}</h4>
          <div class="dim">第 ${r.round_no || "?"} 轮 · 上限 ${kibText(r.cap_bytes)}${r.hot_key ? " · 热样例 " + esc(r.hot_key) : ""}</div></div>
        <span class="pill ev-round-status ${r.status}">${STATUS_LABEL[r.status] || r.status}</span>
      </header>
      ${isBad ? `<div class="ev-banner ev-banner-error"><div>本轮未完成：${esc(r.error || "连接中断")}</div></div>` : ""}
      <div class="ev-stats">
        <span class="ev-stat"><b>${r.evicted_count ?? 0}</b>淘汰</span>
        <span class="ev-stat"><b class="ev-num-idx">${r.no_ttl_evicted_count ?? 0}</b>无TTL索引</span>
        <span class="ev-stat"><b>${(r.evicted_ttl || []).length}</b>TTL会话</span>
        <span class="ev-stat"><b class="${r.rejected_count ? "ev-num-err" : "ev-num-ok"}">${r.rejected_count ?? 0}</b>OOM拒写</span>
        <span class="ev-stat"><b>${(r.natural_expired || []).length}</b>自然到期</span>
        <span class="ev-stat"><b>${(r.surviving_keys || []).length}</b>轮末存活</span>
      </div>
      <div class="ev-meter" title="轮末 used_memory / maxmemory">
        <div class="ev-meter-bar" style="width:${usedPct.toFixed(1)}%"></div>
        <span class="ev-meter-label">轮末占用 ${r.used_memory_end ? kibText(r.used_memory_end) : "—"} / 上限 ${kibText(r.cap_bytes)}</span>
      </div>
      <h5>访问热度（访问阶段结束时快照，取数即刷新 LRU）</h5>
      ${renderHeatTable(r)}
      <h5>实际淘汰的键（权威顺序，附步骤）</h5>
      ${renderLedger(r)}
      <h5>因内存不足被拒的写入</h5>
      ${renderRejects(r)}
      ${renderTimeline(r)}
    </article>`;
  }

  function renderResults(snap) {
    const box = $("ev-results");
    if (!snap.rounds.length) {
      // Cap-too-small / unreachable errors are surfaced in #ev-banner; there
      // are no round results to render yet.
      box.innerHTML = snap.status === "running"
        ? `<div class="ev-waiting">首轮尚未产出结果，事件会在下方逐步出现…</div>`
        : "";
      return;
    }
    box.innerHTML = renderComparison(snap) +
      `<div class="ev-rounds">${snap.rounds.map(renderRoundCard).join("")}</div>`;
    // Auto-follow the live timelines while the job is running.
    if (running) {
      box.querySelectorAll(".ev-timeline").forEach((tl) => { tl.scrollTop = tl.scrollHeight; });
    }
  }

  // ------------------------------------------------------------------- wiring
  $("ev-form").addEventListener("submit", onSubmit);
  $("ev-health-btn").addEventListener("click", loadHealth);
  document.querySelectorAll(".ev-presets button").forEach((btn) => {
    btn.addEventListener("click", () => {
      $("ev-cap-unit").value = "kib";
      $("ev-cap-value").value = btn.dataset.kib;
    });
  });
  // Refresh the health pill periodically (e.g. operator stops drill-redis).
  setInterval(() => { if (!running) loadHealth(); }, 15000);

  loadCatalog();
})();
