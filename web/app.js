/* MQTT over QUIC × Edge AIoT Real-Time Dashboard Frontend (Zero-CDN, HiDPI Canvas) */

(function () {
  "use strict";

  const state = {
    latest: null,
    activeBarTab: "channels", // "channels" | "handshakes"
    eventFilter: "all",
    webcamStream: null,
    webcamTimer: null,
    netemDebounce: null,
    ws: null,
  };

  // DOM helpers
  const $ = (id) => document.getElementById(id);

  function fmtTime(epochSec) {
    const d = new Date(epochSec * 1000);
    return d.toTimeString().slice(0, 8);
  }

  async function postJson(url, body) {
    const res = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    });
    return res.json();
  }

  // ---------------- WebSocket Live Stream ----------------
  function connectWebSocket() {
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const ws = new WebSocket(`${proto}//${location.host}/ws/telemetry`);
    state.ws = ws;

    ws.onmessage = (evt) => {
      try {
        const snap = JSON.parse(evt.data);
        state.latest = snap;
        renderAll(snap);
      } catch (e) {
        console.error("Failed to parse telemetry snapshot", e);
      }
    };

    ws.onclose = () => {
      setTimeout(connectWebSocket, 1500);
    };
  }

  // ---------------- Render KPIs & Status ----------------
  function renderAll(snap) {
    renderHeader(snap);
    renderControlsSync(snap.profile);
    renderKpis(snap);
    renderVision(snap);
    renderEvents(snap.events || []);
    renderHistoryTable(snap.handshakes || [], snap.migrations || []);
    drawLatencyChart(snap.timeline || {}, snap.profile || {});
    drawComparisonChart(snap);

    const fStats = $("footer-stats");
    if (fStats) {
      fStats.textContent =
        `Uptime: ${snap.uptime_s}s | QUIC Sent/Recv: ${snap.summary.quic.total_sent}/${snap.summary.quic.total_recv} | ` +
        `TCP Sent/Recv: ${snap.summary.tcp.total_sent}/${snap.summary.tcp.total_recv}`;
    }
  }

  function renderHeader(snap) {
    const q = snap.conn.quic;
    const t = snap.conn.tcp;

    const qChip = $("status-quic-chip");
    qChip.className = `status-chip quic ${q.connected ? "online" : "offline"}`;
    $("meta-quic-addr").textContent = q.connected ? `${q.peer_addr} (CID ${q.cid})` : "連線中...";

    const tChip = $("status-tcp-chip");
    tChip.className = `status-chip tcp ${t.connected ? "online" : "offline"}`;
    $("meta-tcp-addr").textContent = t.connected ? t.peer_addr : "重連中 (RST)...";
  }

  let userDraggingSlider = false;
  function renderControlsSync(profile) {
    if (!profile || userDraggingSlider) return;
    $("slider-rtt").value = Math.round(profile.base_rtt_ms);
    $("val-rtt").textContent = `${Math.round(profile.base_rtt_ms)} ms`;
    $("slider-jitter").value = Math.round(profile.jitter_ms);
    $("val-jitter").textContent = `±${Math.round(profile.jitter_ms)} ms`;
    const lossPct = Math.round(profile.loss_rate * 100);
    $("slider-loss").value = lossPct;
    $("val-loss").textContent = `${(profile.loss_rate * 100).toFixed(1)} %`;
    $("toggle-multistream").checked = !!profile.quic_multistream;
    $("toggle-burst").checked = !!profile.burst_mode;

    document.querySelectorAll(".preset-btn[data-preset]").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.preset === profile.preset_name);
    });
  }

  function renderKpis(snap) {
    const qSum = snap.summary.quic;
    const tSum = snap.summary.tcp;
    const qConn = snap.conn.quic;
    const tConn = snap.conn.tcp;

    // 1. P95 Control/Alert Latency
    $("kpi-quic-p95").textContent = qSum.ctrl_p95_ms ? qSum.ctrl_p95_ms.toFixed(1) : "--";
    $("kpi-tcp-p95").textContent = tSum.ctrl_p95_ms ? tSum.ctrl_p95_ms.toFixed(1) : "--";
    if (qSum.ctrl_p95_ms > 0 && tSum.ctrl_p95_ms > 0) {
      const diffPct = ((tSum.ctrl_p95_ms - qSum.ctrl_p95_ms) / tSum.ctrl_p95_ms) * 100;
      $("kpi-p95-delta").textContent =
        diffPct >= 0
          ? `QUIC P95 延遲降低 ${diffPct.toFixed(1)}%（交付率 QUIC ${qSum.delivery_pct}% vs TCP ${tSum.delivery_pct}%）`
          : `基準穩定期（交付率 QUIC ${qSum.delivery_pct}% vs TCP ${tSum.delivery_pct}%）`;
    }

    // 2. HoL Blocking (Alert average latency)
    const qAlert = qSum.channels.alert.avg_ms;
    const tAlert = tSum.channels.alert.avg_ms;
    $("kpi-quic-alert").textContent = qAlert ? qAlert.toFixed(1) : "--";
    $("kpi-tcp-alert").textContent = tAlert ? tAlert.toFixed(1) : "--";
    $("kpi-hol-note").textContent =
      `TCP HoL 阻塞次數：${tConn.hol_stalls} ｜ QUIC 丟包獨立重傳 UDP：${qConn.udp_dropped}`;

    // 3. Handshake latency
    $("kpi-quic-hs").textContent = qConn.last_handshake_ms ? qConn.last_handshake_ms.toFixed(1) : "--";
    $("kpi-tcp-hs").textContent = tConn.last_handshake_ms ? tConn.last_handshake_ms.toFixed(1) : "--";
    $("kpi-quic-hs-tag").textContent = qConn.last_mode === "quic_0rtt" ? "QUIC 0-RTT" : "QUIC 1-RTT";
    if (qConn.last_handshake_ms > 0 && tConn.last_handshake_ms > 0) {
      const speedup = ((tConn.last_handshake_ms - qConn.last_handshake_ms) / tConn.last_handshake_ms) * 100;
      $("kpi-hs-note").textContent =
        `QUIC (${qConn.last_mode === "quic_0rtt" ? "0-RTT Early Data" : "1-RTT"}) 較 TCP+TLS 快 ${Math.max(0, speedup).toFixed(1)}%`;
    }

    // 4. Connection Migration
    $("kpi-quic-mig").textContent = String(qConn.migrations || 0);
    $("kpi-tcp-drop").textContent = String(tConn.disconnects || 0);
    const shortCid = (qConn.cid || "--").slice(0, 8);
    $("kpi-cid-note").textContent = `CID ${shortCid} · ${qConn.peer_addr}`;
  }

  function renderVision(snap) {
    const ai = snap.ai || {};
    const statusEl = $("ai-zone-status");
    const zone = ai.zone_status || "SAFE";
    statusEl.textContent = zone;
    statusEl.className = `ai-badge ${zone === "SAFE" ? "safe" : "alert"}`;

    $("ai-persons").textContent = `${ai.persons ?? 0} 位`;
    $("ai-env").textContent = `${ai.env_temp_c ?? "--"} °C / ${ai.env_humidity_pct ?? "--"} %`;
    $("ai-fps").textContent = `${(ai.fps ?? 0).toFixed(1)} FPS`;

    const frames = snap.frames || {};
    const qf = frames.quic || {};
    const tf = frames.tcp || {};

    if (qf.b64) {
      $("img-frame-quic").src = `data:image/jpeg;base64,${qf.b64}`;
      $("meta-frame-quic").textContent =
        `Frame #${qf.seq} | Stream #${qf.stream_id ?? "-"} | E2E ${qf.e2e_ms} ms`;
    }
    if (tf.b64) {
      $("img-frame-tcp").src = `data:image/jpeg;base64,${tf.b64}`;
      $("meta-frame-tcp").textContent =
        `Frame #${tf.seq} | Single Stream | E2E ${tf.e2e_ms} ms`;
    }

    const signedDelta = (qf.seq || 0) - (tf.seq || 0);
    const absDelta = Math.abs(signedDelta);
    const tcpDisconnected = !snap.conn.tcp.connected;
    const lagOverlay = $("tcp-lag-badge");
    const deltaEl = $("ai-frame-delta");

    if (tcpDisconnected) {
      deltaEl.textContent = `TCP 斷線重建中 (落後 ${Math.max(0, signedDelta)} 幀)`;
      lagOverlay.textContent = "TCP 4-Tuple 斷裂重建中 — QUIC 畫面無縫串流中";
      lagOverlay.classList.remove("hidden");
    } else if (signedDelta >= 2 || (tf.e2e_ms || 0) - (qf.e2e_ms || 0) > 120) {
      deltaEl.textContent = `TCP 落後 QUIC Δ ${Math.max(0, signedDelta)} 幀 (+${Math.max(0, (tf.e2e_ms || 0) - (qf.e2e_ms || 0)).toFixed(0)}ms)`;
      lagOverlay.textContent = `TCP 單流 HoL 阻塞延遲 (+${Math.max(0, (tf.e2e_ms || 0) - (qf.e2e_ms || 0)).toFixed(0)} ms)`;
      lagOverlay.classList.remove("hidden");
    } else if (signedDelta <= -2) {
      deltaEl.textContent = `QUIC 重傳同步中 (Δ ${absDelta} 幀)`;
      lagOverlay.classList.add("hidden");
    } else {
      deltaEl.textContent = `同步 (Δ ${absDelta} 幀)`;
      lagOverlay.classList.add("hidden");
    }
  }

  function renderEvents(events) {
    const logEl = $("event-log");
    const filtered = events.filter((e) => state.eventFilter === "all" || e.transport === state.eventFilter);
    const recent = filtered.slice(-30).reverse();

    const html = recent
      .map(
        (e) =>
          `<div class="ev-row ${e.level}">` +
          `<span class="ev-time">${fmtTime(e.ts)}</span>` +
          `<span class="ev-proto ${e.transport}">${e.transport}</span>` +
          `<span class="ev-code">${e.code}</span>` +
          `<span class="ev-detail">${escapeHtml(e.detail)}</span>` +
          `</div>`
      )
      .join("");
    logEl.innerHTML = html || '<div class="empty-cell">等待協議事件...</div>';
  }

  function renderHistoryTable(handshakes, migrations) {
    const rows = [];
    for (const m of migrations) {
      rows.push({
        ts: m.ts,
        transport: m.transport,
        kind: m.session_preserved ? "連線遷移 (Migration)" : "斷線重連 (RST)",
        ms: m.disruption_ms,
        detail: m.session_preserved
          ? `${m.old_addr} → ${m.new_addr} (0ms 中斷)`
          : `4-Tuple 斷裂，重新建連至 ${m.new_addr}`,
      });
    }
    for (const h of handshakes) {
      const labelMap = {
        quic_0rtt: "QUIC 0-RTT 握手",
        quic_1rtt: "QUIC 1-RTT 握手",
        tcp_tls: "TCP+TLS 1.3 握手",
      };
      rows.push({
        ts: h.ts,
        transport: h.transport,
        kind: labelMap[h.mode] || h.mode,
        ms: h.handshake_ms,
        detail: `RTT=${h.rtt_setting_ms}ms, Loss=${(h.loss_setting * 100).toFixed(0)}%${
          h.early_data_accepted ? " [Early Data OK]" : ""
        }`,
      });
    }
    rows.sort((a, b) => b.ts - a.ts);

    const tbody = $("history-tbody");
    if (!rows.length) {
      tbody.innerHTML =
        '<tr><td colspan="5" class="empty-cell">尚無切網或重連測試紀錄，請點擊上方控制鈕執行實測</td></tr>';
      return;
    }

    tbody.innerHTML = rows
      .slice(0, 14)
      .map(
        (r) =>
          `<tr>` +
          `<td class="mono">${fmtTime(r.ts)}</td>` +
          `<td><span class="proto-tag ${r.transport}">${r.transport.toUpperCase()}</span></td>` +
          `<td>${r.kind}</td>` +
          `<td class="mono"><strong>${r.ms.toFixed(1)} ms</strong></td>` +
          `<td>${escapeHtml(r.detail)}</td>` +
          `</tr>`
      )
      .join("");
  }

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;");
  }

  // ---------------- HiDPI Canvas Chart 1: Real-Time E2E Latency ----------------
  function prepareCanvas(canvas) {
    const rect = canvas.getBoundingClientRect();
    const dpr = Math.max(1, window.devicePixelRatio || 1);
    const w = Math.max(200, Math.floor(rect.width));
    const h = Math.max(160, Math.floor(rect.height));
    if (canvas.width !== Math.floor(w * dpr) || canvas.height !== Math.floor(h * dpr)) {
      canvas.width = Math.floor(w * dpr);
      canvas.height = Math.floor(h * dpr);
    }
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return { ctx, w, h };
  }

  function drawLatencyChart(timeline, profile) {
    const canvas = $("chart-latency");
    if (!canvas) return;
    const { ctx, w, h } = prepareCanvas(canvas);
    ctx.clearRect(0, 0, w, h);

    const pad = { top: 18, right: 34, bottom: 28, left: 48 };
    const plotW = w - pad.left - pad.right;
    const plotH = h - pad.top - pad.bottom;

    const qPts = timeline.quic || [];
    const tPts = timeline.tcp || [];
    const markers = timeline.markers || [];
    const allPts = qPts.concat(tPts);

    if (allPts.length < 2) {
      ctx.fillStyle = "#64748b";
      ctx.font = "12px Inter, sans-serif";
      ctx.fillText("收集即時封包延遲數據中...", pad.left + 12, pad.top + 30);
      return;
    }

    const maxTs = Math.max(...allPts.map((p) => p.ts));
    const minTs = Math.min(maxTs - 22, Math.min(...allPts.map((p) => p.ts)));
    const spanTs = Math.max(5, maxTs - minTs);

    const rawMaxY = Math.max(
      60,
      (profile.base_rtt_ms || 20) * 1.6,
      ...allPts.map((p) => p.e2e_ms)
    );
    const maxY = Math.ceil((rawMaxY * 1.15) / 20) * 20;

    const xOf = (ts) => pad.left + ((ts - minTs) / spanTs) * plotW;
    const yOf = (ms) => pad.top + plotH - (Math.min(ms, maxY) / maxY) * plotH;

    // Subtle horizontal guide lines
    ctx.strokeStyle = "#e2e8f0";
    ctx.lineWidth = 1;
    ctx.font = "11px JetBrains Mono, monospace";
    ctx.fillStyle = "#64748b";
    ctx.textAlign = "right";
    for (let i = 0; i <= 4; i++) {
      const val = (maxY / 4) * i;
      const y = yOf(val);
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(w - pad.right, y);
      ctx.stroke();
      ctx.fillText(`${Math.round(val)}`, pad.left - 8, y + 4);
    }

    // Event vertical markers (Handover / NetEm change)
    ctx.textAlign = "left";
    for (const mk of markers) {
      if (mk.ts < minTs || mk.ts > maxTs) continue;
      const mx = xOf(mk.ts);
      ctx.save();
      ctx.strokeStyle = mk.kind === "handover" ? "rgba(220, 38, 38, 0.7)" : "rgba(37, 99, 235, 0.45)";
      ctx.setLineDash([4, 3]);
      ctx.lineWidth = 1.25;
      ctx.beginPath();
      ctx.moveTo(mx, pad.top);
      ctx.lineTo(mx, pad.top + plotH);
      ctx.stroke();
      ctx.restore();

      ctx.fillStyle = mk.kind === "handover" ? "#dc2626" : "#2563eb";
      ctx.font = "10.5px Inter, sans-serif";
      ctx.fillText(mk.label, Math.min(mx + 4, w - 105), pad.top + 11);
    }

    // Draw series helper
    function drawLine(pts, strokeColor, fillColor) {
      const visible = pts.filter((p) => p.ts >= minTs);
      if (visible.length < 2) return;

      ctx.beginPath();
      visible.forEach((p, idx) => {
        const x = xOf(p.ts);
        const y = yOf(p.e2e_ms);
        if (idx === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.strokeStyle = strokeColor;
      ctx.lineWidth = 2.2;
      ctx.lineJoin = "round";
      ctx.stroke();

      // Soft area fill
      ctx.lineTo(xOf(visible[visible.length - 1].ts), pad.top + plotH);
      ctx.lineTo(xOf(visible[0].ts), pad.top + plotH);
      ctx.closePath();
      ctx.fillStyle = fillColor;
      ctx.fill();
    }

    drawLine(tPts, "#d97706", "rgba(217, 119, 6, 0.08)");
    drawLine(qPts, "#0d9488", "rgba(13, 148, 136, 0.11)");

    // X-axis time ticks
    ctx.fillStyle = "#64748b";
    ctx.font = "10.5px JetBrains Mono, monospace";
    ctx.textAlign = "center";
    for (let i = 0; i <= 4; i++) {
      const t = minTs + (spanTs / 4) * i;
      ctx.fillText(fmtTime(t), xOf(t), h - 8);
    }

    // Y-axis unit label
    ctx.textAlign = "left";
    ctx.fillStyle = "#475569";
    ctx.fillText("ms", 8, 14);
  }

  // ---------------- HiDPI Canvas Chart 2: HoL Channels / Handshake Bar Comparison ----------------
  function drawComparisonChart(snap) {
    const canvas = $("chart-comparison");
    if (!canvas) return;
    const { ctx, w, h } = prepareCanvas(canvas);
    ctx.clearRect(0, 0, w, h);

    const pad = { top: 24, right: 16, bottom: 38, left: 46 };
    const plotW = w - pad.left - pad.right;
    const plotH = h - pad.top - pad.bottom;

    if (state.activeBarTab === "channels") {
      const qCh = snap.summary.quic.channels;
      const tCh = snap.summary.tcp.channels;
      const groups = [
        { label: "告警 Alert", q: qCh.alert.p95_ms || 0, t: tCh.alert.p95_ms || 0 },
        { label: "遙測 Telemetry", q: qCh.telemetry.p95_ms || 0, t: tCh.telemetry.p95_ms || 0 },
        { label: "影像 Frame", q: qCh.frame.p95_ms || 0, t: tCh.frame.p95_ms || 0 },
      ];
      const maxVal = Math.max(50, ...groups.flatMap((g) => [g.q, g.t])) * 1.2;
      drawAxes(ctx, w, h, pad, maxVal);

      const groupW = plotW / groups.length;
      const barW = Math.min(34, groupW * 0.28);

      groups.forEach((g, idx) => {
        const cx = pad.left + groupW * idx + groupW / 2;
        drawBar(ctx, cx - barW - 3, barW, g.q, maxVal, pad, plotH, "#0d9488");
        drawBar(ctx, cx + 3, barW, g.t, maxVal, pad, plotH, "#d97706");

        ctx.fillStyle = "#334155";
        ctx.font = "11.5px Inter, sans-serif";
        ctx.textAlign = "center";
        ctx.fillText(g.label, cx, h - 14);
      });
    } else {
      // Handshake mode averages from real measured handshakes
      const hs = snap.handshakes || [];
      const avgOf = (mode) => {
        const arr = hs.filter((x) => x.mode === mode).map((x) => x.handshake_ms);
        return arr.length ? arr.reduce((a, b) => a + b, 0) / arr.length : 0;
      };
      const items = [
        { label: "QUIC 0-RTT", val: avgOf("quic_0rtt"), color: "#0d9488" },
        { label: "QUIC 1-RTT", val: avgOf("quic_1rtt"), color: "#0284c7" },
        { label: "TCP + TLS 1.3", val: avgOf("tcp_tls"), color: "#d97706" },
      ];
      const maxVal = Math.max(60, ...items.map((x) => x.val)) * 1.25;
      drawAxes(ctx, w, h, pad, maxVal);

      const slotW = plotW / items.length;
      const barW = Math.min(54, slotW * 0.48);
      items.forEach((it, idx) => {
        const cx = pad.left + slotW * idx + slotW / 2;
        drawBar(ctx, cx - barW / 2, barW, it.val, maxVal, pad, plotH, it.color);

        ctx.fillStyle = "#334155";
        ctx.font = "11.5px Inter, sans-serif";
        ctx.textAlign = "center";
        ctx.fillText(it.label, cx, h - 14);
      });
    }
  }

  function drawAxes(ctx, w, h, pad, maxVal) {
    const plotH = h - pad.top - pad.bottom;
    ctx.strokeStyle = "#e2e8f0";
    ctx.lineWidth = 1;
    ctx.font = "10.5px JetBrains Mono, monospace";
    ctx.fillStyle = "#64748b";
    ctx.textAlign = "right";
    for (let i = 0; i <= 4; i++) {
      const v = (maxVal / 4) * i;
      const y = pad.top + plotH - (v / maxVal) * plotH;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(w - pad.right, y);
      ctx.stroke();
      ctx.fillText(`${Math.round(v)}`, pad.left - 8, y + 4);
    }
    ctx.textAlign = "left";
    ctx.fillText("ms", 8, 16);
  }

  function drawBar(ctx, x, width, val, maxVal, pad, plotH, color) {
    const barH = val > 0 ? Math.max(3, (val / maxVal) * plotH) : 0;
    const y = pad.top + plotH - barH;
    ctx.fillStyle = color;
    ctx.beginPath();
    ctx.roundRect ? ctx.roundRect(x, y, width, barH, [4, 4, 0, 0]) : ctx.rect(x, y, width, barH);
    ctx.fill();

    ctx.fillStyle = "#0f172a";
    ctx.font = "11px JetBrains Mono, monospace";
    ctx.textAlign = "center";
    ctx.fillText(val > 0 ? `${val.toFixed(0)}` : "--", x + width / 2, y - 5);
  }

  // ---------------- Interactive Controls ----------------
  function sendSliderUpdate() {
    clearTimeout(state.netemDebounce);
    state.netemDebounce = setTimeout(() => {
      postJson("/api/netem", {
        base_rtt_ms: Number($("slider-rtt").value),
        jitter_ms: Number($("slider-jitter").value),
        loss_rate: Number($("slider-loss").value) / 100.0,
        burst_mode: $("toggle-burst").checked,
        quic_multistream: $("toggle-multistream").checked,
      });
    }, 120);
  }

  function bindControls() {
    // Presets
    document.querySelectorAll(".preset-btn[data-preset]").forEach((btn) => {
      btn.addEventListener("click", () => {
        postJson("/api/netem", { preset_name: btn.dataset.preset });
      });
    });

    // Sliders
    ["slider-rtt", "slider-jitter", "slider-loss"].forEach((id) => {
      const el = $(id);
      el.addEventListener("pointerdown", () => (userDraggingSlider = true));
      el.addEventListener("pointerup", () => (userDraggingSlider = false));
      el.addEventListener("input", () => {
        $("val-rtt").textContent = `${$("slider-rtt").value} ms`;
        $("val-jitter").textContent = `±${$("slider-jitter").value} ms`;
        $("val-loss").textContent = `${Number($("slider-loss").value).toFixed(1)} %`;
        sendSliderUpdate();
      });
      el.addEventListener("change", () => {
        userDraggingSlider = false;
        sendSliderUpdate();
      });
    });

    $("toggle-multistream").addEventListener("change", sendSliderUpdate);
    $("toggle-burst").addEventListener("change", sendSliderUpdate);

    // Handover trigger
    $("btn-handover").addEventListener("click", async () => {
      const btn = $("btn-handover");
      btn.disabled = true;
      try {
        await postJson("/api/actions/handover");
      } finally {
        setTimeout(() => (btn.disabled = false), 800);
      }
    });

    // 0-RTT vs TCP+TLS Handshake Benchmark
    $("btn-reconnect-bench").addEventListener("click", async () => {
      const btn = $("btn-reconnect-bench");
      btn.disabled = true;
      try {
        await postJson("/api/actions/reconnect-bench");
        // Automatically switch comparison chart tab to Handshakes so the user sees the result!
        setBarTab("handshakes");
      } finally {
        btn.disabled = false;
      }
    });

    // Reset
    $("btn-reset").addEventListener("click", () => postJson("/api/actions/reset"));

    // Anomaly trigger
    $("btn-trigger-anomaly").addEventListener("click", () => postJson("/api/actions/trigger-anomaly"));

    // Comparison chart tabs
    document.querySelectorAll(".tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => setBarTab(btn.dataset.tab));
    });

    // Event log filters
    document.querySelectorAll(".filter-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.eventFilter = btn.dataset.filter;
        document.querySelectorAll(".filter-btn").forEach((b) => b.classList.toggle("active", b === btn));
        if (state.latest) renderEvents(state.latest.events || []);
      });
    });

    // Video Source Switching
    $("src-synthetic").addEventListener("click", async () => {
      stopBrowserWebcam();
      await postJson("/api/actions/source", { mode: "synthetic" });
      $("src-synthetic").classList.add("active");
      $("src-browser").classList.remove("active");
    });

    $("src-browser").addEventListener("click", async () => {
      await startBrowserWebcam();
    });
  }

  function setBarTab(tab) {
    state.activeBarTab = tab;
    document.querySelectorAll(".tab-btn").forEach((b) => b.classList.toggle("active", b.dataset.tab === tab));
    if (tab === "channels") {
      $("bar-chart-title").textContent = "分通道 P95 延遲對比 (HoL 隔離效果)";
      $("bar-chart-desc").textContent = "比較高頻重載影像對緊急告警通道之干擾程度";
    } else {
      $("bar-chart-title").textContent = "握手與重連建連耗時對比 (ms)";
      $("bar-chart-desc").textContent = "QUIC 0-RTT Early Data vs. QUIC 1-RTT vs. TCP+TLS 1.3";
    }
    if (state.latest) drawComparisonChart(state.latest);
  }

  // ---------------- Browser Webcam Streaming to Backend OpenCV ----------------
  async function startBrowserWebcam() {
    if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
      alert("此瀏覽器環境不支援攝影機存取，將繼續使用內建智慧廠區模擬鏡頭。");
      return;
    }
    try {
      const stream = await navigator.mediaDevices.getUserMedia({ video: { width: 480, height: 270 }, audio: false });
      state.webcamStream = stream;
      const video = $("browser-webcam-video");
      const canvas = $("browser-webcam-canvas");
      const ctx = canvas.getContext("2d");
      video.srcObject = stream;
      await video.play();

      await postJson("/api/actions/source", { mode: "browser" });
      $("src-browser").classList.add("active");
      $("src-synthetic").classList.remove("active");

      clearInterval(state.webcamTimer);
      state.webcamTimer = setInterval(() => {
        if (!state.webcamStream) return;
        ctx.drawImage(video, 0, 0, canvas.width, canvas.height);
        canvas.toBlob(
          (blob) => {
            if (!blob) return;
            const fd = new FormData();
            fd.append("file", blob, "frame.jpg");
            fetch("/api/edge/browser-frame", { method: "POST", body: fd }).catch(() => {});
          },
          "image/jpeg",
          0.72
        );
      }, 280);
    } catch (err) {
      alert("無法開啟筆電攝影機（未授權或無攝影機裝置），將維持模擬鏡頭。");
    }
  }

  function stopBrowserWebcam() {
    clearInterval(state.webcamTimer);
    state.webcamTimer = null;
    if (state.webcamStream) {
      state.webcamStream.getTracks().forEach((t) => t.stop());
      state.webcamStream = null;
    }
  }

  // ---------------- Bootstrap ----------------
  window.addEventListener("DOMContentLoaded", () => {
    bindControls();
    connectWebSocket();
  });

  window.addEventListener("resize", () => {
    if (state.latest) {
      drawLatencyChart(state.latest.timeline || {}, state.latest.profile || {});
      drawComparisonChart(state.latest);
    }
  });
})();
