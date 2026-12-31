"use strict";

/**
 * Dual-Momentum Scalper operator UI.
 * - Consumes Rust-serialized snapshots only.
 * - Invokes bounded Tauri commands only.
 * - Sends typed operator inputs to Rust; never computes strategy values or opens sockets.
 */
(() => {
  const tauri = window.__TAURI__;
  const invoke = tauri && tauri.core ? tauri.core.invoke : null;
  const currentWindow = tauri && tauri.window && tauri.window.getCurrentWindow
    ? tauri.window.getCurrentWindow()
    : null;
  const byId = (id) => document.getElementById(id);

  const state = {
    snapshot: null,
    profileDirty: false,
    profileHydrated: false,
    activeWorkspace: "market",
    lastMarketTicker: null,
    lastMarketSequence: null,
    chartFrame: null,
    windowSamples: 240,
    hover: {},
    chartGeometry: {},
    chartTipData: {},
    witnessHeat: [],
    capitalVisual: null,
    varianceVisual: null,
    marketSeries: {
      btc: [],
      kalshi: [],
      pyth: [],
      mesh: [],
      official: [],
    },
  };

  const setText = (id, value) => {
    const el = byId(id);
    if (!el) return;
    const next = value === null || value === undefined || value === "" ? "—" : String(value);
    if (el.textContent !== next) el.textContent = next;
  };

  const setDot = (id, ok) => {
    const el = byId(id);
    if (!el) return;
    el.classList.toggle("is-pass", ok === true);
    el.classList.toggle("is-fail", ok === false);
  };

  const setStatus = (id, message, kind) => {
    const el = byId(id);
    if (!el) return;
    el.textContent = message || "";
    el.classList.remove("is-ok", "is-err");
    if (kind === "ok") el.classList.add("is-ok");
    if (kind === "err") el.classList.add("is-err");
  };

  const namedFailure = (error) => {
    if (error === null || error === undefined) return "UNKNOWN_FAILURE";
    if (typeof error === "string") return error;
    if (typeof error === "object") {
      if (error.message) return String(error.message);
      try {
        return JSON.stringify(error);
      } catch (_e) {
        return String(error);
      }
    }
    return String(error);
  };

  const applyTheme = (theme) => {
    if (!theme || typeof theme !== "object") return;
    const root = document.documentElement;
    const map = {
      accent: "--accent",
      bg: "--bg",
      surface: "--surface",
      text: "--text",
      text_secondary: "--text-secondary",
      danger: "--danger",
      success: "--success",
    };
    Object.keys(map).forEach((key) => {
      if (theme[key]) root.style.setProperty(map[key], theme[key]);
    });
    if (theme.accent && typeof theme.accent === "string" && /^#[0-9A-Fa-f]{6}$/.test(theme.accent)) {
      const r = parseInt(theme.accent.slice(1, 3), 16);
      const g = parseInt(theme.accent.slice(3, 5), 16);
      const b = parseInt(theme.accent.slice(5, 7), 16);
      root.style.setProperty("--accent-dim", `rgba(${r}, ${g}, ${b}, 0.14)`);
      const picker = byId("op-accent-color");
      if (picker && document.activeElement !== picker) {
        picker.value = theme.accent;
      }
    }
  };

  const accentColor = () => {
    const value = getComputedStyle(document.documentElement)
      .getPropertyValue("--accent")
      .trim();
    return /^#[0-9A-Fa-f]{6}$/.test(value) ? value : "#8FDBFF";
  };

  const accentRgba = (alpha) => {
    const hex = accentColor();
    const r = parseInt(hex.slice(1, 3), 16);
    const g = parseInt(hex.slice(3, 5), 16);
    const b = parseInt(hex.slice(5, 7), 16);
    return `rgba(${r}, ${g}, ${b}, ${alpha})`;
  };

  const previewAccent = (hex) => {
    if (!/^#[0-9A-Fa-f]{6}$/.test(hex)) return;
    const root = document.documentElement;
    root.style.setProperty("--accent", hex);
    const r = parseInt(hex.slice(1, 3), 16);
    const g = parseInt(hex.slice(3, 5), 16);
    const b = parseInt(hex.slice(5, 7), 16);
    root.style.setProperty("--accent-dim", `rgba(${r}, ${g}, ${b}, 0.14)`);
    scheduleCharts();
  };

  const boolLabel = (value, yes, no) => (value ? yes : no);

  const setInput = (id, value) => {
    const el = byId(id);
    if (el) el.value = value === null || value === undefined ? "" : String(value);
  };

  const formatScaled = (value, digits) => {
    let raw;
    try {
      raw = BigInt(value);
    } catch (_) {
      return "";
    }
    const scale = 10n ** BigInt(digits);
    const whole = raw / scale;
    const fraction = (raw % scale).toString().padStart(digits, "0").replace(/0+$/, "");
    return fraction ? `${whole}.${fraction}` : whole.toString();
  };

  const parseScaled = (id, digits, label) => {
    const raw = ((byId(id) || {}).value || "").trim();
    const match = raw.match(new RegExp(`^(\\d+)(?:\\.(\\d{1,${digits}}))?$`));
    if (!match) {
      throw new Error(`${label} must be a positive decimal with at most ${digits} places.`);
    }
    const scale = 10n ** BigInt(digits);
    const fraction = (match[2] || "").padEnd(digits, "0");
    const value = BigInt(match[1]) * scale + BigInt(fraction || "0");
    if (value <= 0n || value > 9223372036854775807n) {
      throw new Error(`${label} must be a positive runtime integer.`);
    }
    return value.toString();
  };

  const parsePositiveU32 = (id, label) => {
    const raw = ((byId(id) || {}).value || "").trim();
    if (!/^\d+$/.test(raw)) throw new Error(`${label} must be a positive integer.`);
    const value = Number(raw);
    if (!Number.isSafeInteger(value) || value <= 0 || value > 4294967295) {
      throw new Error(`${label} must be between 1 and 4,294,967,295.`);
    }
    return value;
  };

  const parsePositiveI64 = (id, label) => {
    const raw = ((byId(id) || {}).value || "").trim();
    if (!/^\d+$/.test(raw)) throw new Error(`${label} must be a positive integer.`);
    const value = BigInt(raw);
    if (value <= 0n || value > 9223372036854775807n) {
      throw new Error(`${label} must be a positive runtime integer.`);
    }
    return value.toString();
  };

  const requiredText = (id, label) => {
    const value = ((byId(id) || {}).value || "").trim();
    if (!value) throw new Error(`${label} is required.`);
    return value;
  };

  const renderProfile = (status) => {
    if (!status || typeof status !== "object") return;
    setText("op-profile-fingerprint", status.profile_fingerprint);
    setText("op-deployed-profile-sha", status.deployed_profile_sha256);
    setText("op-runtime-template-sha", status.runtime_template_sha256);
    setText("op-config-fingerprint", status.active_config_fingerprint);
    setText("op-credential-reference", status.credential_reference);
    setText("op-profile-path", status.storage_path);
    if (status.validation_error) {
      setStatus("op-profile-status", status.validation_error, "err");
    } else if (status.configured) {
      setStatus(
        "op-profile-status",
        "Profile is validated, persisted, and bound to the active runtime fingerprint.",
        "ok"
      );
    } else {
      setStatus("op-profile-status", "No operator profile is configured.", "");
    }

    const profile = status.profile;
    if (!profile || state.profileDirty || state.profileHydrated) return;
    setInput("op-profile-name", profile.profile_name);
    setInput("op-runtime-config-path", profile.runtime_config_path);
    setInput("op-math-config-path", profile.math_config_path);
    setInput("op-mode", profile.mode);
    setInput("op-market", profile.selected_market_ticker);
    setInput("op-series", profile.selected_series_ticker);
    setInput("op-market-end", profile.market_end_epoch_ms);
    setInput("op-final-window", formatScaled(profile.final_averaging_window_ns, 9));
    setInput("op-target", formatScaled(profile.target_micros, 6));
    setInput("op-observation-count", profile.final_observation_count);
    setInput("op-settlement-comparison", profile.settlement_comparison);
    setInput("op-capital", formatScaled(profile.capital_allocation_micros, 6));
    setInput(
      "op-order-funds-max",
      formatScaled(
        profile.preferred_full_scale_funds_micros ??
          profile.maximum_fee_inclusive_order_funds_micros,
        6
      )
    );
    setInput("op-max-loss", formatScaled(profile.maximum_loss_micros, 6));
    setInput("op-max-drawdown", formatScaled(profile.maximum_drawdown_micros, 6));
    setInput("op-order-min", formatScaled(profile.minimum_order_count_micros, 6));
    setInput("op-order-max", formatScaled(profile.maximum_order_count_micros, 6));
    setInput("op-order-increment", formatScaled(profile.order_increment_count_micros, 6));
    setInput("op-max-yes", formatScaled(profile.maximum_yes_count_micros, 6));
    setInput("op-max-no", formatScaled(profile.maximum_no_count_micros, 6));
    setInput("op-max-aggregate", formatScaled(profile.maximum_aggregate_count_micros, 6));
    setInput("op-max-holding", formatScaled(profile.maximum_holding_ns, 9));
    setInput("op-preclose", formatScaled(profile.force_reduce_before_close_ns, 9));
    setInput("op-write-rate", profile.write_tokens_per_second);
    setInput("op-write-burst", profile.burst_tokens);
    setInput("op-cancel-reserve", profile.cancel_reserve_tokens);
    const maker = byId("op-maker-enabled");
    const taker = byId("op-taker-enabled");
    if (maker) maker.checked = profile.maker_enabled === true;
    if (taker) taker.checked = profile.taker_enabled === true;
    state.profileHydrated = true;
  };

  const collectProfile = () => ({
    schema_version: "dms-operator-profile-v2",
    profile_name: requiredText("op-profile-name", "Profile name"),
    runtime_config_path: requiredText("op-runtime-config-path", "Runtime config path"),
    math_config_path: requiredText("op-math-config-path", "Math config path"),
    mode: requiredText("op-mode", "Mode"),
    selected_market_ticker: requiredText("op-market", "Market ticker"),
    selected_series_ticker: requiredText("op-series", "Series ticker"),
    market_end_epoch_ms: parsePositiveI64("op-market-end", "Market end"),
    final_averaging_window_ns: parseScaled(
      "op-final-window",
      9,
      "Final averaging window"
    ),
    target_micros: parseScaled("op-target", 6, "Benchmark target"),
    final_observation_count: parsePositiveU32(
      "op-observation-count",
      "Final observation count"
    ),
    settlement_comparison: requiredText(
      "op-settlement-comparison",
      "Settlement comparison"
    ),
    capital_allocation_micros: parseScaled("op-capital", 6, "Allocated capital"),
    preferred_full_scale_funds_micros: parseScaled(
      "op-order-funds-max",
      6,
      "Preferred full-scale funds"
    ),
    minimum_order_count_micros: parseScaled("op-order-min", 6, "Minimum order"),
    maximum_order_count_micros: parseScaled("op-order-max", 6, "Maximum order"),
    order_increment_count_micros: parseScaled("op-order-increment", 6, "Order increment"),
    maximum_yes_count_micros: parseScaled("op-max-yes", 6, "Maximum YES position"),
    maximum_no_count_micros: parseScaled("op-max-no", 6, "Maximum NO position"),
    maximum_aggregate_count_micros: parseScaled(
      "op-max-aggregate",
      6,
      "Maximum aggregate exposure"
    ),
    maximum_loss_micros: parseScaled("op-max-loss", 6, "Maximum loss"),
    maximum_drawdown_micros: parseScaled("op-max-drawdown", 6, "Maximum drawdown"),
    maximum_holding_ns: parseScaled("op-max-holding", 9, "Maximum holding time"),
    force_reduce_before_close_ns: parseScaled(
      "op-preclose",
      9,
      "Force-reduce lead time"
    ),
    write_tokens_per_second: parsePositiveU32("op-write-rate", "Write rate"),
    burst_tokens: parsePositiveU32("op-write-burst", "Write burst"),
    cancel_reserve_tokens: parsePositiveU32("op-cancel-reserve", "Cancel reserve"),
    maker_enabled: !!(byId("op-maker-enabled") || {}).checked,
    taker_enabled: !!(byId("op-taker-enabled") || {}).checked,
  });

  const setEnabled = (id, enabled) => {
    const el = byId(id);
    if (!el) return;
    el.disabled = !enabled;
  };

  const setButtonLabel = (id, label) => {
    const el = byId(id);
    if (!el || !label) return;
    if (el.textContent !== label) el.textContent = label;
  };

  const collectSessionIoRequest = () => {
    const mode = requiredText("op-mode", "Mode");
    if (mode !== "replay" && mode !== "shadow") {
      throw new Error(
        "SESSION_MODE_INVALID: select replay or shadow for this form; live uses CONNECT / PREFLIGHT."
      );
    }
    return {
      mode,
      runtime_config_path: requiredText("op-runtime-config-path", "Runtime config path"),
      math_config_path: requiredText("op-math-config-path", "Math config path"),
      input_path: requiredText("sio-input-path", "Input path"),
      journal_path: requiredText("sio-journal-path", "Critical journal path"),
      decisions_path: requiredText("sio-decisions-path", "Decision artifact path"),
      market_ticker: requiredText("op-market", "Market ticker"),
      series_ticker: requiredText("op-series", "Series ticker"),
      market_end_epoch_ms: parseSafePositiveInteger("op-market-end", "Market end"),
    };
  };

  const renderArtifact = (artifact) => {
    if (!artifact || typeof artifact !== "object") return;
    setText("artifact-status", artifact.status_label);
    setText("art-id", artifact.artifact_id);
    setText("art-schema", artifact.feature_schema);
    setText("art-method", artifact.calibration_method);
    setText("art-provenance", artifact.provenance_label);
    setText("art-window", artifact.training_window_label);
    setText("art-valid-until", artifact.valid_until_label);
    setText("art-source-identity", artifact.source_config_identity);
    setText("art-model", artifact.model_version);
    setText("art-config-sha", artifact.math_config_sha256);
    setText("art-payload-sha", artifact.calibrated_payload_sha256);
    const failure = artifact.failure_code
      ? `${artifact.failure_code}: ${artifact.failure_message || ""}`
      : "NONE";
    setText("art-failure", failure);
    setText("art-note", artifact.note);
    setText("art-recovery", artifact.recovery_condition);
  };

  const renderSessionIo = (sessionIo, desktopSession, desktopStop) => {
    if (!sessionIo || typeof sessionIo !== "object") {
      setStatus("op-session-status", "No session I/O validation yet.", "");
      return;
    }
    const detail = sessionIo.field_errors && sessionIo.field_errors.length
      ? sessionIo.field_errors
          .map((err) => `${err.field}:${err.code}`)
          .join(" · ")
      : sessionIo.message;
    const runtime = desktopSession && typeof desktopSession === "object"
      ? ` · phase=${desktopSession.phase} finished=${desktopSession.finished}` +
        (desktopSession.summary
          ? ` events=${desktopSession.summary.event_count} decisions=${desktopSession.summary.decision_count}`
          : "") +
        (desktopSession.error ? ` error=${desktopSession.error}` : "")
      : "";
    const stop = desktopStop ? ` · stop=${desktopStop}` : "";
    setStatus(
      "op-session-status",
      `${sessionIo.code}: ${detail}${runtime}${stop}`,
      sessionIo.accepted && !(desktopSession && desktopSession.error) ? "ok" : "err"
    );
  };

  const renderModeControls = (controls, lifecycle, profileStatus, session) => {
    const mc = controls || {};
    setButtonLabel("btn-connect", mc.primary_label || "CONNECT / PREFLIGHT");
    setButtonLabel("op-connect", mc.primary_label || "CONNECT / PREFLIGHT");
    setButtonLabel("btn-arm", mc.arm_label || "ARM");
    setButtonLabel("op-arm", mc.arm_label || "ARM");
    setButtonLabel("btn-start", mc.start_label || "START");
    setButtonLabel("op-start", mc.start_label || "START");
    setButtonLabel("btn-stop", mc.stop_label || "STOP");
    setButtonLabel("op-stop", mc.stop_label || "STOP");
    setButtonLabel("btn-kill", mc.kill_label || "ENGAGE KILL");
    setButtonLabel("op-kill", mc.kill_label || "ENGAGE KILL");
    setButtonLabel("footer-kill", mc.kill_label || "ENGAGE KILL");
    setText("mode-authority-note", mc.authority_note || lifecycle.arm_acknowledgement_hint);

    setEnabled("btn-connect", mc.primary_available === true);
    setEnabled("op-connect", mc.primary_available === true);
    setEnabled("btn-arm", mc.arm_available === true);
    setEnabled("btn-start", mc.start_available === true);
    setEnabled(
      "btn-stop",
      mc.stop_available !== false && (lifecycle.can_stop !== false || mc.stop_available === true)
    );
    setEnabled("btn-kill", mc.kill_available === true);
    setEnabled("op-arm", mc.arm_available === true);
    setEnabled("op-start", mc.start_available === true);
    setEnabled("op-run-session", mc.start_available === true);
    setEnabled(
      "op-stop",
      mc.stop_available !== false && (lifecycle.can_stop !== false || mc.stop_available === true)
    );
    setEnabled("op-kill", mc.kill_available === true);
  };

  const renderOrders = (orders) => {
    const host = byId("orders-rows");
    if (!host) return;
    host.innerHTML = "";
    const openOrders = orders && Array.isArray(orders.open_orders) ? orders.open_orders : [];
    const recentFills = orders && Array.isArray(orders.recent_fills) ? orders.recent_fills : [];
    const list = [...openOrders, ...recentFills];
    if (!list.length) {
      const empty = document.createElement("div");
      empty.className = "empty mono";
      empty.textContent = "No open orders or recent fills in snapshot.";
      host.appendChild(empty);
      return;
    }
    list.forEach((row) => {
      const el = document.createElement("div");
      el.className = "table-row";
      el.setAttribute("role", "row");
      [
        row.client_order_id,
        row.side,
        row.action,
        row.quantity_display,
        row.limit_price_display,
        row.state,
      ].forEach((text) => {
        const cell = document.createElement("span");
        cell.setAttribute("role", "cell");
        cell.className = "mono";
        cell.textContent = text == null || text === "" ? "—" : String(text);
        el.appendChild(cell);
      });
      host.appendChild(el);
    });
  };

  const renderProposals = (proposals) => {
    const host = byId("proposals-rows");
    if (!host) return;
    host.innerHTML = "";
    const list = proposals && Array.isArray(proposals.rows) ? proposals.rows : [];
    if (!list.length) {
      const empty = document.createElement("div");
      empty.className = "empty mono";
      empty.textContent = "No proposals in snapshot.";
      host.appendChild(empty);
      return;
    }
    list.forEach((row) => {
      const el = document.createElement("div");
      el.className = row.selected ? "table-row proposal-row is-selected" : "table-row proposal-row";
      el.setAttribute("role", "row");
      [
        row.action_label,
        row.side,
        row.quantity_display,
        row.limit_price_display,
        row.expected_net_value_label,
        row.expected_shortfall_label,
        row.selected ? "YES" : "",
      ].forEach((text) => {
        const cell = document.createElement("span");
        cell.setAttribute("role", "cell");
        cell.className = "mono";
        cell.textContent = text == null || text === "" ? "—" : String(text);
        el.appendChild(cell);
      });
      host.appendChild(el);
    });
  };

  const renderLanes = (lanes) => {
    const host = byId("lanes-list");
    if (!host) return;
    host.innerHTML = "";
    const list = Array.isArray(lanes) ? lanes : [];
    setText("lanes-count", String(list.length));
    if (!list.length) {
      const li = document.createElement("li");
      li.className = "empty";
      li.textContent = "No lane health rows.";
      host.appendChild(li);
      return;
    }
    list.forEach((lane) => {
      const li = document.createElement("li");
      const top = document.createElement("div");
      top.className = "lane-top";
      const left = document.createElement("span");
      left.className = "mono lane-name";
      const dot = document.createElement("i");
      const statusLabel = String(lane.status_label || lane.status || "");
      dot.className = `status-dot ${
        statusLabel === "HEALTHY"
          ? "is-healthy"
          : statusLabel === "DEGRADED" || statusLabel === "RECOVERING"
            ? "is-degraded"
            : statusLabel === "HARD_FAULT"
              ? "is-fault"
              : "is-excluded"
      }`;
      const name = document.createElement("span");
      const laneLabel = lane.lane_label || lane.lane || "—";
      const sourceLabel = lane.source_id ? String(lane.source_id) : "";
      name.textContent = sourceLabel ? `${laneLabel} · ${sourceLabel}` : laneLabel;
      left.appendChild(dot);
      left.appendChild(name);
      const right = document.createElement("span");
      right.className = "badge mono";
      right.textContent = lane.status_label || lane.status || "—";
      top.appendChild(left);
      top.appendChild(right);
      const meta = document.createElement("div");
      meta.className = "lane-meta";
      meta.textContent = [
        `age ${lane.age_label || "—"}`,
        `u ${lane.uncertainty_label || "—"}`,
        lane.reason_summary || "",
      ]
        .filter(Boolean)
        .join(" · ");
      li.appendChild(top);
      li.appendChild(meta);
      host.appendChild(li);
    });
  };

  const renderDeclines = (declines) => {
    const host = byId("declines-list");
    if (!host) return;
    host.innerHTML = "";
    const list = Array.isArray(declines) ? declines : [];
    setText("declines-count", String(list.length));
    if (!list.length) {
      const li = document.createElement("li");
      li.className = "empty";
      li.textContent = "No decline facts.";
      host.appendChild(li);
      return;
    }
    list.forEach((fact) => {
      const li = document.createElement("li");
      const top = document.createElement("div");
      top.className = "fact-top";
      const code = document.createElement("span");
      code.className = "mono";
      code.textContent = fact.code || "—";
      const scope = document.createElement("span");
      scope.className = "mono";
      scope.textContent = fact.scope_label || "—";
      top.appendChild(code);
      top.appendChild(scope);
      const meta = document.createElement("div");
      meta.className = "fact-meta";
      meta.textContent = [
        `measured ${fact.measured_label || "—"}`,
        `threshold/margin ${fact.threshold_label || "—"}`,
        `pass ${fact.pass_count ?? "—"} / fail ${fact.fail_count ?? "—"}`,
        `rate ${fact.recent_pass_rate_label || "—"}`,
        fact.recovery_condition || "",
      ].join(" · ");
      li.appendChild(top);
      li.appendChild(meta);
      host.appendChild(li);
    });
  };

  const renderGaps = (recorder) => {
    const host = byId("recorder-gaps");
    if (!host) return;
    host.innerHTML = "";
    const list = recorder && Array.isArray(recorder.gaps) ? recorder.gaps : [];
    if (!list.length) {
      const li = document.createElement("li");
      li.className = "empty";
      li.textContent = "No recorder gaps.";
      host.appendChild(li);
      return;
    }
    list.forEach((gap) => {
      const li = document.createElement("li");
      const top = document.createElement("div");
      top.className = "fact-top";
      const id = document.createElement("span");
      id.className = "mono";
      id.textContent = gap.gap_id || "—";
      const flag = document.createElement("span");
      flag.className = "badge mono";
      flag.textContent = gap.disables_new_entries ? "BLOCKS ENTRY" : "NOTED";
      top.appendChild(id);
      top.appendChild(flag);
      const meta = document.createElement("div");
      meta.className = "fact-meta";
      meta.textContent = `${gap.interval_label || "—"} · ${gap.reason || ""}`;
      li.appendChild(top);
      li.appendChild(meta);
      host.appendChild(li);
    });
  };

  const renderEvents = (events) => {
    const host = byId("events-list");
    if (!host) return;
    host.innerHTML = "";
    const list = Array.isArray(events) ? events : [];
    setText("events-count", String(list.length));
    if (!list.length) {
      const li = document.createElement("li");
      li.className = "empty history-empty";
      li.textContent = "No operator events yet.";
      host.appendChild(li);
      return;
    }
    list.forEach((ev) => {
      const li = document.createElement("li");
      const top = document.createElement("div");
      top.className = "fact-top";
      const cmd = document.createElement("span");
      cmd.className = "mono";
      cmd.textContent = `${ev.sequence ?? "—"} · ${ev.command || "—"}`;
      const code = document.createElement("span");
      code.className = "badge mono";
      code.textContent = ev.code || "—";
      top.appendChild(cmd);
      top.appendChild(code);
      const meta = document.createElement("div");
      meta.className = "event-meta";
      meta.textContent = `${ev.accepted ? "accepted" : "declined"} · ${ev.message || ""} · ${ev.at_label || ""}`;
      li.appendChild(top);
      li.appendChild(meta);
      host.appendChild(li);
    });
  };

  const displayMicros = (value, prefix = "$") => {
    if (!Number.isFinite(value)) return "—";
    return `${prefix}${(value / 1_000_000).toLocaleString(undefined, {
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    })}`;
  };

  const optionalNumber = (value) =>
    value === null || value === undefined ? Number.NaN : Number(value);

  const displayProbabilityMicros = (value) => {
    if (!Number.isFinite(value)) return "—";
    return `${(value / 10_000).toFixed(2)}%`;
  };

  const pushDisplayPoint = (series, sequence, value, observedMs) => {
    if (!Number.isFinite(value)) return;
    series.push({ sequence, value, observedMs });
    if (series.length > 240) series.splice(0, series.length - 240);
  };

  const visibleSlice = (series) => series.slice(-state.windowSamples);

  const clockLabel = (ms) =>
    Number.isFinite(ms)
      ? new Date(ms).toLocaleTimeString([], { hour12: false })
      : "";

  const renderDeltaChip = (id, series) => {
    const el = byId(id);
    if (!el) return;
    const points = visibleSlice(series);
    const first = points.length > 1 ? points[0].value : Number.NaN;
    const last = points.length > 1 ? points[points.length - 1].value : Number.NaN;
    if (!Number.isFinite(first) || !Number.isFinite(last) || first === 0) {
      el.hidden = true;
      return;
    }
    const pct = ((last - first) / Math.abs(first)) * 100;
    const up = pct >= 0;
    el.textContent = `${up ? "↑" : "↓"} ${Math.abs(pct).toFixed(2)}%`;
    el.classList.toggle("is-up", up);
    el.classList.toggle("is-down", !up);
    el.hidden = false;
  };

  const sourceLabel = (source) => {
    const labels = {
      kalshi_pyth: "KALSHI PYTH",
      public_mesh: "PUBLIC MESH",
      official_relay: "OFFICIAL RELAY",
    };
    return labels[source] || "NO SOURCE";
  };

  const sizeCanvas = (canvas) => {
    const ratio = Math.min(window.devicePixelRatio || 1, 2);
    const width = Math.max(1, Math.floor(canvas.clientWidth * ratio));
    const height = Math.max(1, Math.floor(canvas.clientHeight * ratio));
    if (canvas.width !== width || canvas.height !== height) {
      canvas.width = width;
      canvas.height = height;
    }
    const context = canvas.getContext("2d", { alpha: true });
    if (!context) return null;
    context.setTransform(ratio, 0, 0, ratio, 0, 0);
    return { context, cssWidth: width / ratio, cssHeight: height / ratio };
  };

  const roundedRect = (context, x, y, w, h, r) => {
    if (typeof context.roundRect === "function") {
      context.beginPath();
      context.roundRect(x, y, w, h, r);
    } else {
      context.beginPath();
      context.rect(x, y, w, h);
    }
  };

  const scheduleCharts = () => {
    if (state.chartFrame !== null) return;
    state.chartFrame = window.requestAnimationFrame(() => {
      state.chartFrame = null;
      if (state.activeWorkspace === "market") {
        drawChart("btc-price-chart", "btc-chart-empty", [
          { points: visibleSlice(state.marketSeries.btc), color: accentColor(), width: 1.6, fill: true, label: "BTC" },
        ], {
          format: (value) => `$${value.toLocaleString(undefined, { maximumFractionDigits: 2 })}`,
          lastTag: true,
          timeAxis: true,
        });
        drawChart("kalshi-prob-chart", "kalshi-chart-empty", [
          { points: visibleSlice(state.marketSeries.kalshi), color: "#C9CFD4", label: "YES MID" },
        ], {
          format: (value) => `${value.toFixed(2)}%`,
          mode: "bars",
          lastTag: true,
          timeAxis: true,
        });
        drawChart("source-price-chart", "source-chart-empty", [
          { points: visibleSlice(state.marketSeries.pyth), color: accentColor(), width: 1.5, label: "PYTH" },
          { points: visibleSlice(state.marketSeries.mesh), color: "#9AA2AB", width: 1.1, label: "MESH" },
          { points: visibleSlice(state.marketSeries.official), color: "#5B626A", width: 1.1, dash: [4, 3], label: "OFFICIAL" },
        ], {
          format: (value) => `$${value.toLocaleString(undefined, { maximumFractionDigits: 0 })}`,
          timeAxis: true,
        });
        drawWitnessHeat("witness-heat-canvas");
      }
      if (state.activeWorkspace === "trade") drawCapitalVisual();
      if (state.activeWorkspace === "signals") drawVarianceVisual();
    });
  };

  const drawChart = (canvasId, emptyId, series, opts) => {
    const options = opts || {};
    const canvas = byId(canvasId);
    const empty = byId(emptyId);
    if (!canvas || !canvas.isConnected || canvas.clientWidth <= 0 || canvas.clientHeight <= 0) {
      return;
    }
    const populated = series.filter((item) => item.points.length > 0);
    if (empty) empty.hidden = populated.length > 0;
    const sized = sizeCanvas(canvas);
    if (!sized) return;
    const { context, cssWidth, cssHeight } = sized;
    context.clearRect(0, 0, cssWidth, cssHeight);
    if (!populated.length) {
      delete state.chartGeometry[canvasId];
      return;
    }

    const values = populated.flatMap((item) => item.points.map((point) => point.value));
    let low = Math.min(...values);
    let high = Math.max(...values);
    const naturalSpan = high - low;
    const padding = naturalSpan > 0 ? naturalSpan * 0.14 : Math.max(Math.abs(high) * 0.002, 0.5);
    low -= padding;
    high += padding;
    const left = 12;
    const right = 74;
    const top = 14;
    const bottom = options.timeAxis ? 26 : 14;
    const plotWidth = Math.max(1, cssWidth - left - right);
    const plotHeight = Math.max(1, cssHeight - top - bottom);
    const longest = Math.max(...populated.map((item) => item.points.length));
    const x = (index) => left + (longest <= 1 ? plotWidth : (index / (longest - 1)) * plotWidth);
    const y = (value) => top + ((high - value) / Math.max(high - low, Number.EPSILON)) * plotHeight;
    state.chartGeometry[canvasId] = { left, top, plotWidth, plotHeight, longest };
    state.chartTipData[canvasId] = { series: populated, format: options.format, longest };

    context.font = "8.5px JetBrains Mono, monospace";
    context.textAlign = "left";
    context.textBaseline = "middle";
    for (let row = 0; row <= 4; row += 1) {
      const rowY = top + (plotHeight * row) / 4;
      context.strokeStyle = "#15171B";
      context.lineWidth = 1;
      context.setLineDash([1, 3]);
      context.beginPath();
      context.moveTo(left, rowY);
      context.lineTo(left + plotWidth + 6, rowY);
      context.stroke();
      context.setLineDash([]);
      const labelValue = high - ((high - low) * row) / 4;
      context.fillStyle = "#666D75";
      context.fillText(options.format(labelValue), left + plotWidth + 12, rowY);
    }

    if (options.timeAxis) {
      const firstSeries = populated[0].points;
      context.fillStyle = "#565D64";
      context.textBaseline = "alphabetic";
      for (let tick = 0; tick <= 3; tick += 1) {
        const globalIndex = Math.round(((longest - 1) * tick) / 3);
        const localIndex = globalIndex - (longest - firstSeries.length);
        const stamped = firstSeries[Math.max(0, Math.min(firstSeries.length - 1, localIndex))];
        const label = stamped ? clockLabel(stamped.observedMs) : "";
        if (!label) continue;
        const tx = x(globalIndex);
        context.textAlign = tick === 0 ? "left" : tick === 3 ? "right" : "center";
        context.fillText(label, tx, top + plotHeight + 16);
      }
      context.textAlign = "left";
      context.textBaseline = "middle";
    }

    if (options.mode === "bars") {
      const item = populated[0];
      const points = item.points;
      const slot = plotWidth / Math.max(points.length, 1);
      const barWidth = Math.max(1.2, Math.min(5, slot * 0.55));
      context.fillStyle = item.color;
      points.forEach((point, index) => {
        const gx = x(index + longest - points.length);
        const gy = y(point.value);
        context.fillRect(gx - barWidth / 2, gy, barWidth, top + plotHeight - gy);
      });
    } else {
      populated.forEach((item) => {
        const points = item.points;
        if (item.fill && points.length > 1) {
          context.beginPath();
          points.forEach((point, index) => {
            const px = x(index + longest - points.length);
            const py = y(point.value);
            if (index === 0) context.moveTo(px, py);
            else context.lineTo(px, py);
          });
          context.lineTo(x(longest - 1), top + plotHeight);
          context.lineTo(x(longest - points.length), top + plotHeight);
          context.closePath();
          const gradient = context.createLinearGradient(0, top, 0, top + plotHeight);
          gradient.addColorStop(0, accentRgba(0.13));
          gradient.addColorStop(1, accentRgba(0.005));
          context.fillStyle = gradient;
          context.fill();
        }
        context.beginPath();
        points.forEach((point, index) => {
          const px = x(index + longest - points.length);
          const py = y(point.value);
          if (index === 0) context.moveTo(px, py);
          else context.lineTo(px, py);
        });
        context.strokeStyle = item.color;
        context.lineWidth = item.width || 1.1;
        if (item.dash) context.setLineDash(item.dash);
        context.stroke();
        context.setLineDash([]);
      });
    }

    const lead = populated[0];
    const lastPoint = lead.points[lead.points.length - 1];
    if (lastPoint) {
      const lastY = y(lastPoint.value);
      context.strokeStyle = "rgba(214, 220, 224, 0.55)";
      context.lineWidth = 1;
      context.setLineDash([2, 3]);
      context.beginPath();
      context.moveTo(left, lastY);
      context.lineTo(left + plotWidth + 6, lastY);
      context.stroke();
      context.setLineDash([]);
      if (options.mode !== "bars") {
        const lastX = x(longest - 1);
        context.fillStyle = lead.color;
        context.beginPath();
        context.arc(lastX, lastY, 2.4, 0, Math.PI * 2);
        context.fill();
      }
      if (options.lastTag) {
        const text = options.format(lastPoint.value);
        const tagWidth = context.measureText(text).width + 12;
        const tagX = left + plotWidth + 8;
        const tagY = Math.max(top, Math.min(top + plotHeight - 14, lastY - 7));
        // The Rust theme guarantees the accent reads against black, so the
        // tag keeps black text on the live accent.
        context.fillStyle = accentColor();
        roundedRect(context, tagX, tagY, tagWidth, 14, 4);
        context.fill();
        context.fillStyle = "#050607";
        context.fillText(text, tagX + 6, tagY + 7.5);
      }
    }

    const hover = state.hover[canvasId];
    if (hover && Number.isFinite(hover.index)) {
      const hx = x(hover.index);
      context.strokeStyle = "rgba(154, 162, 171, 0.5)";
      context.lineWidth = 1;
      context.setLineDash([2, 3]);
      context.beginPath();
      context.moveTo(hx, top);
      context.lineTo(hx, top + plotHeight);
      context.stroke();
      context.setLineDash([]);
      populated.forEach((item) => {
        const localIndex = hover.index - (longest - item.points.length);
        const point = item.points[localIndex];
        if (!point) return;
        context.fillStyle = item.color;
        context.beginPath();
        context.arc(hx, y(point.value), 2.6, 0, Math.PI * 2);
        context.fill();
        context.strokeStyle = "#050607";
        context.lineWidth = 1;
        context.stroke();
      });
    }
  };

  const updateChartTip = (canvasId, clientX, clientY) => {
    const tip = byId(`${canvasId}-tip`);
    const canvas = byId(canvasId);
    const geometry = state.chartGeometry[canvasId];
    const data = state.chartTipData[canvasId];
    if (!tip || !canvas || !geometry || !data) return;
    const bounds = canvas.getBoundingClientRect();
    const px = clientX - bounds.left;
    const py = clientY - bounds.top;
    if (px < geometry.left || px > geometry.left + geometry.plotWidth) {
      state.hover[canvasId] = null;
      tip.hidden = true;
      scheduleCharts();
      return;
    }
    const ratio = (px - geometry.left) / Math.max(geometry.plotWidth, 1);
    const index = Math.round(ratio * (geometry.longest - 1));
    state.hover[canvasId] = { index };
    const lead = data.series[0];
    const leadLocal = index - (data.longest - lead.points.length);
    const stamp = lead.points[leadLocal];
    const rows = data.series
      .map((item) => {
        const localIndex = index - (data.longest - item.points.length);
        const point = item.points[localIndex];
        if (!point) return "";
        return `<div class="tip-row"><span><i style="background:${item.color}"></i>${item.label || "VALUE"}</span><b>${data.format(point.value)}</b></div>`;
      })
      .join("");
    tip.innerHTML = `<div class="tip-time">${stamp ? clockLabel(stamp.observedMs) : "—"} · #${stamp ? stamp.sequence : "—"}</div>${rows}`;
    tip.hidden = false;
    const tipWidth = tip.offsetWidth || 140;
    const flip = px + tipWidth + 26 > bounds.width;
    tip.style.left = `${flip ? px - tipWidth - 14 : px + 14}px`;
    tip.style.top = `${Math.max(8, Math.min(py - 12, bounds.height - (tip.offsetHeight || 60) - 8))}px`;
    scheduleCharts();
  };

  const bindChartHover = (canvasId) => {
    const canvas = byId(canvasId);
    const tip = byId(`${canvasId}-tip`);
    if (!canvas) return;
    canvas.addEventListener("mousemove", (event) => updateChartTip(canvasId, event.clientX, event.clientY), { passive: true });
    canvas.addEventListener("mouseleave", () => {
      state.hover[canvasId] = null;
      if (tip) tip.hidden = true;
      scheduleCharts();
    }, { passive: true });
  };

  const drawWitnessHeat = (canvasId) => {
    const canvas = byId(canvasId);
    if (!canvas || !canvas.isConnected || canvas.clientWidth <= 0) return;
    const sized = sizeCanvas(canvas);
    if (!sized) return;
    const { context, cssWidth, cssHeight } = sized;
    context.clearRect(0, 0, cssWidth, cssHeight);
    const columns = 48;
    const rows = 3;
    const gap = 2;
    const cellWidth = (cssWidth - gap * (columns - 1)) / columns;
    const cellHeight = (cssHeight - gap * (rows - 1)) / rows;
    const history = state.witnessHeat.slice(-columns);
    for (let column = 0; column < columns; column += 1) {
      const sampleIndex = history.length - (columns - column);
      const sample = sampleIndex >= 0 ? history[sampleIndex] : null;
      const present = [sample && sample.pyth, sample && sample.mesh, sample && sample.official];
      for (let row = 0; row < rows; row += 1) {
        context.fillStyle = sample ? (present[row] ? "#D7DCE0" : "#1B1E23") : "#101215";
        roundedRect(
          context,
          column * (cellWidth + gap),
          row * (cellHeight + gap),
          cellWidth,
          cellHeight,
          1.5
        );
        context.fill();
      }
    }
  };

  const hatchFill = (context) => {
    const swatch = document.createElement("canvas");
    swatch.width = 6;
    swatch.height = 6;
    const brush = swatch.getContext("2d");
    if (!brush) return "#9AA2AB";
    brush.strokeStyle = "#C9CFD4";
    brush.lineWidth = 1.4;
    brush.beginPath();
    brush.moveTo(-1, 7);
    brush.lineTo(7, -1);
    brush.stroke();
    return context.createPattern(swatch, "repeat") || "#9AA2AB";
  };

  const drawDonut = (canvasId, segments) => {
    const canvas = byId(canvasId);
    if (!canvas || !canvas.isConnected || canvas.clientWidth <= 0) return;
    const sized = sizeCanvas(canvas);
    if (!sized) return;
    const { context, cssWidth, cssHeight } = sized;
    context.clearRect(0, 0, cssWidth, cssHeight);
    const cx = cssWidth / 2;
    const cy = cssHeight / 2;
    const outer = Math.min(cssWidth, cssHeight) / 2 - 4;
    const thickness = Math.max(10, outer * 0.3);
    const usable = segments && segments.length && segments.some((seg) => seg.fraction > 0);
    context.lineWidth = thickness;
    context.lineCap = "butt";
    if (!usable) {
      context.strokeStyle = "#1B1E23";
      context.beginPath();
      context.arc(cx, cy, outer - thickness / 2, 0, Math.PI * 2);
      context.stroke();
      return;
    }
    const gapAngle = 0.03;
    let angle = -Math.PI / 2;
    segments.forEach((segment) => {
      const sweep = Math.max(0, segment.fraction) * Math.PI * 2;
      if (sweep <= 0) return;
      context.strokeStyle = segment.style === "hatch" ? hatchFill(context) : segment.color;
      context.beginPath();
      context.arc(cx, cy, outer - thickness / 2, angle + gapAngle / 2, angle + sweep - gapAngle / 2);
      context.stroke();
      angle += sweep;
    });
  };

  const drawMatrix = (canvasId, fraction) => {
    const canvas = byId(canvasId);
    if (!canvas || !canvas.isConnected || canvas.clientWidth <= 0) return;
    const sized = sizeCanvas(canvas);
    if (!sized) return;
    const { context, cssWidth, cssHeight } = sized;
    context.clearRect(0, 0, cssWidth, cssHeight);
    const columns = 24;
    const rows = 6;
    const gap = 2.5;
    const cellWidth = (cssWidth - gap * (columns - 1)) / columns;
    const cellHeight = (cssHeight - gap * (rows - 1)) / rows;
    const total = columns * rows;
    const lit = Number.isFinite(fraction) ? Math.round(Math.max(0, Math.min(1, fraction)) * total) : -1;
    const litColor = accentColor();
    for (let cell = 0; cell < total; cell += 1) {
      const column = cell % columns;
      const row = Math.floor(cell / columns);
      context.fillStyle = lit < 0 ? "#101215" : cell < lit ? litColor : "#1A1D21";
      roundedRect(
        context,
        column * (cellWidth + gap),
        row * (cellHeight + gap),
        cellWidth,
        cellHeight,
        1.5
      );
      context.fill();
    }
  };

  const drawCapitalVisual = () => {
    const visual = state.capitalVisual;
    if (!visual) {
      drawDonut("capital-donut", null);
      drawMatrix("capital-matrix", Number.NaN);
      return;
    }
    drawDonut("capital-donut", [
      { fraction: visual.committedFraction, color: accentColor() },
      { fraction: visual.remainingFraction, style: "hatch", color: "#9AA2AB" },
    ]);
    drawMatrix("capital-matrix", visual.committedFraction);
  };

  const VARIANCE_SWATCHES = ["#EEF2F3", "hatch", "#9AA2AB", "#6D747D", "#4A5057", "#31363C"];

  const drawVarianceVisual = () => {
    const visual = state.varianceVisual;
    if (!visual) {
      drawDonut("variance-donut", null);
      return;
    }
    drawDonut(
      "variance-donut",
      visual.shares.map((share, index) => ({
        fraction: share,
        style: VARIANCE_SWATCHES[index] === "hatch" ? "hatch" : "solid",
        color: VARIANCE_SWATCHES[index] === "hatch" ? "#9AA2AB" : VARIANCE_SWATCHES[index],
      }))
    );
  };

  const renderMarketTelemetry = (payload, header) => {
    const session = payload && payload.live_session;
    const market = session && session.market_telemetry;
    const marketTicker = header.market_ticker || "UNSELECTED";
    if (marketTicker !== state.lastMarketTicker) {
      state.lastMarketTicker = marketTicker;
      state.lastMarketSequence = null;
      Object.values(state.marketSeries).forEach((series) => series.splice(0, series.length));
      state.witnessHeat.splice(0, state.witnessHeat.length);
    }
    setText("market-contract", marketTicker);
    if (!market || typeof market !== "object") {
      state.lastMarketSequence = null;
      Object.values(state.marketSeries).forEach((series) => series.splice(0, series.length));
      state.witnessHeat.splice(0, state.witnessHeat.length);
      setText("market-btc-price", "UNAVAILABLE");
      setText("market-btc-price-header", "UNAVAILABLE");
      setText("market-btc-source", "NO SOURCE");
      setText("market-btc-source-header", "AWAITING RUST TELEMETRY");
      setText("source-pyth", "UNAVAILABLE");
      setText("source-mesh", "UNAVAILABLE");
      setText("source-official", "UNAVAILABLE");
      setText("market-constituents", "UNAVAILABLE");
      setText("market-yes-bid", "UNAVAILABLE");
      setText("market-yes-ask", "UNAVAILABLE");
      setText("market-kalshi-mid", "UNAVAILABLE");
      setText("market-kalshi-spread", "UNAVAILABLE");
      setText("market-last-update", "UNAVAILABLE");
      setText("market-book-state", "NO BOOK");
      setText("market-sequence", header.snapshot_sequence);
      refreshWindowStats();
      scheduleCharts();
      return;
    }

    const sequence = optionalNumber(market.receive_sequence);
    const btcMicros = optionalNumber(market.instant_btc_price_micros);
    const pythMicros = optionalNumber(market.kalshi_pyth_btc_price_micros);
    const meshMicros = optionalNumber(market.public_mesh_btc_price_micros);
    const officialMicros = optionalNumber(market.official_btc_price_micros);
    const bidMicros = optionalNumber(market.kalshi_yes_bid_micros);
    const askMicros = optionalNumber(market.kalshi_yes_ask_micros);
    const source = sourceLabel(market.instant_btc_source);
    setText("market-btc-price", displayMicros(btcMicros));
    setText("market-btc-price-header", displayMicros(btcMicros));
    setText("market-btc-source", source);
    setText("market-btc-source-header", source);
    setText("source-pyth", displayMicros(pythMicros));
    setText("source-mesh", displayMicros(meshMicros));
    setText("source-official", displayMicros(officialMicros));
    setText("market-constituents", market.healthy_constituents);
    setText("market-yes-bid", displayProbabilityMicros(bidMicros));
    setText("market-yes-ask", displayProbabilityMicros(askMicros));
    setText("market-sequence", market.receive_sequence);
    const bookReady = Number.isFinite(bidMicros) && Number.isFinite(askMicros);
    setText("market-book-state", bookReady ? "SYNCHRONIZED" : "NO BOOK");
    if (bookReady) {
      const midpoint = (bidMicros + askMicros) / 2;
      setText("market-kalshi-mid", displayProbabilityMicros(midpoint));
      setText("market-kalshi-spread", `${((askMicros - bidMicros) / 10_000).toFixed(2)} pt`);
    } else {
      setText("market-kalshi-mid", "—");
      setText("market-kalshi-spread", "—");
    }
    const observedAtMs = Number(market.observed_at_ns) / 1_000_000;
    setText(
      "market-last-update",
      Number.isFinite(observedAtMs)
        ? new Date(observedAtMs).toLocaleTimeString([], { hour12: false })
        : "—"
    );

    if (Number.isFinite(sequence) && sequence !== state.lastMarketSequence) {
      state.lastMarketSequence = sequence;
      pushDisplayPoint(state.marketSeries.btc, sequence, btcMicros / 1_000_000, observedAtMs);
      if (bookReady) {
        pushDisplayPoint(
          state.marketSeries.kalshi,
          sequence,
          ((bidMicros + askMicros) / 2) / 10_000,
          observedAtMs
        );
      }
      pushDisplayPoint(state.marketSeries.pyth, sequence, pythMicros / 1_000_000, observedAtMs);
      pushDisplayPoint(state.marketSeries.mesh, sequence, meshMicros / 1_000_000, observedAtMs);
      pushDisplayPoint(state.marketSeries.official, sequence, officialMicros / 1_000_000, observedAtMs);
      state.witnessHeat.push({
        pyth: Number.isFinite(pythMicros),
        mesh: Number.isFinite(meshMicros),
        official: Number.isFinite(officialMicros),
      });
      if (state.witnessHeat.length > 48) {
        state.witnessHeat.splice(0, state.witnessHeat.length - 48);
      }
    }
    refreshWindowStats();
    scheduleCharts();
  };

  const refreshWindowStats = () => {
    const visibleBtc = visibleSlice(state.marketSeries.btc).map((point) => point.value);
    setText(
      "market-btc-low",
      visibleBtc.length ? `$${Math.min(...visibleBtc).toLocaleString(undefined, { maximumFractionDigits: 2 })}` : "—"
    );
    setText(
      "market-btc-high",
      visibleBtc.length ? `$${Math.max(...visibleBtc).toLocaleString(undefined, { maximumFractionDigits: 2 })}` : "—"
    );
    renderDeltaChip("market-btc-delta", state.marketSeries.btc);
    renderDeltaChip("market-btc-delta-header", state.marketSeries.btc);
  };

  const renderLatex = () => {
    const renderer = window.katex;
    document.querySelectorAll("[data-latex]").forEach((element) => {
      if (element.dataset.rendered === "true") return;
      const expression = element.dataset.latex || "";
      if (!renderer || typeof renderer.render !== "function") {
        element.textContent = expression;
        return;
      }
      renderer.render(expression, element, {
        displayMode: element.dataset.display === "true",
        throwOnError: false,
        strict: "warn",
        trust: false,
        output: "htmlAndMathml",
      });
      element.dataset.rendered = "true";
    });
  };

  const renderResolvedContract = (session) => {
    const contract = session && session.resolved_contract;
    if (state.profileDirty) return;
    if (!contract) {
      if (session && session.phase === "connecting") {
        setInput("op-market", session.market_ticker || "DISCOVERING");
        setInput("op-market-end", "");
        setInput("op-target", "");
        setInput("op-observation-count", "");
      }
      return;
    }
    setInput("op-market", contract.market_ticker);
    setInput("op-series", contract.series_ticker);
    setInput("op-market-end", Math.round(Number(contract.market_close_ns) / 1_000_000));
    setInput(
      "op-final-window",
      formatScaled(contract.final_averaging_window_ns, 9)
    );
    setInput("op-target", formatScaled(contract.target_micros, 6));
    setInput("op-observation-count", contract.final_observation_count);
    setInput("op-settlement-comparison", contract.comparison);
  };

  const renderSnapshot = (payload) => {
    const snap = payload && payload.snapshot ? payload.snapshot : payload;
    if (!snap || typeof snap !== "object") return;
    state.snapshot = snap;
    applyTheme(snap.theme);

    const header = snap.header || {};
    const lifecycle = snap.lifecycle || {};
    const entitlement = snap.entitlement || {};
    const position = snap.position || {};
    const orders = snap.orders || {};
    const uncertainty = snap.uncertainty || {};
    const dual = snap.dual_momentum || {};
    const causal = snap.causal || {};
    const proposals = snap.proposals || {};
    const recorder = snap.recorder || {};
    const manifests = snap.manifests || {};
    const decision = snap.decision || {};
    const session = (payload && payload.live_session) || null;
    const profileStatus = (payload && payload.operator_profile) || {};

    setText("hdr-strategy", header.strategy_id);
    setText("hdr-mode", header.mode_label || header.mode);
    setText("hdr-title-suffix", `— ${lifecycle.state_label || "Dormant"}`);
    setText("hdr-window", header.window_remaining_label);
    setText("hdr-kill", lifecycle.kill_state);
    renderMarketTelemetry(payload, header);

    const liveEl = byId("hdr-live-write");
    if (liveEl) {
      liveEl.textContent = entitlement.live_write_label || boolLabel(entitlement.live_write_entitled, "ENTITLED", "DENIED");
      liveEl.classList.toggle("is-entitled", entitlement.live_write_entitled === true);
      liveEl.classList.toggle("is-denied", entitlement.live_write_entitled !== true);
    }
    setText(
      "rail-write-state",
      entitlement.live_write_label ||
        boolLabel(entitlement.live_write_entitled, "ENTITLED", "DENIED")
    );

    setDot("dot-gateway", entitlement.gateway_attached === true);
    setDot("dot-coord", entitlement.coordinator_attached === true);

    setText("lifecycle-state", lifecycle.state_label || lifecycle.state);
    setText("lc-state", lifecycle.state_label || lifecycle.state);
    setText("lc-prereq", lifecycle.prerequisites_state);
    setText("lc-lease", entitlement.lease_state);
    setText("lc-recon", entitlement.reconciliation_state);
    setText("lc-gateway", boolLabel(entitlement.gateway_attached, "ATTACHED", "UNATTACHED"));
    setText("lc-creds", boolLabel(entitlement.credentials_loaded, "LOADED", "NOT_LOADED"));
    setText("lc-connected", boolLabel(session && session.gateway_attached, "YES", "NO"));
    setText("lc-armed", boolLabel(session && session.phase === "armed", "YES", "NO"));
    setText("lc-running", boolLabel(session && session.phase === "live", "YES", "NO"));
    setText(
      "lc-new-risk",
      boolLabel(session && session.new_risk_allowed, "ALLOWED", "DENIED")
    );
    setText(
      "lc-reduction",
      boolLabel(session && session.reduction_allowed, "ALLOWED", "DENIED")
    );
    setText(
      "lc-writes",
      boolLabel(session && session.writes_attached, "ATTACHED", "UNATTACHED")
    );
    setText("lc-hint", lifecycle.arm_acknowledgement_hint || snap.truth_note);
    renderModeControls(snap.mode_controls, lifecycle, profileStatus, session);
    renderArtifact(snap.artifact);
    renderSessionIo(
      payload && payload.session_io,
      payload && payload.desktop_session,
      payload && payload.desktop_stop
    );

    setText("pos-ownership", position.ownership_state);
    setText("pos-yes", position.yes_display);
    setText("pos-no", position.no_display);
    setText("pos-pending", position.pessimistic_pending_display);
    setText("pos-net", position.net_exposure_display);
    setText("pos-capital-allocation", position.capital_allocation_display);
    setText("pos-capital-committed", position.pessimistic_capital_committed_display);
    setText("pos-capital-remaining", position.remaining_capital_display);
    setText(
      "pos-order-funds-max",
      position.preferred_full_scale_funds_display
    );
    setText("pos-pnl", position.conservative_pnl_display);
    setText("pos-note", position.note);

    setText("orders-recon", orders.reconciliation_state);
    setText("orders-note", orders.note);
    renderOrders(orders);

    setText("proposals-selected", proposals.selected_label);
    setText("proposals-note", proposals.note);
    renderProposals(proposals);

    renderLanes(snap.lanes);
    setText("unc-fidelity", uncertainty.benchmark_fidelity_label);
    setText("unc-residual", uncertainty.prediction_residual_label);
    setText("unc-total", uncertainty.total_variance_label);
    setText("unc-total-chip", uncertainty.total_variance_label);
    setText("unc-note", uncertainty.note);

    const varianceComponents = [
      uncertainty.feed_variance,
      uncertainty.retrieval_variance,
      uncertainty.pair_variance,
      uncertainty.spacing_variance,
      uncertainty.active_set_variance,
      uncertainty.forecast_variance,
    ].map(optionalNumber);
    const varianceIds = ["unc-feed", "unc-retrieval", "unc-pair", "unc-spacing", "unc-active", "unc-forecast"];
    varianceComponents.forEach((component, index) => {
      setText(varianceIds[index], Number.isFinite(component) ? component.toPrecision(2) : "—");
    });
    document.querySelectorAll("#variance-legend > div > i").forEach((swatch, index) => {
      const style = VARIANCE_SWATCHES[index];
      if (style && style !== "hatch") swatch.style.background = style;
    });
    const varianceSum = varianceComponents.reduce(
      (sum, component) => (Number.isFinite(component) ? sum + component : sum),
      0
    );
    state.varianceVisual =
      varianceSum > 0 && varianceComponents.every(Number.isFinite)
        ? { shares: varianceComponents.map((component) => component / varianceSum) }
        : null;
    setText("variance-donut-center", state.varianceVisual ? uncertainty.total_variance_label : "—");

    const allocationMicros = optionalNumber(position.capital_allocation_micros);
    const committedMicros = optionalNumber(position.pessimistic_capital_committed_micros);
    state.capitalVisual =
      Number.isFinite(allocationMicros) && Number.isFinite(committedMicros) && allocationMicros > 0
        ? {
            committedFraction: Math.max(0, Math.min(1, committedMicros / allocationMicros)),
            remainingFraction: Math.max(0, Math.min(1, 1 - committedMicros / allocationMicros)),
          }
        : null;
    if (state.capitalVisual) {
      const remainingPct = (state.capitalVisual.remainingFraction * 100).toFixed(1);
      setText("capital-donut-center", `${remainingPct}%`);
      setText("capital-donut-caption", "REMAINING");
      setText(
        "capital-matrix-label",
        `${position.pessimistic_capital_committed_display} OF ${position.capital_allocation_display}`
      );
    } else {
      setText("capital-donut-center", "—");
      setText("capital-donut-caption", position.ownership_state || "UNATTACHED");
      setText("capital-matrix-label", "—");
    }

    const pnlEl = byId("pos-pnl");
    if (pnlEl) {
      const pnlMicros = optionalNumber(position.conservative_pnl_micros);
      pnlEl.classList.toggle("is-pass", Number.isFinite(pnlMicros) && pnlMicros > 0);
      pnlEl.classList.toggle("is-fail", Number.isFinite(pnlMicros) && pnlMicros < 0);
    }

    const pulse = document.querySelector(".pulse-dot");
    if (pulse) {
      pulse.classList.toggle("is-live", (lifecycle.state_label || "") === "LIVE");
    }

    setText("dual-valid", dual.validity_label);
    setText("dual-settle", dual.settlement_log_odds_label);
    setText("dual-resid", dual.residual_log_odds_label);
    setText("dual-fisher", dual.fisher_gap_label);
    setText("dual-note", dual.note);
    setText("math-live-fair", dual.settlement_log_odds_label);
    setText("math-live-gap", dual.residual_log_odds_label);
    setText("math-live-fisher", dual.fisher_gap_label);
    setText("math-live-variance", uncertainty.total_variance_label);
    setText("math-live-momentum", causal.momentum_label);
    setText("math-live-extremum", causal.extremum_label);
    setText("math-validity", dual.validity_label || "UNAVAILABLE");

    setText("causal-mom", causal.momentum_label);
    setText("causal-phase", causal.phase_label);
    setText("causal-response", causal.response_kernel_label);
    setText("causal-extremum", causal.extremum_label);
    setText("causal-area", causal.signed_area_label);
    setText("causal-note", causal.note);

    renderDeclines(snap.declines);

    setText("recorder-state", recorder.critical_path_state);
    setText("recorder-note", recorder.note);
    renderGaps(recorder);

    setText("man-source", manifests.source_manifest_id);
    setText("man-config", manifests.config_fingerprint);
    setText("man-model", manifests.model_version);
    setText("man-ui", manifests.ui_contract_version);
    setText("man-note", manifests.note);

    setText("decision-flag", decision.reconstructable ? "RECONSTRUCTABLE" : "NOT_RECONSTRUCTABLE");
    setText("dec-id", decision.decision_id);
    setText("dec-selected", decision.selected_action);
    setText("dec-evidence", decision.evidence_count);
    setText("dec-proposals", decision.proposal_count);
    setText("dec-declines", decision.decline_count);
    setText("dec-note", decision.note);

    renderEvents(snap.events);
    scheduleCharts();

    setText("foot-lifecycle", lifecycle.state_label || lifecycle.state);
    setText("foot-live", entitlement.live_write_label || "DENIED");
    setText("foot-seq", header.snapshot_sequence);
    setText("truth-note", snap.truth_note);

    setText("op-strategy", header.strategy_id);
    setText("op-mode-truth", header.mode_label || header.mode);
    setText("op-lifecycle", lifecycle.state_label || lifecycle.state);
    setText("op-prereq", lifecycle.prerequisites_state);
    setText("op-live", entitlement.live_write_label);
    setText("op-kill-truth", lifecycle.kill_state);
    setText("op-lease", entitlement.lease_state);
    setText("op-recon", entitlement.reconciliation_state);
    setText("op-connected", boolLabel(session && session.gateway_attached, "YES", "NO"));
    setText(
      "op-new-risk",
      boolLabel(session && session.new_risk_allowed, "ALLOWED", "DENIED")
    );
    setText(
      "op-reduction",
      boolLabel(session && session.reduction_allowed, "ALLOWED", "DENIED")
    );
    setText(
      "op-writes",
      boolLabel(session && session.writes_attached, "ATTACHED", "UNATTACHED")
    );
    renderProfile(payload && payload.operator_profile);
    renderResolvedContract(session);
  };

  const call = async (command, args) => {
    if (!invoke) {
      setStatus("op-status", "Tauri IPC unavailable (static preview).", "err");
      return null;
    }
    try {
      const payload = await invoke(command, args || {});
      renderSnapshot(payload);
      setStatus("op-status", `${command} ok`, "ok");
      return payload;
    } catch (error) {
      setStatus("op-status", namedFailure(error), "err");
      // Refresh snapshot after declined commands so event history stays visible.
      try {
        const payload = await invoke("get_snapshot");
        renderSnapshot(payload);
      } catch (_e) {
        // ignore secondary failure
      }
      return null;
    }
  };

  const openOperator = () => {
    const drawer = byId("operator-drawer");
    if (drawer) drawer.hidden = false;
  };

  const closeOperator = () => {
    const drawer = byId("operator-drawer");
    if (drawer) drawer.hidden = true;
  };

  const saveOperatorProfile = async () => {
    let profile;
    try {
      profile = collectProfile();
    } catch (error) {
      setStatus("op-profile-status", namedFailure(error), "err");
      return;
    }
    const payload = await call("save_operator_profile", { profile });
    if (payload) {
      state.profileDirty = false;
      state.profileHydrated = false;
      renderProfile(payload.operator_profile);
    }
  };

  const runDesktopSession = () => {
    let request;
    try {
      request = collectSessionIoRequest();
    } catch (error) {
      setStatus("op-session-status", namedFailure(error), "err");
      return;
    }
    const command =
      request.mode === "replay" ? "start_replay_session" : "start_shadow_session";
    call(command, { request });
  };

  const selectWorkspaceTab = (name, moveFocus = false) => {
    const available = new Set(["market", "trade", "signals", "math", "data", "evidence"]);
    const selected = available.has(name) ? name : "market";
    state.activeWorkspace = selected;
    document.querySelectorAll("[data-workspace-tab]").forEach((tab) => {
      const active = tab.dataset.workspaceTab === selected;
      tab.classList.toggle("is-active", active);
      tab.setAttribute("aria-selected", active ? "true" : "false");
      tab.tabIndex = active ? 0 : -1;
      if (active && moveFocus) tab.focus();
    });
    document.querySelectorAll(".workspace-tab-panel").forEach((panel) => {
      const active = panel.id === `workspace-${selected}`;
      panel.hidden = !active;
      panel.classList.toggle("is-active", active);
    });
    scheduleCharts();
    if (selected === "math") renderLatex();
  };

  const bind = () => {
    const on = (id, event, handler) => {
      const el = byId(id);
      if (el) el.addEventListener(event, handler);
    };

    on("operator-open", "click", openOperator);
    on("footer-operator", "click", openOperator);
    on("operator-close", "click", closeOperator);
    document.querySelectorAll("[data-window-samples]").forEach((pill) => {
      pill.addEventListener("click", () => {
        const samples = Number(pill.dataset.windowSamples);
        if (!Number.isFinite(samples) || samples <= 0) return;
        state.windowSamples = samples;
        document.querySelectorAll("[data-window-samples]").forEach((other) => {
          other.classList.toggle("is-active", other === pill);
        });
        refreshWindowStats();
        scheduleCharts();
      });
    });
    ["btc-price-chart", "kalshi-prob-chart", "source-price-chart"].forEach(bindChartHover);
    document.querySelectorAll("[data-workspace-tab]").forEach((tab, index, tabs) => {
      on(tab.id, "click", () => selectWorkspaceTab(tab.dataset.workspaceTab));
      on(tab.id, "keydown", (event) => {
        let next = null;
        if (event.key === "ArrowRight") next = (index + 1) % tabs.length;
        if (event.key === "ArrowLeft") next = (index - 1 + tabs.length) % tabs.length;
        if (event.key === "Home") next = 0;
        if (event.key === "End") next = tabs.length - 1;
        if (next === null) return;
        event.preventDefault();
        selectWorkspaceTab(tabs[next].dataset.workspaceTab, true);
      });
    });
    const submitAccent = (hex) => {
      if (!/^#[0-9A-Fa-f]{6}$/.test(hex)) return;
      if (!invoke) {
        previewAccent(hex);
        try {
          window.localStorage.setItem("dms-accent", hex);
        } catch (_e) {
          // storage may be unavailable; the accent still applies this session
        }
        setStatus("op-accent-status", "Accent previewed locally (no Rust IPC).", "");
        return;
      }
      call("set_accent_color", { accent: hex }).then((payload) => {
        if (payload) {
          try {
            window.localStorage.setItem("dms-accent", hex);
          } catch (_e) {
            // storage may be unavailable; Rust still holds the accent
          }
          setStatus("op-accent-status", "Accent applied. Dark picks are auto-lightened to stay readable.", "ok");
        } else {
          setStatus("op-accent-status", "Accent rejected; see operator status for the reason.", "err");
        }
      });
    };
    on("op-accent-color", "input", (event) => previewAccent(event.target.value));
    on("op-accent-color", "change", (event) => submitAccent(event.target.value));
    on("op-accent-reset", "click", () => {
      const fallback =
        (state.snapshot && state.snapshot.theme && state.snapshot.theme.default_accent) ||
        "#8FDBFF";
      try {
        window.localStorage.removeItem("dms-accent");
      } catch (_e) {
        // storage may be unavailable
      }
      submitAccent(fallback);
    });
    on("op-save-profile", "click", saveOperatorProfile);
    on("op-inspect-artifact", "click", () => call("inspect_math_artifact"));
    on("btn-connect", "click", () => {
      const cmd =
        (state.snapshot &&
          state.snapshot.mode_controls &&
          state.snapshot.mode_controls.primary_command) ||
        "connect";
      if (cmd === "validate_session_io") {
        let request;
        try {
          request = collectSessionIoRequest();
        } catch (error) {
          setStatus("op-session-status", namedFailure(error), "err");
          return;
        }
        call("validate_session_io", { request });
        return;
      }
      call("connect");
    });
    on("op-connect", "click", () => {
      const cmd =
        (state.snapshot &&
          state.snapshot.mode_controls &&
          state.snapshot.mode_controls.primary_command) ||
        "connect";
      if (cmd === "validate_session_io") {
        let request;
        try {
          request = collectSessionIoRequest();
        } catch (error) {
          setStatus("op-session-status", namedFailure(error), "err");
          return;
        }
        call("validate_session_io", { request });
        return;
      }
      call("connect");
    });
    on("op-validate-session", "click", () => {
      let request;
      try {
        request = collectSessionIoRequest();
      } catch (error) {
        setStatus("op-session-status", namedFailure(error), "err");
        return;
      }
      call("validate_session_io", { request });
    });
    on("op-prepare-session", "click", () => {
      let request;
      try {
        request = collectSessionIoRequest();
      } catch (error) {
        setStatus("op-session-status", namedFailure(error), "err");
        return;
      }
      call("prepare_session_request", { request });
    });
    on("op-run-session", "click", runDesktopSession);

    [
      "op-profile-name",
      "op-runtime-config-path",
      "op-math-config-path",
      "op-mode",
      "op-market",
      "op-series",
      "op-market-end",
      "op-final-window",
      "op-target",
      "op-observation-count",
      "op-settlement-comparison",
      "op-capital",
      "op-order-funds-max",
      "op-max-loss",
      "op-max-drawdown",
      "op-order-min",
      "op-order-max",
      "op-order-increment",
      "op-max-yes",
      "op-max-no",
      "op-max-aggregate",
      "op-max-holding",
      "op-preclose",
      "op-write-rate",
      "op-write-burst",
      "op-cancel-reserve",
      "op-maker-enabled",
      "op-taker-enabled",
    ].forEach((id) => on(id, "input", () => {
      state.profileDirty = true;
      setStatus("op-profile-status", "Unsaved profile changes.", "");
    }));

    on("btn-arm", "click", () => {
      openOperator();
      call("arm", { acknowledgement: (byId("op-arm-ack") || {}).value || "" });
    });
    on("op-arm", "click", () =>
      call("arm", { acknowledgement: (byId("op-arm-ack") || {}).value || "" })
    );
    on("btn-start", "click", () => {
      openOperator();
      const mode = state.snapshot && state.snapshot.header && state.snapshot.header.mode;
      if (mode === "replay" || mode === "shadow") {
        runDesktopSession();
        return;
      }
      call("start", { acknowledgement: (byId("op-start-ack") || {}).value || "" });
    });
    on("op-start", "click", () => {
      const mode = state.snapshot && state.snapshot.header && state.snapshot.header.mode;
      if (mode === "replay" || mode === "shadow") {
        runDesktopSession();
        return;
      }
      call("start", { acknowledgement: (byId("op-start-ack") || {}).value || "" });
    });
    on("btn-stop", "click", () => call("stop"));
    on("op-stop", "click", () => call("stop"));
    on("btn-kill", "click", () => {
      openOperator();
      call("engage_kill", {
        confirmation: (byId("op-kill-confirm") || {}).value || "ENGAGE KILL",
      });
    });
    on("footer-kill", "click", () => {
      openOperator();
      call("engage_kill", {
        confirmation: (byId("op-kill-confirm") || {}).value || "ENGAGE KILL",
      });
    });
    on("op-kill", "click", () =>
      call("engage_kill", {
        confirmation: (byId("op-kill-confirm") || {}).value || "",
      })
    );
    on("op-recover", "click", () =>
      call("request_recovery", {
        code: (byId("op-recovery-code") || {}).value || "",
      })
    );
    on("export-action", "click", () => call("export_evidence"));
    on("op-export", "click", () => call("export_evidence"));
    on("maximize-action", "click", async () => {
      if (!currentWindow) return;
      try {
        await currentWindow.toggleMaximize();
      } catch (error) {
        setStatus("op-status", `Window control failed: ${error}`, "err");
      }
    });
    document.addEventListener("keydown", async (event) => {
      if (event.key !== "F11" || !currentWindow) return;
      event.preventDefault();
      try {
        await currentWindow.setFullscreen(!(await currentWindow.isFullscreen()));
      } catch (error) {
        setStatus("op-status", `Full-screen control failed: ${error}`, "err");
      }
    });
    on("quit-action", "click", () => call("quit_app"));
  };

  const boot = async () => {
    bind();
    renderLatex();
    const initialWorkspace = (window.location.hash || "").replace("#", "");
    if (initialWorkspace) selectWorkspaceTab(initialWorkspace);
    window.addEventListener("resize", scheduleCharts, { passive: true });
    if (!invoke) {
      setStatus("op-status", "Awaiting Tauri runtime. Static files only — no fake data injected.", "err");
      setText("truth-note", "Dormant static shell. Snapshot requires Rust IPC.");
      try {
        const stored = window.localStorage.getItem("dms-accent");
        if (stored) previewAccent(stored);
      } catch (_e) {
        // storage may be unavailable
      }
      scheduleCharts();
      return;
    }
    await call("get_snapshot");
    // Re-assert the operator's remembered accent; Rust validates and publishes it.
    try {
      const stored = window.localStorage.getItem("dms-accent");
      const published =
        state.snapshot && state.snapshot.theme && state.snapshot.theme.accent;
      if (
        stored &&
        /^#[0-9A-Fa-f]{6}$/.test(stored) &&
        stored.toUpperCase() !== String(published || "").toUpperCase()
      ) {
        await call("set_accent_color", { accent: stored });
      }
    } catch (_e) {
      // storage may be unavailable; the published default stands
    }
    let pollInFlight = false;
    window.setInterval(async () => {
      if (pollInFlight) return;
      pollInFlight = true;
      try {
        await call("get_snapshot");
      } finally {
        pollInFlight = false;
      }
    }, 1500);
  };

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
