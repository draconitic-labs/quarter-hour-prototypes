(() => {
  'use strict';

  const invoke = window.wisp?.invoke;
  const $ = (id) => document.getElementById(id);
  // The header: drag it to move the window.
  document.addEventListener('mousedown', (event) => {
    if (event.button !== 0 || !invoke || !event.target.hasAttribute('data-drag-region')) return;
    event.preventDefault();
    invoke('window_drag');
  });
  const raw = (value) => value != null && typeof value === 'object' ? value.raw : value;
  const numeric = (value) => {
    const parsed = Number(raw(value));
    return Number.isFinite(parsed) ? parsed : null;
  };
  const set = (id, value) => {
    const element = $(id);
    if (element) element.textContent = value == null || value === '' ? '—' : String(value);
  };
  const money = (value, digits = 2) => {
    const parsed = numeric(value);
    return parsed == null ? '—' : `$${(parsed / 1_000_000).toFixed(digits)}`;
  };
  const quantity = (value) => {
    const parsed = numeric(value);
    return parsed == null ? '—' : (parsed / 100).toFixed(2);
  };
  const duration = (value) => {
    const parsed = numeric(value);
    if (parsed == null) return '—';
    if (parsed < 1_000) return `${Math.max(0, Math.round(parsed))}ms`;
    const seconds = Math.max(0, Math.round(parsed / 1000));
    return seconds >= 60 ? `${Math.floor(seconds / 60)}m ${seconds % 60}s` : `${seconds}s`;
  };
  const probability = (value) => {
    const parsed = numeric(value);
    return parsed == null ? '—' : `${(parsed / 10_000).toFixed(1)}%`;
  };
  const contractPrice = (value) => {
    const parsed = numeric(value);
    return parsed == null ? '—' : `$${(parsed / 1_000_000).toFixed(4)}`;
  };
  const upper = (value, fallback = '—') => value == null ? fallback : String(value).toUpperCase();
  const timestamp = (value) => {
    const parsed = numeric(value);
    if (parsed == null || parsed <= 0) return '—';
    return new Date(parsed).toISOString().replace('T', ' ').replace('.000Z', 'Z');
  };

  const history = { reference: [], probability: [] };
  let uiContract = null;
  let lastTicker = null;
  let lastSampleSignature = null;
  let lastSampleAt = 0;
  let allocationEditing = false;
  let latestSnapshot = null;
  let refreshInFlight = false;
  let commandError = null;
  let chartFrame = null;

  function semanticBinding(collection, semantic) {
    const binding = uiContract?.[collection]?.find((candidate) => candidate.semantic === semantic);
    if (!binding) throw new Error(`Rust UI contract is missing ${collection}.${semantic}`);
    return binding;
  }

  const controlElement = (semantic) => $(semanticBinding('controls', semantic).element_id);
  const projectionElement = (semantic) => $(semanticBinding('projections', semantic).element_id);
  const project = (semantic, value) => set(semanticBinding('projections', semantic).element_id, value);

  function validateUiContract(contract) {
    if (contract?.schema_version !== 2) throw new Error('unsupported Rust UI contract');
    [...(contract.controls ?? []), ...(contract.projections ?? [])].forEach((binding) => {
      if (!binding.semantic || !binding.element_id || !$(binding.element_id)) {
        throw new Error(`Rust UI binding has no live element: ${binding?.semantic ?? 'unknown'}`);
      }
    });
    (contract.controls ?? []).forEach((binding) => {
      if (!binding.command) throw new Error(`Rust UI control has no command: ${binding.semantic}`);
    });
  }

  function readiness(snapshot) {
    if (snapshot.enabled) return 'Trading is On. Switching Off stops new exposure, cancels bot-owned orders, and reconciles owned positions.';
    if (snapshot.can_enable) return 'Ready for On. Trading remains Off until you choose On.';
    if (!snapshot.active_ticker) return 'Waiting for active-market discovery.';
    if (!snapshot.source_ready) return 'Waiting for fresh mandatory public sources.';
    if (!snapshot.private_stream_ready) return 'Waiting for authenticated private subscriptions and a fresh account reconciliation.';
    if (snapshot.unowned_position_conflict) return 'On is blocked by an unexplained account position.';
    return 'On is blocked until the runtime clears the displayed fault or ownership ambiguity.';
  }

  function referenceText(snapshot, value) {
    const parsed = numeric(value);
    if (parsed == null) return '—';
    return parsed.toFixed(Number(snapshot.settlement_decimals ?? 4));
  }

  function collectHistory(snapshot) {
    const ticker = snapshot.active_ticker ?? null;
    if (ticker !== lastTicker) {
      history.reference.length = 0;
      history.probability.length = 0;
      lastTicker = ticker;
      lastSampleSignature = null;
    }
    const bid = numeric(snapshot.market_yes_bid);
    const ask = numeric(snapshot.market_yes_ask);
    const reference = numeric(snapshot.reference_price);
    const signature = `${snapshot.state_version}:${snapshot.market_book_version}:${reference}`;
    const now = Date.now();
    if (signature === lastSampleSignature || now - lastSampleAt < 350) return;
    lastSampleSignature = signature;
    lastSampleAt = now;
    if (reference != null) history.reference.push(reference);
    if (bid != null && ask != null) history.probability.push((bid + ask) / 20_000);
    history.reference.splice(0, Math.max(0, history.reference.length - 240));
    history.probability.splice(0, Math.max(0, history.probability.length - 240));
  }

  function drawChart(canvasId, emptyId, values, color, formatter) {
    const canvas = $(canvasId);
    const empty = $(emptyId);
    if (!canvas || !empty) return;
    const rect = canvas.getBoundingClientRect();
    if (rect.width < 20 || rect.height < 20) return;
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    const width = Math.round(rect.width);
    const height = Math.round(rect.height);
    if (canvas.width !== Math.round(width * dpr) || canvas.height !== Math.round(height * dpr)) {
      canvas.width = Math.round(width * dpr);
      canvas.height = Math.round(height * dpr);
    }
    const context = canvas.getContext('2d');
    context.setTransform(dpr, 0, 0, dpr, 0, 0);
    context.clearRect(0, 0, width, height);
    const clean = values.filter(Number.isFinite);
    empty.hidden = clean.length > 0;
    if (clean.length === 0) return;
    let minimum = Math.min(...clean);
    let maximum = Math.max(...clean);
    if (minimum === maximum) {
      const padding = Math.max(Math.abs(minimum) * 0.00002, 0.000001);
      minimum -= padding;
      maximum += padding;
    }
    const left = 8;
    const right = 62;
    const top = 10;
    const bottom = 17;
    const plotWidth = Math.max(1, width - left - right);
    const plotHeight = Math.max(1, height - top - bottom);
    context.strokeStyle = '#1b1e22';
    context.lineWidth = 1;
    context.fillStyle = '#565d64';
    context.font = '8px monospace';
    context.textAlign = 'right';
    for (let row = 0; row <= 3; row += 1) {
      const y = top + plotHeight * row / 3;
      context.beginPath();
      context.moveTo(left, y + .5);
      context.lineTo(left + plotWidth, y + .5);
      context.stroke();
      const labelValue = maximum - (maximum - minimum) * row / 3;
      context.fillText(formatter(labelValue), width - 4, y + 3);
    }
    context.strokeStyle = color;
    context.lineWidth = 1.6;
    context.lineJoin = 'round';
    context.beginPath();
    clean.forEach((value, index) => {
      const x = left + plotWidth * (clean.length === 1 ? 1 : index / (clean.length - 1));
      const y = top + (maximum - value) / (maximum - minimum) * plotHeight;
      if (index === 0) context.moveTo(x, y); else context.lineTo(x, y);
    });
    context.stroke();
    const last = clean[clean.length - 1];
    const lastY = top + (maximum - last) / (maximum - minimum) * plotHeight;
    context.fillStyle = color;
    context.beginPath();
    context.arc(left + plotWidth, lastY, 2.6, 0, Math.PI * 2);
    context.fill();
  }

  function scheduleCharts(snapshot) {
    if (chartFrame != null) cancelAnimationFrame(chartFrame);
    chartFrame = requestAnimationFrame(() => {
      const accent = getComputedStyle(document.documentElement).getPropertyValue('--accent').trim() || '#8fdbff';
      const decimals = Number(snapshot?.settlement_decimals ?? 4);
      drawChart('reference-chart', 'reference-chart-empty', history.reference, accent, (value) => value.toFixed(Math.min(decimals, 5)));
      drawChart('probability-chart', 'probability-chart-empty', history.probability, '#d8b96a', (value) => `${value.toFixed(1)}%`);
      chartFrame = null;
    });
  }

  function renderSources(snapshot) {
    const ages = snapshot.mandatory_source_ages_ms ?? {};
    const statuses = snapshot.source_statuses ?? {};
    const versions = snapshot.source_versions ?? {};
    const ids = Array.from(new Set([...Object.keys(ages), ...Object.keys(statuses)])).sort();
    set('source-count', `${ids.length} SOURCE${ids.length === 1 ? '' : 'S'}`);
    const body = projectionElement('source_age');
    body.replaceChildren();
    if (ids.length === 0) {
      const row = document.createElement('tr');
      const cell = document.createElement('td');
      cell.colSpan = 4;
      cell.textContent = 'Waiting for sources.';
      row.append(cell);
      body.append(row);
      return;
    }
    ids.forEach((id) => {
      const row = document.createElement('tr');
      const status = String(statuses[id] ?? 'connecting');
      const cells = [id, upper(status), ages[id] == null ? '—' : `${ages[id]}ms`, versions[id] ?? '—'];
      cells.forEach((value, index) => {
        const cell = document.createElement('td');
        cell.textContent = String(value);
        if (index === 1) cell.className = `source-${status.toLowerCase()}`;
        row.append(cell);
      });
      body.append(row);
    });
  }

  function renderOrders(orders) {
    const list = $('order-list');
    list.replaceChildren();
    set('orders', `${orders.length} ORDER${orders.length === 1 ? '' : 'S'}`);
    if (orders.length === 0) {
      const empty = document.createElement('p');
      empty.className = 'empty-row';
      empty.textContent = 'No bot-owned orders.';
      list.append(empty);
      return;
    }
    orders.forEach((order) => {
      const row = document.createElement('div');
      row.className = 'order-row';
      const values = [
        order.client_order_id ?? 'unknown client id',
        `${upper(order.action)} ${upper(order.outcome)}`,
        contractPrice(order.price),
        `Q ${quantity(order.remaining_quantity)}`,
        upper(order.status),
        upper(order.ambiguity)
      ];
      values.forEach((value, index) => {
        const element = index === 0 ? document.createElement('b') : document.createElement('span');
        element.textContent = value;
        element.title = value;
        row.append(element);
      });
      list.append(row);
    });
  }

  function renderMechanism(snapshot) {
    set('mechanism-name', snapshot.mechanism_name);
    set('mechanism-form', snapshot.mechanism_form);
    set('mechanism-description', snapshot.mechanism_description);
    set('mechanism-profile', snapshot.strategy_id);
  }

  function render(snapshot) {
    latestSnapshot = snapshot;
    const asset = upper(snapshot.asset);
    const runtime = String(snapshot.runtime ?? 'Booting');
    const readyText = readiness(snapshot);
    document.body.dataset.asset = asset.toLowerCase();
    set('bot-name', snapshot.display_name || 'Suite bot');
    set('profile-line', `${asset} · ${snapshot.environment ?? '—'} · ${snapshot.active_ticker ?? 'discovering market'}`);
    set('runtime', runtime);
    $('runtime').className = `status-badge ${runtime.toLowerCase()}`;
    const enableControl = controlElement('enable');
    const fundsControl = controlElement('allocation_value');
    const allocationModeControl = controlElement('allocation_mode');
    const roundingControl = controlElement('quantity_rounding');
    enableControl.querySelector('span').textContent = snapshot.enabled ? 'ON' : 'OFF';
    enableControl.setAttribute('aria-pressed', String(snapshot.enabled));
    enableControl.disabled = !snapshot.can_enable && !snapshot.enabled;
    set('asset-label', asset);
    set('environment-label', upper(snapshot.environment));
    set('header-close', duration(snapshot.time_to_close_ms));
    set('rail-engine', upper(runtime));
    set('rail-write', snapshot.enabled ? 'PERMITTED' : 'DENIED');
    $('rail-write').className = snapshot.enabled ? 'mono permitted' : 'mono denied';
    $('engine-dot').className = `pulse-dot ${snapshot.enabled ? 'live' : snapshot.can_enable ? 'ready' : ''}`;
    set('readiness', readyText);

    if (!allocationEditing) {
      const mode = String(snapshot.allocation_mode ?? 'fixed').toLowerCase();
      allocationModeControl.value = mode;
      roundingControl.value = String(snapshot.quantity_rounding ?? 'nearest').toLowerCase();
      const rawValue = mode === 'percent'
        ? Number(raw(snapshot.preferred_percent) ?? 1_000_000)
        : Number(raw(snapshot.preferred_funds) ?? 100_000);
      fundsControl.value = String(rawValue / 1_000_000);
    }
    const percentageMode = allocationModeControl.value === 'percent';
    set('allocation-prefix', percentageMode ? '' : '$');
    set('allocation-suffix', percentageMode ? '%' : '');

    set('ticker', snapshot.active_ticker ?? 'DISCOVERING');
    set('close', duration(snapshot.time_to_close_ms));
    project('strike', referenceText(snapshot, snapshot.strike));
    set('equality-rule', snapshot.equality_resolves_yes ? '≥ STRIKE' : '> STRIKE');
    set('book-version', snapshot.market_book_version ?? '—');
    project('clock', timestamp(snapshot.market_clock_ms));
    set('causal-cut', snapshot.causal_cut_ns == null ? '—' : `${snapshot.causal_cut_ns}ns`);
    set('data-book-version', snapshot.market_book_version ?? '—');
    set('state-version', snapshot.state_version ?? '—');
    set('yes-bid', contractPrice(snapshot.market_yes_bid));
    set('yes-ask', contractPrice(snapshot.market_yes_ask));
    set('yes-bid-quantity', quantity(snapshot.market_yes_bid_quantity));
    set('yes-ask-quantity', quantity(snapshot.market_yes_ask_quantity));
    const bid = numeric(snapshot.market_yes_bid);
    const ask = numeric(snapshot.market_yes_ask);
    set('yes-mid', bid == null || ask == null ? '—' : probability((bid + ask) / 2));
    const hasBook = bid != null && ask != null;
    set('book-state', hasBook ? 'SYNCHRONIZED' : 'NO BOOK');
    $('book-state').className = hasBook ? 'state-chip ready mono' : 'state-chip mono';

    const reference = referenceText(snapshot, snapshot.reference_price);
    project('benchmark', reference);
    set('header-reference', reference);
    set('window-average', referenceText(snapshot, snapshot.reference_window_average));
    set('window-count', snapshot.reference_window_count == null ? 'OUTSIDE FINAL 60S' : `${snapshot.reference_window_count} / 60`);
    set('header-reference-label', `${asset} SETTLEMENT REFERENCE`);
    set('reference-chart-title', `${asset} SETTLEMENT REFERENCE`);
    set('header-market-caption', snapshot.source_ready ? 'LIVE CAUSAL REFERENCE STATE' : 'AWAITING LIVE TELEMETRY');
    set('reference-authority', snapshot.reference_official ? 'OFFICIAL' : 'PROVISIONAL');
    $('reference-authority').className = snapshot.reference_official ? 'state-chip ready mono' : 'state-chip stale mono';

    set('trade-runtime', upper(runtime));
    $('trade-runtime').className = `state-chip mono ${snapshot.enabled ? 'live' : snapshot.can_enable ? 'ready' : 'stale'}`;
    set('source-status', snapshot.source_ready ? 'READY' : 'WAITING');
    set('private-status', snapshot.private_stream_ready ? 'READY' : 'WAITING');
    set('enable-status', snapshot.can_enable ? 'ELIGIBLE' : 'BLOCKED');
    set('conflict-status', snapshot.unowned_position_conflict ? 'CONFLICT' : 'CLEAR');
    project('ambiguity', upper(snapshot.ownership_ambiguity, 'NONE'));
    project('rollover', snapshot.rollover_pending_enable ? 'PENDING RECOVERY' : 'CLEAR');
    project('contract_generation', `G${snapshot.contract_generation ?? 1}`);
    const ownedLifecycle = snapshot.owned_lifecycle_kind == null
      ? 'FLAT'
      : `${upper(snapshot.owned_lifecycle_kind)} / ${upper(snapshot.owned_lifecycle_side)} / Q ${quantity(snapshot.owned_lifecycle_quantity)}`;
    const ownsStructuralLeg = String(snapshot.owned_lifecycle_exit_basis ?? '').toLowerCase() === 'structural_transition';
    project('owned_lifecycle', ownedLifecycle);
    set('owned-lifecycle-id', snapshot.owned_lifecycle_candidate_id ?? '—');
    const ownedDeadline = numeric(snapshot.owned_lifecycle_deadline_ms);
    set('owned-deadline-label', ownsStructuralLeg ? 'ACTUAL EXIT CONTROL' : 'ACTUAL LIFECYCLE DEADLINE');
    set('owned-lifecycle-deadline', ownsStructuralLeg ? 'EVENT-DRIVEN' : ownedDeadline == null ? '—' : duration(ownedDeadline - Date.now()));
    set('trade-readiness', readyText);
    set('account-freshness', snapshot.private_stream_ready ? 'RECONCILED' : 'WAITING');
    $('account-freshness').className = snapshot.private_stream_ready ? 'state-chip ready mono' : 'state-chip stale mono';
    set('balance', snapshot.private_stream_ready ? money(snapshot.available_balance) : '—');
    set('portfolio-value', snapshot.private_stream_ready ? money(snapshot.portfolio_value) : '—');
    project('actual_exposure_yes', quantity(snapshot.yes_position));
    project('actual_exposure_no', quantity(snapshot.no_position));
    set('last-fill', snapshot.last_fill ?? '—');
    set('quantity-chip', snapshot.computed_quantity == null ? 'Q —' : `Q ${quantity(snapshot.computed_quantity)}`);
    set('computed-quantity', quantity(snapshot.computed_quantity));
    set('effective-allocation', money(snapshot.effective_allocation, 4));
    set('computed-notional', money(snapshot.computed_notional, 4));
    set('computed-fee', money(snapshot.computed_fee, 4));
    set('computed-debit', money(snapshot.computed_debit, 4));
    set('allocation-overage', money(snapshot.allocation_overage, 4));
    set('fractional-capability', snapshot.fractional_trading_enabled
      ? `YES / STEP ${quantity(snapshot.quantity_step)}`
      : `NO / STEP ${quantity(snapshot.quantity_step)}`);
    const minimum = snapshot.minimum_executable_debit == null ? null : money(snapshot.minimum_executable_debit);
    const sizingFlags = [
      snapshot.venue_minimum_promoted ? 'PROMOTED TO VENUE MINIMUM' : null,
      snapshot.sizing_balance_constrained ? 'BALANCE-CONSTRAINED' : null,
      snapshot.sizing_capacity_constrained ? 'DEPTH-CONSTRAINED' : null
    ].filter(Boolean);
    set('minimum-debit', minimum
      ? `Minimum legal debit: ${minimum}.${sizingFlags.length ? ` ${sizingFlags.join(' / ')}.` : ''}`
      : 'Waiting for a selected executable side.');
    set('math-funds', money(snapshot.effective_allocation));
    set('math-minimum', minimum ?? 'NOT PROJECTED');
    set('quantity-step', quantity(snapshot.quantity_step));
    renderOrders(snapshot.owned_orders ?? []);

    const desiredSide = String(snapshot.desired_side ?? 'Flat');
    project('target', desiredSide);
    projectionElement('target').className = `signal mono ${desiredSide.toLowerCase()}`;
    set('strength', numeric(snapshot.strength) == null ? '—' : Number(snapshot.strength).toFixed(3));
    set('edge', numeric(snapshot.gross_edge) == null ? '—' : `${(Number(snapshot.gross_edge) * 100).toFixed(3)}%`);
    project('expected_net', money(snapshot.expected_net, 4));
    set('math-net', money(snapshot.expected_net, 4));
    set('reason', snapshot.strategy_reason || '—');
    const decisionAge = numeric(snapshot.last_decision_age_ms);
    set('signal-freshness', decisionAge == null ? 'AWAITING STATE' : `${decisionAge}MS OLD`);
    $('signal-freshness').className = decisionAge != null && decisionAge <= 2_000 ? 'state-chip ready mono' : 'state-chip stale mono';
    set('decision-version', `V${snapshot.decision_version ?? 0}`);
    set('preferred-price', contractPrice(snapshot.preferred_price));
    const structuralLeg = String(snapshot.lifecycle_exit_basis ?? '').toLowerCase() === 'structural_transition';
    set('decision-horizon-label', structuralLeg ? 'CONTROL MODE' : 'HORIZON');
    set('decision-horizon', structuralLeg ? 'EVENT-DRIVEN' : duration(snapshot.decision_horizon_ms));
    project('target_lifecycle', upper(snapshot.lifecycle_kind, 'FLAT'));
    set('lifecycle-basis', upper(snapshot.lifecycle_exit_basis));
    set('entry-average', contractPrice(snapshot.lifecycle_entry_average_price));
    set('exit-value-label', structuralLeg ? 'MINIMUM POSITIVE-NET SELL BID' : 'PREDICTED EXIT BID / VALUE');
    set('predicted-exit', contractPrice(snapshot.predicted_exit_average_price));
    set('entry-fee', money(snapshot.lifecycle_entry_fee, 4));
    set('entry-balance-rounding', money(snapshot.lifecycle_entry_balance_rounding_cost, 4));
    set('exit-fee', money(snapshot.lifecycle_exit_fee, 4));
    set('exit-balance-rounding', money(snapshot.lifecycle_exit_balance_rounding_cost, 4));
    set('uncertainty-cost', money(snapshot.lifecycle_uncertainty_cost, 4));
    set('economic-margin', money(snapshot.lifecycle_economic_margin_cost, 4));
    const lifecycleDeadline = numeric(snapshot.lifecycle_deadline_ms);
    set('lifecycle-deadline-label', structuralLeg ? 'EXIT CONTROL' : 'LIFECYCLE DEADLINE');
    set('lifecycle-deadline', structuralLeg ? 'STRUCTURAL TRANSITION' : lifecycleDeadline == null ? '—' : duration(lifecycleDeadline - Date.now()));
    set('candidate-id', snapshot.lifecycle_candidate_id ?? '—');
    set('p99', snapshot.evaluator_p99_us ? `${snapshot.evaluator_p99_us}µs` : '—');
    set('data-p99', snapshot.evaluator_p99_us ? `${snapshot.evaluator_p99_us}µs` : '—');
    set('decision-age', decisionAge == null ? '—' : `${decisionAge}ms`);
    renderMechanism(snapshot);
    renderSources(snapshot);

    const faultText = commandError ?? snapshot.fault;
    const fault = $('fault');
    fault.hidden = !faultText;
    fault.textContent = faultText ?? '';
    const events = (snapshot.latest_events ?? []).slice(-40).reverse();
    set('event-count', `${events.length} EVENT${events.length === 1 ? '' : 'S'}`);
    $('events').replaceChildren(...events.map((event) => {
      const item = document.createElement('li');
      item.textContent = event;
      item.title = event;
      return item;
    }));
    set('evidence-sources', snapshot.source_ready ? 'READY' : 'WAITING');
    set('evidence-private', snapshot.private_stream_ready ? 'RECONCILED' : 'WAITING');
    set('evidence-continuity', snapshot.continuity_degraded ? 'DEGRADED' : 'READY');
    $('evidence-continuity').title = snapshot.continuity_detail ?? '';

    collectHistory(snapshot);
    scheduleCharts(snapshot);
  }

  async function refresh() {
    if (!invoke) {
      $('fault').hidden = false;
      $('fault').textContent = 'The native bridge is unavailable; this page must be launched by the native binary.';
      return;
    }
    if (refreshInFlight) return;
    refreshInFlight = true;
    try {
      render(await invoke('get_snapshot'));
    } catch (error) {
      commandError = String(error);
      $('fault').hidden = false;
      $('fault').textContent = commandError;
    } finally {
      refreshInFlight = false;
    }
  }

  async function setAllocation() {
    if (!invoke) return;
    commandError = null;
    const modeControl = controlElement('allocation_mode');
    const valueControl = controlElement('allocation_value');
    const roundingControl = controlElement('quantity_rounding');
    try {
      render(await invoke(semanticBinding('controls', 'allocation_value').command, {
        mode: modeControl.value,
        value: valueControl.value,
        rounding: roundingControl.value
      }));
    } catch (error) {
      commandError = String(error);
    } finally {
      allocationEditing = false;
      await refresh();
    }
  }

  function bindNativeControls() {
    const enableControl = controlElement('enable');
    const fundsControl = controlElement('allocation_value');
    const allocationModeControl = controlElement('allocation_mode');
    const roundingControl = controlElement('quantity_rounding');
    const shutdownControl = controlElement('shutdown');
    enableControl.addEventListener('click', async () => {
      if (!invoke) return;
      enableControl.disabled = true;
      commandError = null;
      try {
        render(await invoke(semanticBinding('controls', 'enable').command, {
          enabled: enableControl.getAttribute('aria-pressed') !== 'true'
        }));
      } catch (error) {
        commandError = String(error);
      } finally {
        await refresh();
      }
    });
    fundsControl.addEventListener('focus', () => { allocationEditing = true; });
    fundsControl.addEventListener('input', () => { allocationEditing = true; });
    fundsControl.addEventListener('change', setAllocation);
    fundsControl.addEventListener('keydown', (event) => {
      if (event.key === 'Enter') fundsControl.blur();
    });
    allocationModeControl.addEventListener('change', () => {
      allocationEditing = true;
      const percent = allocationModeControl.value === 'percent';
      const rawValue = percent
        ? Number(raw(latestSnapshot?.preferred_percent) ?? 1_000_000)
        : Number(raw(latestSnapshot?.preferred_funds) ?? 100_000);
      fundsControl.value = String(rawValue / 1_000_000);
      set('allocation-prefix', percent ? '' : '$');
      set('allocation-suffix', percent ? '%' : '');
      setAllocation();
    });
    roundingControl.addEventListener('change', setAllocation);
    shutdownControl.addEventListener('click', async () => {
      if (!invoke) return;
      shutdownControl.disabled = true;
      commandError = null;
      try {
        render(await invoke(semanticBinding('controls', 'shutdown').command));
      } catch (error) {
        commandError = String(error);
      } finally {
        await refresh();
        shutdownControl.disabled = false;
      }
    });
  }

  const tabs = Array.from(document.querySelectorAll('[data-workspace]'));
  function activateWorkspace(name, focus = false) {
    tabs.forEach((tab) => {
      const active = tab.dataset.workspace === name;
      tab.classList.toggle('is-active', active);
      tab.setAttribute('aria-selected', String(active));
      const panel = $(`workspace-${tab.dataset.workspace}`);
      panel.hidden = !active;
      panel.classList.toggle('is-active', active);
      if (active && focus) tab.focus();
    });
    scheduleCharts(null);
  }
  tabs.forEach((tab, index) => {
    tab.addEventListener('click', () => activateWorkspace(tab.dataset.workspace));
    tab.addEventListener('keydown', (event) => {
      let next = null;
      if (event.key === 'ArrowRight') next = (index + 1) % tabs.length;
      if (event.key === 'ArrowLeft') next = (index - 1 + tabs.length) % tabs.length;
      if (event.key === 'Home') next = 0;
      if (event.key === 'End') next = tabs.length - 1;
      if (next != null) {
        event.preventDefault();
        activateWorkspace(tabs[next].dataset.workspace, true);
      }
    });
  });

  window.addEventListener('resize', () => scheduleCharts(null));
  if ('ResizeObserver' in window) new ResizeObserver(() => scheduleCharts(null)).observe(document.body);
  if ('scrollRestoration' in history) history.scrollRestoration = 'manual';
  async function initialize() {
    if (!invoke) {
      $('fault').hidden = false;
      $('fault').textContent = 'The native bridge is unavailable; this page must be launched by the native binary.';
      return;
    }
    try {
      const contract = await invoke('get_ui_contract');
      validateUiContract(contract);
      uiContract = contract;
      bindNativeControls();
      await refresh();
      window.scrollTo(0, 0);
      setInterval(refresh, 100);
    } catch (error) {
      commandError = String(error);
      $('fault').hidden = false;
      $('fault').textContent = commandError;
    }
  }
  initialize();
})();
