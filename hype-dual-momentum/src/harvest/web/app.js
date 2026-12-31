(() => {
  'use strict';

  const $ = (id) => document.getElementById(id);
  const set = (id, value) => {
    const element = $(id);
    if (element) element.textContent = value == null || value === '' ? '—' : String(value);
  };

  const history = { reference: [], probability: [] };
  const controlToken = document.querySelector('meta[name="hype-control-token"]').content;
  let commandError = '';
  let lastTicker = null;
  let lastSampleAt = 0;
  let allocationEditing = false;
  let chartFrame = null;

  document.querySelectorAll('.workspace-tab').forEach((tab) => {
    tab.addEventListener('click', () => {
      const name = tab.dataset.workspace;
      document.querySelectorAll('.workspace-tab').forEach((candidate) => {
        const active = candidate === tab;
        candidate.classList.toggle('is-active', active);
        candidate.setAttribute('aria-selected', String(active));
      });
      document.querySelectorAll('.workspace-panel').forEach((panel) => {
        const active = panel.id === `workspace-${name}`;
        panel.classList.toggle('is-active', active);
        panel.hidden = !active;
      });
    });
  });

  async function command(path, body) {
    const response = await fetch(path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Hype-Control-Token': controlToken },
      body: JSON.stringify(body || {}),
    });
    const result = await response.json();
    commandError = result.ok ? '' : (result.error || 'Control request failed');
    await refresh();
  }

  $('toggle').addEventListener('click', () => {
    const on = $('toggle').getAttribute('aria-pressed') === 'true';
    command(on ? '/api/off' : '/api/on');
  });
  $('shutdown').addEventListener('click', () => command('/api/kill'));
  $('paper-start').addEventListener('click', () => command('/api/paper/start'));
  $('paper-stop').addEventListener('click', () => command('/api/paper/stop'));
  $('reconcile').addEventListener('click', () => command('/api/reconcile'));
  $('funds-input').addEventListener('focus', () => { allocationEditing = true; });
  $('funds-input').addEventListener('blur', () => {
    allocationEditing = false;
    const value = Number($('funds-input').value);
    if (Number.isFinite(value) && value > 0) command('/api/allocation', { value: String(value) });
  });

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
      context.moveTo(left, y + 0.5);
      context.lineTo(left + plotWidth, y + 0.5);
      context.stroke();
      context.fillText(formatter(maximum - (maximum - minimum) * row / 3), width - 4, y + 3);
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

  function collectHistory(snapshot) {
    if (snapshot.ticker !== lastTicker) {
      history.reference.length = 0;
      history.probability.length = 0;
      lastTicker = snapshot.ticker;
    }
    const now = Date.now();
    if (now - lastSampleAt < 350) return;
    lastSampleAt = now;
    if (snapshot.hype_rti != null) {
      history.reference.push(Number(snapshot.hype_rti));
    }
    if (snapshot.yes_mid_f != null) {
      history.probability.push(snapshot.yes_mid_f * 100);
    }
    history.reference.splice(0, Math.max(0, history.reference.length - 240));
    history.probability.splice(0, Math.max(0, history.probability.length - 240));
  }

  function render(snapshot) {
    set('bot-name', snapshot.bot_name);
    set('profile-line', snapshot.profile_line);
    set('asset-label', snapshot.asset);
    set('environment-label', snapshot.environment);
    set('header-close', snapshot.window_close);
    set('header-reference', snapshot.hype_rti || '—');
    set('header-market-caption', snapshot.hype_rti ? 'DIRECT RTI RECEIVED' : 'AWAITING HYPEUSD_RTI');
    set('reference', snapshot.hype_rti || '—');
    set('window-average', snapshot.final_window_average);
    set('window-count', snapshot.final_window_count);
    set('ticker', snapshot.ticker);
    set('close', snapshot.close_label);
    set('strike', snapshot.strike);
    set('book-version', snapshot.book_seq);
    set('market-clock', snapshot.market_clock);
    set('causal-cut', snapshot.causal_cut);
    set('yes-mid', snapshot.yes_mid_pct || '—');
    set('yes-bid', snapshot.yes_bid);
    set('yes-ask', snapshot.yes_ask);
    set('yes-bid-quantity', snapshot.yes_bid_qty);
    set('yes-ask-quantity', snapshot.yes_ask_qty);
    set('book-state', snapshot.book_state);
    set('reference-authority', snapshot.hype_rti ? 'DIRECT RTI' : 'AWAITING');
    $('reference-authority').className = `state-chip mono${snapshot.hype_rti ? ' ready' : ''}`;
    $('book-state').className = `state-chip mono${snapshot.book_sequence_valid ? ' ready' : ' fault'}`;

    const runtime = $('runtime');
    runtime.textContent = snapshot.on ? 'LIVEON' : snapshot.public_ready ? 'READYOFF' : 'CONNECTING';
    runtime.className = `status-badge ${snapshot.on ? 'tradingon' : snapshot.public_ready ? 'readyoff' : ''}`;
    $('toggle').setAttribute('aria-pressed', String(!!snapshot.on));
    $('toggle').querySelector('span').textContent = snapshot.on ? 'ON' : 'OFF';
    $('toggle').disabled = !snapshot.on && snapshot.evidence_gate !== 'GREEN';
    $('toggle').title = $('toggle').disabled ? snapshot.readiness : '';

    $('engine-dot').className = `pulse-dot${snapshot.on ? ' live' : snapshot.public_ready ? ' ready' : ''}`;
    set('rail-engine', snapshot.engine);
    const write = $('rail-write');
    write.textContent = snapshot.live_write;
    write.className = `mono ${snapshot.live_write_permitted ? 'permitted' : 'denied'}`;
    const venue = snapshot.venue_submit || 'IDLE';
    set('rail-venue', venue);
    $('rail-venue').className = `mono ${venue === 'OK' ? 'permitted' : venue === 'UNPROVEN' || venue === 'IDLE' ? '' : 'denied'}`;
    set('readiness', commandError || snapshot.readiness);

    set('trade-runtime', snapshot.engine);
    set('source-status', snapshot.public_ready ? 'READY' : 'WAITING');
    set('private-status', snapshot.v2_ready ? 'READY' : 'WAITING');
    set('venue-submit', snapshot.venue_submit || 'IDLE');
    set('venue-last', snapshot.venue_last_error || '—');
    set('venue-balance', snapshot.venue_balance || 'UNKNOWN');
    set('book-source', (snapshot.book_source || 'none').toUpperCase());
    set('enable-status', snapshot.evidence_gate);
    set('contract-generation', snapshot.generation);
    set('owned-lifecycle-kind', snapshot.owner_phase);
    set('paper-state', snapshot.paper ? 'PAPER' : snapshot.live ? 'LIVE' : 'OFF');
    set('owned-lifecycle-deadline', snapshot.fee_inclusive_debit);
    set('trade-readiness', snapshot.readiness);
    if (!allocationEditing) $('funds-input').value = snapshot.allocation;
    set('quantity-chip', `Q ${snapshot.quantity}`);
    set('effective-allocation', `$${snapshot.allocation}`);
    set('computed-notional', snapshot.quantity);
    set('computed-fee', snapshot.fees);
    set('computed-debit', snapshot.fee_inclusive_debit);
    set('allocation-overage', snapshot.cash);
    set('fractional-capability', snapshot.quantity);
    set('minimum-debit', snapshot.structure_before_start
      ? 'Structure accumulated before start. Generation state is already bound.'
      : `Fee-inclusive debit ${snapshot.fee_inclusive_debit}. Allocation is calibration, not a cap.`);
    set('balance', snapshot.cash);
    set('portfolio-value', snapshot.residuals);
    set('last-fill', snapshot.fees);
    set('yes-position', snapshot.gross_yes);
    set('no-position', snapshot.gross_no);
    set('orders', `${snapshot.orders.length} ORDER${snapshot.orders.length === 1 ? '' : 'S'}`);
    const list = $('order-list');
    list.replaceChildren();
    if (snapshot.orders.length === 0) {
      const empty = document.createElement('p');
      empty.className = 'empty-row';
      empty.textContent = 'No bot-owned orders.';
      list.append(empty);
    } else {
      snapshot.orders.forEach((order) => {
        const row = document.createElement('div');
        row.className = 'order-row';
        row.innerHTML = `<b>${order.id}</b><span>${order.side}</span><span>${order.action}</span><span>${order.quantity}</span><span>${order.limit}</span>`;
        list.append(row);
      });
    }

    const side = $('side');
    side.textContent = snapshot.desired_side || 'FLAT';
    side.className = `signal mono${snapshot.desired_side === 'NO' ? ' no' : snapshot.desired_side === 'FLAT' ? ' flat' : ''}`;
    set('strength', snapshot.terminal_phase);
    set('edge', snapshot.terminal_separation);
    set('net', snapshot.hype_rti);
    set('reason', snapshot.terminal_reason);
    set('signal-freshness', snapshot.source_age_ms < 3000 ? '0MS OLD' : `${snapshot.source_age_ms}MS`);
    set('preferred-price', snapshot.desired_side);
    set('computed-quantity', snapshot.quantity);
    set('lifecycle-kind', snapshot.owner_phase);
    set('entry-average', snapshot.fee_inclusive_debit);
    set('predicted-exit', snapshot.cash);
    set('entry-fee', String(snapshot.cycles));

    set('math-funds', `$${snapshot.allocation}`);
    set('math-minimum', snapshot.fee_inclusive_debit);
    set('math-net', snapshot.cash);

    set('source-count', `${Number(snapshot.public_ready) + Number(!!snapshot.hype_rti)} SOURCES`);
    const body = $('source-table');
    body.replaceChildren();
    [['kalshi_discovery', snapshot.public_ready ? 'READY' : 'WAITING', `${snapshot.source_age_ms}ms`, snapshot.generation],
     ['kalshi_orderbook', snapshot.book_sequence_valid ? 'SEQUENCE VALID' : 'DISPLAY ONLY', `${snapshot.source_age_ms}ms`, snapshot.book_source || snapshot.book_seq],
     ['HYPEUSD_RTI', snapshot.hype_rti ? 'DIRECT' : 'WAITING', snapshot.hype_rti_age_ms == null ? '—' : `${snapshot.hype_rti_age_ms}ms`, snapshot.final_window_count]
    ].forEach((row) => {
      const tr = document.createElement('tr');
      row.forEach((cell) => {
        const td = document.createElement('td');
        td.textContent = cell;
        tr.append(td);
      });
      body.append(tr);
    });
    set('state-version', snapshot.mode);
    set('data-book-version', snapshot.book_seq);
    set('decision-age', `${snapshot.source_age_ms}ms`);
    set('data-p99', String(snapshot.cycles));

    const events = $('events');
    events.replaceChildren();
    (snapshot.events || []).forEach((item) => {
      const li = document.createElement('li');
      li.textContent = item;
      events.append(li);
    });
    set('event-count', `${(snapshot.events || []).length} EVENTS`);
    set('evidence-sources', snapshot.public_ready ? 'READY' : 'WAITING');
    set('evidence-private', snapshot.venue_submit || (snapshot.v2_ready ? 'READY' : 'WAITING'));
    set('evidence-gate', snapshot.evidence_gate);
    set('evidence-sample', `${snapshot.evidence_samples} / 3000 (${snapshot.evidence_losses} losses)`);
    set('evidence-drops', `${snapshot.public_dropped_events} transport / ${snapshot.recorder_dropped_events} recorder`);

    collectHistory(snapshot);
    if (chartFrame != null) cancelAnimationFrame(chartFrame);
    chartFrame = requestAnimationFrame(() => {
      drawChart('reference-chart', 'reference-chart-empty', history.reference, '#8fdbff', (v) => v.toFixed(4));
      drawChart('probability-chart', 'probability-chart-empty', history.probability, '#d8b96a', (v) => `${v.toFixed(1)}%`);
      chartFrame = null;
    });
  }

  async function refresh() {
    const response = await fetch('/api/snapshot');
    if (!response.ok) return;
    render(await response.json());
  }

  refresh();
  setInterval(refresh, 400);
})();
