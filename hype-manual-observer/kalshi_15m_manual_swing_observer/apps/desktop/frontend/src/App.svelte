<script lang="ts">
  import { onMount } from 'svelte';
  import {
    initialView,
    listMarkets,
    listRecordings,
    recordAction,
    refreshMarkets,
    selectMarket,
    setEvaluationQuantity,
    startReplay,
    subscribeView,
  } from './lib/backend';
  import type { MarketSummary, ObserverView, RecordingItem } from './lib/types';
  import { themeFor } from './lib/theme';
  import { directive as directiveFor, sideOutlooks } from './lib/cues';
  import ActionBanner from './lib/ActionBanner.svelte';
  import MarketSelector from './lib/MarketSelector.svelte';
  import LineChart from './lib/LineChart.svelte';
  import SideCards from './lib/SideCards.svelte';
  import ScaleRibbon from './lib/ScaleRibbon.svelte';
  import HealthPanel from './lib/HealthPanel.svelte';

  let view: ObserverView | undefined = $state();
  let markets: MarketSummary[] = $state([]);
  let quantity = $state(10);
  let journalStatus = $state('');
  let recordings: RecordingItem[] = $state([]);
  let replayFile = $state('');
  let replaySpeed = $state(8);
  let extrasOpen = $state(false);
  let switching = $state(false);
  let pendingTicker = $state('');
  let chooseSeq = 0;

  const theme = () => themeFor(view?.action, view?.favorableSide);

  const money = (n: number | null | undefined) =>
    n == null || !Number.isFinite(n) ? '—' : `$${n.toFixed(4)}`;

  const countdown = () => {
    const ms = view?.timeRemainingMs ?? 0;
    const m = Math.floor(ms / 60000);
    const s = Math.floor((ms % 60000) / 1000);
    return `${m}:${String(s).padStart(2, '0')}`;
  };

  const nowSeries = () => {
    if (!view) return [];
    if (view.benchmarkPath.length) return view.benchmarkPath;
    return view.replicaPath;
  };

  const deltaText = () => {
    if (view?.instantaneous == null || view.openingReference == null) return 'NOW unavailable';
    const delta = view.instantaneous - view.openingReference;
    return `${delta >= 0 ? 'ABOVE' : 'BELOW'} ${Math.abs(delta).toFixed(4)}`;
  };

  async function choose(ticker: string) {
    if (!ticker || ticker === pendingTicker) return;
    if (!pendingTicker && ticker === view?.ticker) return;
    const seq = ++chooseSeq;
    pendingTicker = ticker;
    switching = true;
    try {
      await selectMarket(ticker);
      if (seq !== chooseSeq) return;
      const next = await initialView();
      if (seq !== chooseSeq) return;
      if (next) {
        view = next;
        if (next.ticker === ticker) pendingTicker = '';
      }
    } catch (error) {
      if (seq !== chooseSeq) return;
      journalStatus = String(error);
      pendingTicker = '';
    } finally {
      if (seq === chooseSeq) switching = false;
    }
  }

  async function journal(kind: string) {
    journalStatus = String(await recordAction(kind));
    setTimeout(() => (journalStatus = ''), 2500);
  }

  async function replay() {
    if (!replayFile) return;
    try {
      journalStatus = await startReplay(replayFile, replaySpeed);
    } catch (error) {
      journalStatus = String(error);
    }
  }

  onMount(() => {
    let dispose = () => {};
    let timer: ReturnType<typeof setInterval> | undefined;
    let poll: ReturnType<typeof setInterval> | undefined;
    (async () => {
      // Subscribe before any inventory I/O. Parsing every recording used to
      // leave the cockpit on the loading screen for tens of seconds even
      // after the runtime already had a live snapshot.
      try {
        dispose = await subscribeView((next) => {
          view = next;
          if (pendingTicker && next.ticker === pendingTicker) pendingTicker = '';
        });
      } catch (error) {
        journalStatus = String(error);
      }
      const pullSnapshot = async () => {
        try {
          const next = await initialView();
          if (next) view = next;
        } catch {
          /* keep waiting for the first live snapshot */
        }
      };
      await pullSnapshot();
      if (!view) {
        poll = setInterval(() => {
          if (view) {
            if (poll) clearInterval(poll);
            poll = undefined;
            return;
          }
          void pullSnapshot();
        }, 250);
      }
      try {
        markets = await listMarkets();
        if (!markets.length) {
          markets = await refreshMarkets().catch(() => []);
        }
      } catch (error) {
        journalStatus = String(error);
      }
      void listRecordings()
        .then((items) => {
          recordings = items;
        })
        .catch(() => {
          recordings = [];
        });
      timer = setInterval(async () => {
        try {
          const cached = await listMarkets();
          if (cached.length) markets = cached;
        } catch {
          /* keep last live list */
        }
      }, 20000);
    })();
    const onKey = (event: KeyboardEvent) => {
      if (event.target instanceof HTMLInputElement || event.target instanceof HTMLSelectElement) return;
      if (event.key === 'y' && !event.shiftKey) journal('entered_yes');
      if (event.key === 'Y') journal('exited_yes');
      if (event.key === 'n' && !event.shiftKey) journal('entered_no');
      if (event.key === 'N') journal('exited_no');
      if (event.key === 'i') journal('ignored_signal');
      if (event.key === 't') journal('changed_thesis');
    };
    window.addEventListener('keydown', onKey);
    return () => {
      dispose();
      if (timer) clearInterval(timer);
      if (poll) clearInterval(poll);
      window.removeEventListener('keydown', onKey);
    };
  });
</script>

{#if view}
  <main class={theme()} style={`--signal:${Math.max(0.18, view.strength)}`}>
    <header class="nav">
      <div class="brand">
        <i></i>
        <div>
          <strong>SWING OBSERVER</strong>
          <small>Kalshi 15m · manual only</small>
        </div>
      </div>
      <MarketSelector
        {markets}
        selected={pendingTicker || view.ticker}
        onselect={choose}
        ready={view.readiness?.ready ?? false}
        readyLabel={view.readiness?.label ?? 'waiting for selected-market identity'}
        busy={switching}
      />
      <article class="stat now-card">
        <span>NOW</span>
        <strong>{money(view.instantaneous)}</strong>
        <small>{view.priceSource}</small>
      </article>
      <article class="stat target-hero">
        <span>TARGET</span>
        <strong>{money(view.openingReference)}</strong>
        <em class:above={(view.instantaneous ?? 0) >= (view.openingReference ?? 0) && view.instantaneous != null}>
          {deltaText()}
        </em>
      </article>
      <div class="stat countdown">
        <span>LEFT</span>
        <strong>{countdown()}</strong>
        <small>{view.asset} · g{view.generation}</small>
      </div>
    </header>

    <section class="cockpit">
      <article class="panel hero-chart">
        <header>
          <div>
            <span>NOW VERSUS TARGET</span>
            <small>{view.priceSource}</small>
          </div>
          <b class:above={(view.instantaneous ?? 0) >= (view.openingReference ?? 0) && view.instantaneous != null}>{deltaText()}</b>
        </header>
        <LineChart
          series={[{ name: 'now', data: nowSeries(), lineWidth: 3, color: '#5cffc0', baseline: true }]}
          reference={view.openingReference}
          referenceLabel="TARGET"
          markers={view.callMarkers}
          fromTime={view.windowOpenUnix}
          toTime={view.windowCloseUnix}
          provenance={view.priceSource}
          resetKey={`${view.generation}:${view.ticker}`}
          height={280}
        />
      </article>

      <aside class="rails">
        <ActionBanner
          label={view.actionLabel}
          strength={view.strength}
          ageMs={view.signalAgeMs}
          reasons={view.reasons}
          directive={directiveFor(view)}
        />
        <SideCards
          yesBuy={view.yesBuy}
          yesSell={view.yesSell}
          noBuy={view.noBuy}
          noSell={view.noSell}
          yesCue={view.yesCue}
          noCue={view.noCue}
          yesCueLabel={view.yesCueLabel}
          noCueLabel={view.noCueLabel}
          yesOutlook={sideOutlooks(view.action).yes}
          noOutlook={sideOutlooks(view.action).no}
        />
      </aside>

      <article class="panel path-chart">
        <header>
          <div>
            <span>YES / NO EXECUTABLE PATH</span>
            <small>quantity-walk buy prices</small>
          </div>
          <div class="legend">
            <span class="yes">● YES BUY</span>
            <span class="no">● NO BUY</span>
          </div>
        </header>
        <LineChart
          series={[
            { name: 'yes buy', data: view.yesPath, lineWidth: 3, color: '#5cffc0' },
            { name: 'no buy', data: view.noPath, lineWidth: 3, color: '#ff5d7a' },
          ]}
          resetKey={`${view.generation}:${view.ticker}:legs`}
          height={170}
        />
      </article>

      <section class="objects">
        <article class="panel window-object">
          <header><span>WINDOW-LEVEL INTERPRETATION</span></header>
          <strong>{(view.window?.bias ?? view.broadBias).replaceAll('_', ' ').toUpperCase()}</strong>
          <p>NOW {money(view.instantaneous)} vs TARGET {money(view.openingReference)}</p>
          <p>{view.window?.source_provenance ?? view.priceSource} · {countdown()} left</p>
          <p>final minute {view.window?.final_minute_available ? view.window?.final_minute_count : 'unavailable'}</p>
        </article>
        <article class="panel thesis-object">
          <header><span>ACTIVE LOCAL MICRO-THESIS</span></header>
          <strong>{view.thesis?.state ?? view.thesisState} {view.thesis?.side ?? ''}</strong>
          <p>{view.thesis?.reason || view.reasons[0] || 'No local call is complete yet.'}</p>
          <p>
            expected {view.thesis?.expected_move_available ? `${view.thesis?.expected_move_cents}¢` : 'unavailable'}
            · {view.completedTheses.length} completed
          </p>
        </article>
        <ScaleRibbon scales={view.scales} />
      </section>
    </section>

    <button class="extras-toggle" onclick={() => (extrasOpen = !extrasOpen)}>{extrasOpen ? 'HIDE TOOLS' : 'JOURNAL · HEALTH · REPLAY'}</button>
    {#if extrasOpen}
      <section class="extras">
        <article class="panel controls">
          <header>LOCAL JOURNAL</header>
          <div class="quantity">
            <span>EVAL QTY</span>
            <input type="number" min="0.01" step="0.01" bind:value={quantity} onchange={() => setEvaluationQuantity(quantity)} />
          </div>
          <div class="journal">
            <button onclick={() => journal('entered_yes')}>ENTERED YES</button>
            <button onclick={() => journal('exited_yes')}>EXITED YES</button>
            <button onclick={() => journal('entered_no')}>ENTERED NO</button>
            <button onclick={() => journal('exited_no')}>EXITED NO</button>
          </div>
          {#if journalStatus}<small class="saved">{journalStatus}</small>{/if}
        </article>
        <article class="panel replay">
          <header>REPLAY</header>
          <select bind:value={replayFile}>
            <option value="">recording</option>
            {#each recordings as file}
              <option value={file.filename}>
                {file.ticker ?? file.filename} · v{file.schema_version ?? '?'} · {file.complete ? 'complete' : 'incomplete'}
              </option>
            {/each}
          </select>
          <input type="number" min="0.25" step="0.25" bind:value={replaySpeed} />
          <button onclick={replay}>PLAY</button>
        </article>
        <HealthPanel health={view.health} />
      </section>
    {/if}
  </main>
{:else}
  <div class="loading">
    Starting selected-market observer…
    <small>{markets.length ? `${markets.length} live markets` : 'waiting for live 15-minute discovery'}</small>
  </div>
{/if}
