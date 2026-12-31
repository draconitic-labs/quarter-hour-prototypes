<script lang="ts">
  import type { MarketSummary } from './types';
  import {
    assetOfTicker,
    displayedTicker,
    liveMarketForAsset,
    uniqueAssets,
  } from './markets';

  let {
    markets,
    selected,
    onselect,
    readyLabel = 'waiting for selected-market identity',
    ready = false,
    busy = false,
  }: {
    markets: MarketSummary[];
    selected: string;
    onselect: (ticker: string) => void;
    readyLabel?: string;
    ready?: boolean;
    busy?: boolean;
  } = $props();

  let query = $state('');
  let picked = $state('');

  $effect(() => {
    const next = displayedTicker(selected, picked, busy);
    if (next) picked = next;
  });

  const coins = () => {
    const all = uniqueAssets(markets);
    const q = query.trim().toLowerCase();
    if (!q) return all;
    return all.filter((asset) => {
      const market = liveMarketForAsset(markets, asset);
      return (
        asset.toLowerCase().includes(q) ||
        (market?.ticker.toLowerCase().includes(q) ?? false) ||
        (market?.title.toLowerCase().includes(q) ?? false)
      );
    });
  };

  const activeAsset = () => assetOfTicker(markets, picked) || assetOfTicker(markets, selected);

  const current = () =>
    markets.find((market) => market.ticker === picked) ??
    liveMarketForAsset(markets, activeAsset());

  function pickCoin(asset: string) {
    const market = liveMarketForAsset(markets, asset);
    if (!market) return;
    if (market.ticker === picked && !busy) return;
    picked = market.ticker;
    onselect(market.ticker);
  }
</script>

<div class="market-selector">
  <label for="market-filter">SELECTED 15-MINUTE MARKET</label>
  <input
    id="market-filter"
    class="market-search"
    type="search"
    placeholder="Filter BTC ETH SOL HYPE…"
    bind:value={query}
  />
  <div class="coin-row" role="listbox" aria-label="Coins">
    {#each coins() as asset}
      <button
        type="button"
        class="coin-chip"
        class:on={activeAsset() === asset}
        role="option"
        aria-selected={activeAsset() === asset}
        onclick={() => pickCoin(asset)}
      >
        {asset}
      </button>
    {/each}
  </div>
  <div class="ticker-line" title={current()?.ticker ?? ''}>
    {current()?.ticker ?? selected ?? 'no live market'}
  </div>
  <div class="stream-dot" class:ready>
    <i></i>
    {busy ? 'switching market…' : readyLabel}
    <em>{markets.length} live</em>
  </div>
</div>
