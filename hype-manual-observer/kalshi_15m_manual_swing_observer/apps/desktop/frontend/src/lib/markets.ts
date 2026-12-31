import type { MarketSummary } from './types';

const ASSET_ORDER = ['BTC', 'ETH', 'SOL', 'HYPE', 'BNB', 'XRP', 'DOGE', 'NEAR', 'ZEC'];

export function assetOrder(asset: string): number {
  const index = ASSET_ORDER.indexOf(asset.toUpperCase());
  return index === -1 ? ASSET_ORDER.length + asset.charCodeAt(0) : index;
}

export function closeTimeMs(market: MarketSummary): number {
  const parsed = Date.parse(market.close_time);
  return Number.isFinite(parsed) ? parsed : Number.MAX_SAFE_INTEGER;
}

export function liveMarketForAsset(
  markets: MarketSummary[],
  asset: string,
  now = Date.now(),
): MarketSummary | undefined {
  const rows = markets.filter((market) => market.asset.toUpperCase() === asset.toUpperCase());
  const live = rows.filter((market) => {
    const close = closeTimeMs(market);
    return close === Number.MAX_SAFE_INTEGER || close > now;
  });
  const pool = live.length ? live : rows;
  return pool.slice().sort((left, right) => closeTimeMs(left) - closeTimeMs(right))[0];
}

export function uniqueAssets(markets: MarketSummary[]): string[] {
  const seen = new Set<string>();
  const assets: string[] = [];
  for (const market of markets) {
    const asset = market.asset.toUpperCase();
    if (seen.has(asset)) continue;
    seen.add(asset);
    assets.push(asset);
  }
  return assets.sort((left, right) => assetOrder(left) - assetOrder(right));
}

export function assetOfTicker(markets: MarketSummary[], ticker: string): string {
  return markets.find((market) => market.ticker === ticker)?.asset.toUpperCase() ?? '';
}

/** While a switch is in flight, keep the optimistic pick instead of the stale snapshot ticker. */
export function displayedTicker(selected: string, picked: string, busy: boolean): string {
  if (busy && picked) return picked;
  return selected || picked;
}
