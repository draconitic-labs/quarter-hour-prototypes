import { describe, expect, it } from 'vitest';
import { ALL_ACTIONS, themeFor } from './theme';
import { mapSnapshot } from './backend';
import {
  assetOfTicker,
  displayedTicker,
  liveMarketForAsset,
  uniqueAssets,
} from './markets';
import type { MarketSummary } from './types';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

describe('theme mapping', () => {
  it('assigns one theme to every advisory action', () => {
    for (const action of ALL_ACTIONS) {
      expect(themeFor(action)).toMatch(/^theme-/);
    }
  });

  it('keeps recovery distinct from yes/no/exit', () => {
    expect(themeFor('source_recovery')).toBe('theme-recovery');
    expect(themeFor('insufficient_evidence')).toBe('theme-recovery');
    expect(themeFor('yes_leg_forming')).toBe('theme-yes');
    expect(themeFor('no_entry_favorable')).toBe('theme-no');
    expect(themeFor('take_yes_profit')).toBe('theme-exit');
  });
});

describe('snapshot mapping', () => {
  it('does not copy TARGET into NOW when the source is waiting', () => {
    const view = mapSnapshot({
      ticker: 'KXHYPE15M-WAIT',
      action: 'insufficient_evidence',
      action_label: 'INSUFFICIENT EVIDENCE',
      instantaneous: null,
      opening_reference: 56.7318,
      price_source: 'unavailable — waiting for selected streams',
      yes_buy: null,
      no_buy: null,
    });
    expect(view.instantaneous).toBeNull();
    expect(view.openingReference).toBeCloseTo(56.7318);
    expect(view.priceSource).toContain('unavailable');
    expect(view.yesBuy).toBeNull();
  });

  it('keeps public proxy provenance distinct from official', () => {
    const view = mapSnapshot({
      ticker: 'KXHYPE15M-LIVE',
      action: 'yes_leg_forming',
      action_label: 'YES LEG FORMING',
      instantaneous: 56.8,
      opening_reference: 56.7,
      price_source: 'public venue median proxy',
    });
    expect(view.priceSource).toBe('public venue median proxy');
    expect(view.instantaneous).not.toBe(view.openingReference);
  });
});

describe('viewport contract', () => {
  it('keeps overflow-x hidden and a single opening-reference line rule', () => {
    const css = readFileSync(resolve(import.meta.dirname, '../styles.css'), 'utf8');
    expect(css).toContain('overflow-x: hidden');
    expect(css).toContain('.theme-yes');
    expect(css).toContain('.theme-no');
    expect(css).toContain('.theme-recovery');
  });
});

function market(asset: string, ticker: string, close: string): MarketSummary {
  return { ticker, series_ticker: ticker.split('-')[0], title: asset, close_time: close, asset, status: 'open' };
}

describe('coin switching', () => {
  const markets = [
    market('BTC', 'KXBTC15M-OLD', '2026-08-13T18:00:00Z'),
    market('ETH', 'KXETH15M-NOW', '2026-08-13T18:15:00Z'),
    market('SOL', 'KXSOL15M-NOW', '2026-08-13T18:15:00Z'),
    market('BTC', 'KXBTC15M-NOW', '2026-08-13T18:15:00Z'),
  ];

  it('picks the soonest still-open market for a coin', () => {
    const now = Date.parse('2026-08-13T18:01:00Z');
    expect(liveMarketForAsset(markets, 'BTC', now)?.ticker).toBe('KXBTC15M-NOW');
    expect(liveMarketForAsset(markets, 'eth', now)?.ticker).toBe('KXETH15M-NOW');
  });

  it('lists coins without depending on a native select', () => {
    expect(uniqueAssets(markets)).toEqual(['BTC', 'ETH', 'SOL']);
    expect(assetOfTicker(markets, 'KXSOL15M-NOW')).toBe('SOL');
  });

  it('does not snap the optimistic pick back to the stale snapshot ticker', () => {
    expect(displayedTicker('KXBTC15M-OLD', 'KXETH15M-NOW', true)).toBe('KXETH15M-NOW');
    expect(displayedTicker('KXETH15M-NOW', 'KXETH15M-NOW', false)).toBe('KXETH15M-NOW');
    expect(displayedTicker('KXBTC15M-OLD', '', false)).toBe('KXBTC15M-OLD');
  });
});
