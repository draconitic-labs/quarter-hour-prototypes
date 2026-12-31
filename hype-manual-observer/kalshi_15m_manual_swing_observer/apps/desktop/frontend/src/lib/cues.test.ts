import { describe, expect, it } from 'vitest';
import { cents, directive, sideOutlooks, tokenClass } from './cues';
import { ALL_ACTIONS } from './theme';

describe('side outlooks', () => {
  it('gives every advisory action an outlook for both sides', () => {
    for (const action of ALL_ACTIONS) {
      const { yes, no } = sideOutlooks(action);
      expect(['rise', 'drop', 'turn', 'flat']).toContain(yes.dir);
      expect(['rise', 'drop', 'turn', 'flat']).toContain(no.dir);
      expect(yes.label.length).toBeGreaterThan(0);
      expect(no.label.length).toBeGreaterThan(0);
    }
  });

  it('shows NO about to rise before a NO entry (buy low)', () => {
    const { yes, no } = sideOutlooks('no_entry_favorable');
    expect(no.dir).toBe('rise');
    expect(no.label).toContain('BUY LOW');
    expect(yes.dir).toBe('drop');
  });

  it('shows NO about to drop when NO profit should be taken (sell high)', () => {
    const { no } = sideOutlooks('take_no_profit');
    expect(no.dir).toBe('drop');
    expect(no.label).toContain('SELL HIGH');
  });

  it('mirrors the YES side symmetrically', () => {
    expect(sideOutlooks('yes_entry_favorable').yes.dir).toBe('rise');
    expect(sideOutlooks('take_yes_profit').yes.dir).toBe('drop');
    expect(sideOutlooks('ride_yes').yes.dir).toBe('rise');
    expect(sideOutlooks('ride_yes').no.dir).toBe('drop');
  });

  it('marks flips as the leaving side dropping and entering side rising', () => {
    const flip = sideOutlooks('prepare_flip_to_no');
    expect(flip.yes.dir).toBe('drop');
    expect(flip.no.dir).toBe('rise');
  });

  it('stays flat when there is no evidence', () => {
    const { yes, no } = sideOutlooks('insufficient_evidence');
    expect(yes.dir).toBe('flat');
    expect(no.dir).toBe('flat');
  });
});

describe('directive', () => {
  const base = { yesCueLabel: 'WAIT', noCueLabel: 'WAIT', yesBuy: 0.79, yesSell: 0.77, noBuy: 0.2, noSell: 0.19 };

  it('names the side and price for a buy call', () => {
    const result = directive({ ...base, yesCue: 'idle', noCue: 'buy' });
    expect(result.kind).toBe('buy');
    expect(result.main).toBe('BUY NO · 20¢');
  });

  it('names the side and price for a sell call', () => {
    const result = directive({ ...base, yesCue: 'sell', noCue: 'idle' });
    expect(result.kind).toBe('sell');
    expect(result.main).toBe('SELL YES · 77¢');
  });

  it('spells out a flip as one transition', () => {
    const result = directive({ ...base, yesCue: 'sell', noCue: 'buy' });
    expect(result.kind).toBe('flip');
    expect(result.main).toBe('SELL YES → BUY NO · 20¢');
  });

  it('falls back to the hold label and then stand by', () => {
    expect(directive({ ...base, yesCue: 'hold', noCue: 'idle', yesCueLabel: 'HOLD YES' }).main).toBe('HOLD YES');
    expect(directive({ ...base, yesCue: 'idle', noCue: 'idle' })).toEqual({ kind: 'wait', main: 'STAND BY' });
  });

  it('omits the price when it is unavailable', () => {
    const result = directive({ ...base, yesCue: 'idle', noCue: 'buy', noBuy: null });
    expect(result.main).toBe('BUY NO');
  });
});

describe('display helpers', () => {
  it('formats cents and hides empty prices', () => {
    expect(cents(0.2)).toBe('20¢');
    expect(cents(0)).toBeNull();
    expect(cents(null)).toBeNull();
  });

  it('colors buy/sell/yes/no tokens and dims the rest', () => {
    expect(tokenClass('BUY')).toBe('tok-buy');
    expect(tokenClass('SELL')).toBe('tok-sell');
    expect(tokenClass('YES')).toBe('tok-yes');
    expect(tokenClass('NO')).toBe('tok-no');
    expect(tokenClass('20¢')).toBe('tok-dim');
  });
});
