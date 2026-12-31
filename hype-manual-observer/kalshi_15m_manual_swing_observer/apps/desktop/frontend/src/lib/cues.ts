import type { AdvisoryAction } from './types';

// Presentation layer over the stabilized advisory: what each side's PRICE is
// expected to do next, and the single manual directive for right now.
// The verb cues themselves stay authoritative in Rust (snapshot.rs side_cues).

export type OutlookDir = 'rise' | 'drop' | 'turn' | 'flat';

export interface SideOutlook {
  dir: OutlookDir;
  arrow: string;
  label: string;
}

export interface Directive {
  kind: 'buy' | 'sell' | 'flip' | 'hold' | 'wait';
  main: string;
}

const ARROWS: Record<OutlookDir, string> = {
  rise: '↗',
  drop: '↘',
  turn: '↷',
  flat: '→',
};

const o = (dir: OutlookDir, label: string): SideOutlook => ({ dir, arrow: ARROWS[dir], label });

export function sideOutlooks(action: AdvisoryAction | string | undefined): {
  yes: SideOutlook;
  no: SideOutlook;
} {
  switch (action) {
    case 'yes_leg_forming':
      return { yes: o('rise', 'RISE BUILDING'), no: o('drop', 'DRIFTING DOWN') };
    case 'yes_entry_favorable':
      return { yes: o('rise', 'RISE EXPECTED · BUY LOW'), no: o('drop', 'DROP EXPECTED') };
    case 'ride_yes':
      return { yes: o('rise', 'STILL CLIMBING'), no: o('drop', 'STILL SLIPPING') };
    case 'take_yes_profit':
      return { yes: o('drop', 'DROP AHEAD · SELL HIGH'), no: o('turn', 'TURN BREWING') };
    case 'prepare_flip_to_no':
      return { yes: o('drop', 'DROP STARTING · EXIT'), no: o('rise', 'RISE STARTING · BUY LOW') };
    case 'no_leg_forming':
      return { yes: o('drop', 'DRIFTING DOWN'), no: o('rise', 'RISE BUILDING') };
    case 'no_entry_favorable':
      return { yes: o('drop', 'DROP EXPECTED'), no: o('rise', 'RISE EXPECTED · BUY LOW') };
    case 'ride_no':
      return { yes: o('drop', 'STILL SLIPPING'), no: o('rise', 'STILL CLIMBING') };
    case 'take_no_profit':
      return { yes: o('turn', 'TURN BREWING'), no: o('drop', 'DROP AHEAD · SELL HIGH') };
    case 'prepare_flip_to_yes':
      return { yes: o('rise', 'RISE STARTING · BUY LOW'), no: o('drop', 'DROP STARTING · EXIT') };
    case 'reversal_developing':
      return { yes: o('turn', 'TURN FORMING'), no: o('turn', 'TURN FORMING') };
    case 'hold_current_thesis':
      return { yes: o('flat', 'NO NEW EDGE'), no: o('flat', 'NO NEW EDGE') };
    case 'source_recovery':
      return { yes: o('flat', 'FEED RECOVERING'), no: o('flat', 'FEED RECOVERING') };
    default:
      return { yes: o('flat', 'AWAITING EVIDENCE'), no: o('flat', 'AWAITING EVIDENCE') };
  }
}

export const cents = (n: number | null | undefined): string | null => {
  if (n == null || !Number.isFinite(n)) return null;
  const value = Math.round(n * 100);
  return value > 0 ? `${value}¢` : null;
};

export function directive(view: {
  yesCue: string;
  noCue: string;
  yesCueLabel: string;
  noCueLabel: string;
  yesBuy?: number | null;
  yesSell?: number | null;
  noBuy?: number | null;
  noSell?: number | null;
}): Directive {
  const px = (n?: number | null) => {
    const c = cents(n);
    return c ? ` · ${c}` : '';
  };
  if (view.yesCue === 'sell' && view.noCue === 'buy') {
    return { kind: 'flip', main: `SELL YES → BUY NO${px(view.noBuy)}` };
  }
  if (view.noCue === 'sell' && view.yesCue === 'buy') {
    return { kind: 'flip', main: `SELL NO → BUY YES${px(view.yesBuy)}` };
  }
  if (view.yesCue === 'buy') return { kind: 'buy', main: `BUY YES${px(view.yesBuy)}` };
  if (view.noCue === 'buy') return { kind: 'buy', main: `BUY NO${px(view.noBuy)}` };
  if (view.yesCue === 'sell') return { kind: 'sell', main: `SELL YES${px(view.yesSell)}` };
  if (view.noCue === 'sell') return { kind: 'sell', main: `SELL NO${px(view.noSell)}` };
  if (view.yesCue === 'hold') return { kind: 'hold', main: view.yesCueLabel };
  if (view.noCue === 'hold') return { kind: 'hold', main: view.noCueLabel };
  return { kind: 'wait', main: 'STAND BY' };
}

export function tokenClass(token: string): string {
  if (token === 'BUY') return 'tok-buy';
  if (token === 'SELL') return 'tok-sell';
  if (token === 'YES') return 'tok-yes';
  if (token === 'NO') return 'tok-no';
  return 'tok-dim';
}
