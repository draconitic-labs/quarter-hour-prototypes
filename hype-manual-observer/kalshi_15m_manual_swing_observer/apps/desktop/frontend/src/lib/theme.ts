import type { AdvisoryAction } from './types';

export function themeFor(
  action: AdvisoryAction | string | undefined,
  favorableSide?: string | null,
): string {
  if (!action) return 'theme-neutral';
  if (action === 'take_yes_profit' || action === 'take_no_profit') return 'theme-exit';
  if (
    action === 'prepare_flip_to_yes' ||
    action === 'prepare_flip_to_no' ||
    action === 'reversal_developing'
  ) {
    return 'theme-turn';
  }
  if (action === 'yes_leg_forming' || action === 'yes_entry_favorable' || action === 'ride_yes') {
    return 'theme-yes';
  }
  if (action === 'no_leg_forming' || action === 'no_entry_favorable' || action === 'ride_no') {
    return 'theme-no';
  }
  if (action === 'hold_current_thesis' && favorableSide === 'yes') return 'theme-yes';
  if (action === 'hold_current_thesis' && favorableSide === 'no') return 'theme-no';
  if (action === 'source_recovery' || action === 'insufficient_evidence') return 'theme-recovery';
  return 'theme-neutral';
}

export const ALL_ACTIONS: AdvisoryAction[] = [
  'yes_leg_forming',
  'yes_entry_favorable',
  'ride_yes',
  'take_yes_profit',
  'prepare_flip_to_no',
  'no_leg_forming',
  'no_entry_favorable',
  'ride_no',
  'take_no_profit',
  'prepare_flip_to_yes',
  'reversal_developing',
  'hold_current_thesis',
  'source_recovery',
  'insufficient_evidence',
];
