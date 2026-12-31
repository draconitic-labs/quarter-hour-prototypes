<script lang="ts">
  import { cents, type SideOutlook } from './cues';

  let {
    yesBuy,
    yesSell,
    noBuy,
    noSell,
    yesCue,
    noCue,
    yesCueLabel,
    noCueLabel,
    yesOutlook,
    noOutlook,
  }: {
    yesBuy: number | null | undefined;
    yesSell: number | null | undefined;
    noBuy: number | null | undefined;
    noSell: number | null | undefined;
    yesCue: string;
    noCue: string;
    yesCueLabel: string;
    noCueLabel: string;
    yesOutlook: SideOutlook;
    noOutlook: SideOutlook;
  } = $props();

  const price = (n: number | null | undefined) => cents(n) ?? '—';
</script>

<div class="side-cards">
  <article class="side-card yes cue-{yesCue}">
    <header>
      <span>YES</span>
      <strong class="cue">{yesCueLabel}</strong>
    </header>
    <div class="outlook {yesOutlook.dir}">
      <i>{yesOutlook.arrow}</i>
      <span>{yesOutlook.label}</span>
    </div>
    <div class="side-prices">
      <div class:hot={yesCue === 'buy'}>
        <em>BUY</em>
        <b>{price(yesBuy)}</b>
      </div>
      <div class:hot={yesCue === 'sell'}>
        <em>SELL</em>
        <b>{price(yesSell)}</b>
      </div>
    </div>
  </article>
  <article class="side-card no cue-{noCue}">
    <header>
      <span>NO</span>
      <strong class="cue">{noCueLabel}</strong>
    </header>
    <div class="outlook {noOutlook.dir}">
      <i>{noOutlook.arrow}</i>
      <span>{noOutlook.label}</span>
    </div>
    <div class="side-prices">
      <div class:hot={noCue === 'buy'}>
        <em>BUY</em>
        <b>{price(noBuy)}</b>
      </div>
      <div class:hot={noCue === 'sell'}>
        <em>SELL</em>
        <b>{price(noSell)}</b>
      </div>
    </div>
  </article>
</div>
