<script lang="ts">
  import { tokenClass, type Directive } from './cues';

  let {
    label,
    strength,
    ageMs,
    reasons,
    directive,
  }: {
    label: string;
    strength: number;
    ageMs: number;
    reasons: string[];
    directive: Directive;
  } = $props();

  const tokens = $derived(directive.main.split(' '));
  const pct = $derived(Math.round(strength * 100));
</script>

<section class="action-banner kind-{directive.kind}" aria-live="polite">
  <div class="banner-top">
    <span class="signal-kicker">MANUAL CALL</span>
    <span class="signal-age">{(ageMs / 1000).toFixed(1)}s on this call</span>
  </div>
  <div class="directive">
    {#each tokens as token, i (i)}<span class={tokenClass(token)}>{token}</span>{/each}
  </div>
  <div class="action-sub">{label}</div>
  <div class="meter" role="img" aria-label="{pct}% conviction">
    <div class="meter-track"><i style={`width:${pct}%`}></i></div>
    <em>{pct}% conviction</em>
  </div>
  <div class="reason-row">
    {#each reasons.slice(0, 2) as reason}
      <span>{reason}</span>
    {/each}
  </div>
</section>
