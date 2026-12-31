<script lang="ts">
  import type { SourceHealth } from './types';
  let { health }: { health: SourceHealth[] } = $props();
  const id = (x: SourceHealth) => {
    const raw = x.source_id as unknown;
    if (typeof raw === 'string') return raw;
    if (raw && typeof raw === 'object') {
      const rec = raw as Record<string, unknown>;
      if (typeof rec[0] === 'string') return rec[0];
      if (typeof rec.source_id === 'string') return rec.source_id;
    }
    return String(raw ?? 'unknown');
  };
</script>

<section class="panel health">
  <header>SOURCE HEALTH <span>{health.filter((x) => x.state === 'healthy').length}/{health.length} healthy</span></header>
  {#each health as source}
    <div class="health-row">
      <i class:good={source.state === 'healthy'}></i>
      <span>{id(source)}</span>
      <strong>{source.state}</strong>
      <small>{source.event_age_ms ?? '—'} ms</small>
    </div>
    {#if source.transport || source.time_basis || source.detail}
      <small class="health-meta">{source.transport ?? ''} {source.time_basis ? `· ${source.time_basis}` : ''} {source.detail ? `· ${source.detail}` : ''}</small>
    {/if}
  {/each}
</section>
