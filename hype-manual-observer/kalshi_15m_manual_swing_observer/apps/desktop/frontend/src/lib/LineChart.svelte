<script lang="ts">
  import { onMount } from 'svelte';
  import {
    createChart,
    ColorType,
    LineSeries,
    BaselineSeries,
    type IChartApi,
    type IPriceLine,
    type ISeriesApi,
  } from 'lightweight-charts';
  import type { CallMarker, Point } from './types';

  let {
    series,
    height = 280,
    reference,
    referenceLabel = 'TARGET',
    markers = [],
    fromTime,
    toTime,
    provenance,
    resetKey = '',
  }: {
    series: { name: string; data: Point[]; lineWidth?: number; color?: string; baseline?: boolean }[];
    height?: number;
    reference?: number | null;
    referenceLabel?: string;
    markers?: CallMarker[];
    fromTime?: number;
    toTime?: number;
    provenance?: string;
    resetKey?: string;
  } = $props();

  let host: HTMLDivElement;
  let chart: IChartApi;
  let lines: ISeriesApi<'Line' | 'Baseline'>[] = [];
  let referenceLine: IPriceLine | undefined;
  let appliedKey = '';
  let fittedKey = '';
  const palette = ['#5cffc0', '#6aa7ff', '#f5c96a', '#ff5d7a', '#c084fc'];

  onMount(() => {
    chart = createChart(host, {
      height,
      autoSize: true,
      layout: { background: { type: ColorType.Solid, color: 'transparent' }, textColor: '#9ca9bb' },
      grid: { vertLines: { color: 'rgba(255,255,255,.04)' }, horzLines: { color: 'rgba(255,255,255,.04)' } },
      rightPriceScale: { borderColor: 'rgba(255,255,255,.09)' },
      timeScale: { borderColor: 'rgba(255,255,255,.09)', timeVisible: true, secondsVisible: true },
      localization: {
        timeFormatter: (time: number) => {
          const date = new Date(time * 1000);
          return date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
        },
      },
    });
    return () => chart.remove();
  });

  $effect(() => {
    if (!chart) return;
    const current = series;
    if (resetKey && resetKey !== appliedKey) {
      appliedKey = resetKey;
      fittedKey = '';
      for (const line of lines) chart.removeSeries(line);
      lines = [];
      referenceLine = undefined;
    }
    while (lines.length < current.length) {
      const index = lines.length;
      const useBaseline = Boolean(current[index].baseline && reference != null);
      const includeReference = reference != null && Number.isFinite(reference);
      const scaleWithTarget = includeReference
        ? {
            autoscaleInfoProvider: (base: () => { priceRange: { minValue: number; maxValue: number } | null } | null) => {
              const native = base();
              const target = reference as number;
              if (!native?.priceRange) return native;
              return {
                ...native,
                priceRange: {
                  minValue: Math.min(native.priceRange.minValue, target),
                  maxValue: Math.max(native.priceRange.maxValue, target),
                },
              };
            },
          }
        : {};
      lines.push(
        useBaseline
          ? chart.addSeries(BaselineSeries, {
              baseValue: { type: 'price', price: reference ?? 0 },
              topLineColor: '#5cffc0',
              bottomLineColor: '#ff5d7a',
              topFillColor1: 'rgba(92,255,192,0.28)',
              topFillColor2: 'rgba(92,255,192,0.02)',
              bottomFillColor1: 'rgba(255,93,122,0.28)',
              bottomFillColor2: 'rgba(255,93,122,0.02)',
              lineWidth: (current[index].lineWidth ?? 3) as any,
              lastValueVisible: true,
              priceLineVisible: false,
              title: current[index].name.toUpperCase(),
              ...scaleWithTarget,
            })
          : chart.addSeries(LineSeries, {
              lineWidth: (current[index].lineWidth ?? 2) as any,
              color: current[index].color ?? palette[index % palette.length],
              lastValueVisible: index === 0,
              priceLineVisible: false,
              title: current[index].name.toUpperCase(),
              ...scaleWithTarget,
            }),
      );
    }
    current.forEach((item, index) => {
      const data = uniqueTimes(item.data);
      lines[index].setData(data as any);
      if (index === 0 && 'setMarkers' in lines[index]) {
        (lines[index] as any).setMarkers(
          markers.map((marker) => ({
            time: marker.time_unix,
            position: marker.kind === 'exit' || marker.kind === 'flip' ? 'aboveBar' : 'belowBar',
            color: marker.kind === 'entry' ? '#5cffc0' : marker.kind === 'exit' ? '#ffc44a' : '#c084fc',
            shape: marker.kind === 'entry' ? 'arrowUp' : marker.kind === 'exit' ? 'arrowDown' : 'circle',
            text: marker.label,
          })),
        );
      }
    });
    if (reference != null && Number.isFinite(reference) && lines[0]) {
      const options = {
        price: reference,
        color: '#f5c96a',
        lineWidth: 2 as const,
        lineStyle: 2,
        axisLabelVisible: true,
        title: referenceLabel,
      };
      if (referenceLine) referenceLine.applyOptions(options);
      else referenceLine = lines[0].createPriceLine(options);
    }
    if (resetKey && resetKey !== fittedKey && current.some((item) => item.data.length > 1)) {
      fittedKey = resetKey;
      chart.timeScale().fitContent();
    } else if (!resetKey && fromTime && toTime && toTime > fromTime) {
      chart.timeScale().setVisibleRange({ from: fromTime as any, to: toTime as any });
    }
  });

  function uniqueTimes(data: Point[]): Point[] {
    const latestByTime = new Map<number, Point>();
    for (const point of data) {
      if (Number.isFinite(point.time)) latestByTime.set(point.time, point);
    }
    return [...latestByTime.values()].sort((left, right) => left.time - right.time);
  }
</script>

<div class="line-chart" bind:this={host} data-reference-count={reference != null ? 1 : 0} data-provenance={provenance ?? ''}></div>
