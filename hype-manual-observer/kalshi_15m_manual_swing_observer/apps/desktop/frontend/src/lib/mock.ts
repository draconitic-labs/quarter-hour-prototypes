import type { MarketSummary, ObserverView, Point } from './types';
export const markets:MarketSummary[]=[
  {ticker:'KXHYPE15M-26AUG121900-00',series_ticker:'KXHYPE15M',title:'HYPE Up or Down in 15 minutes?',close_time:new Date(Date.now()+7*60_000).toISOString(),asset:'hype',status:'open'},
  {ticker:'KXBTC15M-26AUG121900-00',series_ticker:'KXBTC15M',title:'Bitcoin Up or Down in 15 minutes?',close_time:new Date(Date.now()+7*60_000).toISOString(),asset:'bitcoin',status:'open'},
  {ticker:'KXSOL15M-26AUG121900-00',series_ticker:'KXSOL15M',title:'Solana Up or Down in 15 minutes?',close_time:new Date(Date.now()+7*60_000).toISOString(),asset:'solana',status:'open'},
];
function series(base:number, slope:number, wiggle:number, n=180):Point[]{const now=Math.floor(Date.now()/1000);return Array.from({length:n},(_,i)=>({time:now-n+i,value:base+slope*i+Math.sin(i/6)*wiggle+Math.sin(i/19)*wiggle*.6}));}
export function mockView(ticker=markets[0].ticker):ObserverView {
 const benchmark=series(40.214,0.00038,0.008); const reference=benchmark.map(p=>({time:p.time,value:40.2571}));
 const yes=series(.38,.00095,.018); const no=yes.map(p=>({time:p.time,value:1-p.value-.02}));
 return {generation:4,ticker,title:'HYPE Up or Down in 15 minutes?',asset:'HYPE',closeTime:new Date(Date.now()+7*60_000).toISOString(),timeRemainingMs:421000,
 action:'yes_entry_favorable',actionLabel:'YES ENTRY FAVORABLE',favorableSide:'yes',legState:'resumed_rise',broadBias:'rising',strength:.81,urgency:.73,signalAgeMs:3400,
 reasons:['Fast and short executable YES paths resumed after a failed turn-down attempt.','Native HYPE spot and perpetual flow agree with the renewed rise.','The YES ask remains inside the current local entry region.'],sourceQuality:.93,
 officialBenchmark:40.2438,publicReplica:40.2419,instantaneous:40.2438,priceSource:'official benchmark',openingReference:40.2571,projectedClosing:40.2644,requiredMean:40.2692,finalCount:null, completedTheses:[], callMarkers:[],
 yesBuy:.53,yesSell:.51,noBuy:.49,noSell:.47,evaluationQuantity:10,scales:[
 {name:'FAST',horizon_ms:750,direction:'rising',leg_state:'resumed_rise',continuation:.88,exhaustion:.16,turn_up:.72,turn_down:.08,source_quality:.95},
 {name:'SHORT',horizon_ms:3000,direction:'rising',leg_state:'rising_impulse',continuation:.76,exhaustion:.21,turn_up:.61,turn_down:.12,source_quality:.94},
 {name:'MEDIUM',horizon_ms:15000,direction:'rotational',leg_state:'pause',continuation:.34,exhaustion:.44,turn_up:.39,turn_down:.28,source_quality:.91},
 {name:'SLOW',horizon_ms:60000,direction:'rising',leg_state:'mature_rise',continuation:.58,exhaustion:.31,turn_up:.42,turn_down:.19,source_quality:.90}],
 health:[{source_id:'kalshi.orderbook',state:'healthy',event_age_ms:21},{source_id:'kalshi.cfbenchmarks_value',state:'healthy',event_age_ms:314},{source_id:'hyperliquid.hype_spot',state:'healthy',event_age_ms:17},{source_id:'bitstamp.hype',state:'healthy',event_age_ms:72},{source_id:'coinbase.hype',state:'healthy',event_age_ms:44},{source_id:'kraken.hype',state:'healthy',event_age_ms:61}],
 benchmarkPath:benchmark,replicaPath:benchmark.map(p=>({time:p.time,value:p.value-0.002})),yesPath:yes,noPath:no,nativePath:benchmark.map(p=>({time:p.time,value:p.value+0.004})),
 thesisState:'actionable',thesisId:'mock-thesis',rulesPrimary:'If the simple average of the sixty seconds of CF Benchmarks HYPEUSD_RTI before close is at least the opening sixty-second average, then the market resolves to Yes.',benchmarkId:'HYPEUSD_RTI',
 yesCue:'buy',noCue:'idle',yesCueLabel:'BUY YES',noCueLabel:'WAIT'};
}
