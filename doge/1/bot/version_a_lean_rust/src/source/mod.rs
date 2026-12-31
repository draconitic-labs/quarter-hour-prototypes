use crate::{types::{EventKind, MarketEvent, Side, SourceId}, util::monotonic_ns};
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use http::{HeaderName, HeaderValue, Request};
use serde_json::{json, Value};
use std::{collections::HashMap, time::Duration};
use tokio::{sync::mpsc, time::sleep};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

pub fn subscriptions(source: SourceId, market_ticker: &str) -> Vec<String> {
    match source {
        SourceId::Coinbase => vec![
            json!({"type":"subscribe","product_ids":["DOGE-USD"],"channel":"level2"}).to_string(),
            json!({"type":"subscribe","product_ids":["DOGE-USD"],"channel":"market_trades"}).to_string(),
            json!({"type":"subscribe","channel":"heartbeats"}).to_string()],
        SourceId::Gemini => vec![json!({"id":"doge-public","method":"SUBSCRIBE","params":["dogeusd@bookTicker","dogeusd@depth@100ms","dogeusd@trade"]}).to_string()],
        SourceId::Kraken => vec![
            json!({"method":"subscribe","params":{"channel":"book","symbol":["DOGE/USD"],"depth":25,"snapshot":true},"req_id":1}).to_string(),
            json!({"method":"subscribe","params":{"channel":"trade","symbol":["DOGE/USD"],"snapshot":false},"req_id":2}).to_string()],
        SourceId::BinanceFutures => vec![json!({"method":"SUBSCRIBE","params":["dogeusdt@bookTicker","dogeusdt@aggTrade","dogeusdt@forceOrder"],"id":"doge-perp"}).to_string()],
        SourceId::Bybit => vec![json!({"op":"subscribe","args":["orderbook.50.DOGEUSDT","publicTrade.DOGEUSDT","allLiquidation.DOGEUSDT"]}).to_string()],
        SourceId::Kalshi if !market_ticker.is_empty() => vec![json!({"id":1,"cmd":"subscribe","params":{"channels":["orderbook_delta","trade","fill","order_group_updates"],"market_tickers":[market_ticker]}}).to_string()],
        SourceId::CfOfficial => vec![json!({"id":2,"cmd":"subscribe","params":{"channels":["cfbenchmarks_value"],"index_ids":["DOGEUSD_RTI"]}}).to_string()],
        _ => Vec::new(),
    }
}

pub async fn run_websocket(source: SourceId, url: String, market_ticker: String,
                           headers: HashMap<String,String>, sender: mpsc::Sender<MarketEvent>,
                           cancel: CancellationToken) -> Result<()> {
    let mut backoff = Duration::from_millis(100);
    while !cancel.is_cancelled() {
        let request = make_request(&url, &headers)?;
        match connect_async(request).await {
            Ok((mut socket, _)) => {
                backoff = Duration::from_millis(100);
                for subscription in subscriptions(source, &market_ticker) {
                    socket.send(Message::Text(subscription.into())).await?;
                }
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => { let _ = socket.close(None).await; return Ok(()); }
                        message = socket.next() => match message {
                            Some(Ok(Message::Text(text))) => {
                                let arrival = monotonic_ns();
                                for event in parse(source, &text, arrival) { sender.send(event).await.context("source event channel closed")?; }
                            }
                            Some(Ok(Message::Ping(payload))) => { socket.send(Message::Pong(payload)).await?; }
                            Some(Ok(Message::Close(_))) | None => break,
                            Some(Err(_)) => break,
                            _ => {}
                        }
                    }
                }
            }
            Err(_) => {}
        }
        tokio::select! { _ = cancel.cancelled() => break, _ = sleep(backoff) => {} }
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
    Ok(())
}

pub async fn run_pyth_sse(url: String, token: String, sender: mpsc::Sender<MarketEvent>,
                          cancel: CancellationToken) -> Result<()> {
    let client = reqwest::Client::builder().http2_adaptive_window(true).tcp_keepalive(Duration::from_secs(30)).build()?;
    let mut backoff = Duration::from_millis(200);
    while !cancel.is_cancelled() {
        let resolved_url = match resolve_pyth_stream_url(&client, &url, &token).await {
            Ok(value) => value,
            Err(_) => {
                tokio::select! { _ = cancel.cancelled() => break, _ = sleep(backoff) => {} }
                backoff = (backoff * 2).min(Duration::from_secs(5));
                continue;
            }
        };
        let mut request = client.get(&resolved_url).header("accept", "text/event-stream");
        if !token.is_empty() { request = request.bearer_auth(&token); }
        if let Ok(response) = request.send().await {
            if response.status().is_success() {
                backoff = Duration::from_millis(200);
                let mut bytes = response.bytes_stream(); let mut buffer = String::new();
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => return Ok(()),
                        chunk = bytes.next() => match chunk {
                            Some(Ok(chunk)) => {
                                buffer.push_str(&String::from_utf8_lossy(&chunk));
                                while let Some(newline) = buffer.find('\n') {
                                    let mut line = buffer.drain(..=newline).collect::<String>();
                                    let trimmed_length = line.trim_end_matches(|c| c == '\r' || c == '\n').len();
                                    line.truncate(trimmed_length);
                                    if let Some(payload)=line.strip_prefix("data:") {
                                        let arrival=monotonic_ns();
                                        for event in parse(SourceId::Pyth,payload.trim(),arrival){sender.send(event).await?;}
                                    }
                                }
                            }
                            _ => break,
                        }
                    }
                }
            }
        }
        tokio::select! { _ = cancel.cancelled() => break, _ = sleep(backoff) => {} }
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
    Ok(())
}


async fn resolve_pyth_stream_url(client: &reqwest::Client, configured: &str,
                                 token: &str) -> Result<String> {
    if configured.contains("/v2/updates/price/stream") && configured.contains("ids") {
        return Ok(configured.to_owned());
    }
    let base = configured.trim_end_matches('/');
    let discovery = format!("{base}/v2/price_feeds?query=Crypto.DOGE%2FUSD");
    let mut request = client.get(discovery);
    if !token.is_empty() { request = request.bearer_auth(token); }
    let response = request.send().await?.error_for_status()?;
    let feeds = response.json::<Value>().await?;
    let entries = feeds.as_array().context("Pyth price-feed discovery did not return an array")?;
    let feed = entries.iter().find(|entry| {
        let attributes = entry.get("attributes").unwrap_or(entry);
        ["symbol", "display_symbol", "generic_symbol"]
            .iter()
            .filter_map(|key| attributes.get(*key).and_then(Value::as_str))
            .any(|value| value.eq_ignore_ascii_case("Crypto.DOGE/USD") ||
                         value.eq_ignore_ascii_case("DOGE/USD"))
    }).or_else(|| entries.first()).context("Pyth did not return a DOGE/USD feed")?;
    let id = feed.get("id").and_then(Value::as_str)
        .or_else(|| feed.get("price_feed_id").and_then(Value::as_str))
        .context("Pyth DOGE/USD feed response has no feed identifier")?;
    Ok(format!("{base}/v2/updates/price/stream?ids%5B%5D={id}&parsed=true"))
}

fn make_request(url: &str, headers: &HashMap<String,String>) -> Result<Request<()>> {
    let mut request = Request::builder().uri(url).header("user-agent", "doge-lean-forecaster/0.1");
    for (key, value) in headers {
        request = request.header(HeaderName::from_bytes(key.as_bytes())?, HeaderValue::from_str(value)?);
    }
    Ok(request.body(())?)
}

pub fn parse(source: SourceId, payload: &str, arrival_ns: u64) -> Vec<MarketEvent> {
    let Ok(value) = serde_json::from_str::<Value>(payload) else { return Vec::new(); };
    match source {
        SourceId::Coinbase => coinbase(&value, arrival_ns),
        SourceId::Gemini => gemini(&value, arrival_ns),
        SourceId::Kraken => kraken(&value, arrival_ns),
        SourceId::BinanceFutures => binance(&value, arrival_ns),
        SourceId::Bybit => bybit(&value, arrival_ns),
        SourceId::Pyth => pyth(&value, arrival_ns),
        SourceId::Kalshi | SourceId::CfOfficial => kalshi(&value, arrival_ns),
    }
}

fn number(value: Option<&Value>) -> f64 { value.and_then(|v|v.as_f64().or_else(||v.as_str()?.parse().ok())).unwrap_or(0.0) }
fn integer(value: Option<&Value>) -> u64 { value.and_then(|v|v.as_u64().or_else(||v.as_str()?.parse().ok())).unwrap_or(0) }
fn event(source:SourceId,kind:EventKind,arrival:u64,source_ns:u64,sequence:u64,side:Side,price:f64,quantity:f64,aux_price:f64,aux_quantity:f64)->MarketEvent{MarketEvent{source,kind,arrival_ns:arrival,source_ns,sequence,side,price,quantity,auxiliary_price:aux_price,auxiliary_quantity:aux_quantity,negative_delta:false}}
fn parse_levels(source:SourceId,side:Side,levels:&Value,arrival:u64,source_ns:u64,sequence:u64,out:&mut Vec<MarketEvent>){if let Some(entries)=levels.as_array(){for level in entries{let(p,q)=if let Some(a)=level.as_array(){(number(a.first()),number(a.get(1)))}else{(number(level.get("price").or_else(||level.get("px"))),number(level.get("qty").or_else(||level.get("quantity")).or_else(||level.get("size"))))};if p>0.0&&q>=0.0{out.push(event(source,EventKind::BookLevel,arrival,source_ns,sequence,side,p,q,0.0,0.0));}}}}
fn coinbase(v:&Value,arrival:u64)->Vec<MarketEvent>{let mut out=Vec::new();let sequence=integer(v.get("sequence_num"));if v.get("channel").and_then(Value::as_str)==Some("heartbeats"){out.push(event(SourceId::Coinbase,EventKind::Heartbeat,arrival,0,sequence,Side::Flat,0.0,0.0,0.0,0.0));return out;}for item in v.get("events").and_then(Value::as_array).into_iter().flatten(){if item.get("type").and_then(Value::as_str)==Some("snapshot"){out.push(event(SourceId::Coinbase,EventKind::ResetBook,arrival,0,sequence,Side::Flat,0.0,0.0,0.0,0.0));}for update in item.get("updates").and_then(Value::as_array).into_iter().flatten(){let side=if update.get("side").and_then(Value::as_str)==Some("bid"){Side::Yes}else{Side::No};out.push(event(SourceId::Coinbase,EventKind::BookLevel,arrival,0,sequence,side,number(update.get("price_level")),number(update.get("new_quantity")),0.0,0.0));}for trade in item.get("trades").and_then(Value::as_array).into_iter().flatten(){let taker=if trade.get("side").and_then(Value::as_str)==Some("BUY"){Side::No}else{Side::Yes};out.push(event(SourceId::Coinbase,EventKind::Trade,arrival,0,integer(trade.get("trade_id")),taker,number(trade.get("price")),number(trade.get("size")),0.0,0.0));}}out}
fn gemini(v:&Value,arrival:u64)->Vec<MarketEvent>{let mut out=Vec::new();let sequence=integer(v.get("u"));let source=integer(v.get("E"))*1_000_000;if v.get("b").is_some()&&v.get("a").is_some(){out.push(event(SourceId::Gemini,EventKind::BestBidOffer,arrival,source,sequence,Side::Flat,number(v.get("b")),number(v.get("B")),number(v.get("a")),number(v.get("A"))));}if v.get("e").and_then(Value::as_str)==Some("trade")||v.get("t").is_some(){let maker=v.get("m").and_then(Value::as_bool).unwrap_or(false);out.push(event(SourceId::Gemini,EventKind::Trade,arrival,source,integer(v.get("t")),if maker{Side::No}else{Side::Yes},number(v.get("p").or_else(||v.get("price"))),number(v.get("q").or_else(||v.get("quantity"))),0.0,0.0));}parse_levels(SourceId::Gemini,Side::Yes,&v["bids"],arrival,source,sequence,&mut out);parse_levels(SourceId::Gemini,Side::No,&v["asks"],arrival,source,sequence,&mut out);out}
fn kraken(v:&Value,arrival:u64)->Vec<MarketEvent>{let mut out=Vec::new();let channel=v.get("channel").and_then(Value::as_str).unwrap_or_default();for item in v.get("data").and_then(Value::as_array).into_iter().flatten(){let sequence=integer(item.get("seq").or_else(||item.get("checksum")));if channel=="book"{if v.get("type").and_then(Value::as_str)==Some("snapshot"){out.push(event(SourceId::Kraken,EventKind::ResetBook,arrival,0,sequence,Side::Flat,0.0,0.0,0.0,0.0));}parse_levels(SourceId::Kraken,Side::Yes,&item["bids"],arrival,0,sequence,&mut out);parse_levels(SourceId::Kraken,Side::No,&item["asks"],arrival,0,sequence,&mut out);}else if channel=="trade"{out.push(event(SourceId::Kraken,EventKind::Trade,arrival,0,integer(item.get("trade_id")),if item.get("side").and_then(Value::as_str)==Some("buy"){Side::Yes}else{Side::No},number(item.get("price")),number(item.get("qty")),0.0,0.0));}}out}
fn binance(v:&Value,arrival:u64)->Vec<MarketEvent>{let v=v.get("data").unwrap_or(v);let event_type=v.get("e").and_then(Value::as_str).unwrap_or_default();let source=integer(v.get("E"))*1_000_000;let sequence=integer(v.get("u").or_else(||v.get("a")));match event_type{"bookTicker"=>vec![event(SourceId::BinanceFutures,EventKind::BestBidOffer,arrival,source,sequence,Side::Flat,number(v.get("b")),number(v.get("B")),number(v.get("a")),number(v.get("A")))],"aggTrade"=>vec![event(SourceId::BinanceFutures,EventKind::Trade,arrival,source,sequence,if v.get("m").and_then(Value::as_bool).unwrap_or(false){Side::No}else{Side::Yes},number(v.get("p")),number(v.get("q")),0.0,0.0)],_=>Vec::new()}}
fn bybit(v:&Value,arrival:u64)->Vec<MarketEvent>{let mut out=Vec::new();let topic=v.get("topic").and_then(Value::as_str).unwrap_or_default();if topic.starts_with("orderbook."){let data=&v["data"];let sequence=integer(data.get("seq").or_else(||data.get("u")));if v.get("type").and_then(Value::as_str)==Some("snapshot"){out.push(event(SourceId::Bybit,EventKind::ResetBook,arrival,0,sequence,Side::Flat,0.0,0.0,0.0,0.0));}parse_levels(SourceId::Bybit,Side::Yes,&data["b"],arrival,0,sequence,&mut out);parse_levels(SourceId::Bybit,Side::No,&data["a"],arrival,0,sequence,&mut out);}else if topic.starts_with("publicTrade."){for trade in v.get("data").and_then(Value::as_array).into_iter().flatten(){out.push(event(SourceId::Bybit,EventKind::Trade,arrival,integer(trade.get("T"))*1_000_000,integer(trade.get("i")),if trade.get("S").and_then(Value::as_str)==Some("Buy"){Side::Yes}else{Side::No},number(trade.get("p")),number(trade.get("v")),0.0,0.0));}}out}
fn pyth(v:&Value,arrival:u64)->Vec<MarketEvent>{let mut out=Vec::new();for item in v.get("parsed").and_then(Value::as_array).into_iter().flatten(){let price=&item["price"];let value=number(price.get("price"))*10_f64.powi(number(price.get("expo"))as i32);let publish=integer(price.get("publish_time"));if value>0.0{out.push(event(SourceId::Pyth,EventKind::Reference,arrival,publish*1_000_000_000,publish,Side::Flat,value,1.0,0.0,0.0));}}out}
fn kalshi(v:&Value,arrival:u64)->Vec<MarketEvent>{let mut out=Vec::new();let message=v.get("msg").unwrap_or(v);let sequence=integer(v.get("seq").or_else(||message.get("seq")));match v.get("type").and_then(Value::as_str).unwrap_or_default(){"orderbook_snapshot"=>{out.push(event(SourceId::Kalshi,EventKind::ResetBook,arrival,0,sequence,Side::Flat,0.0,0.0,0.0,0.0));for(pair,side)in[("yes_dollars",Side::Yes),("no_dollars",Side::No)]{for level in message.get(pair).and_then(Value::as_array).into_iter().flatten(){if let Some(a)=level.as_array(){out.push(event(SourceId::Kalshi,EventKind::KalshiLevel,arrival,0,sequence,side,number(a.first()),number(a.get(1)),0.0,0.0));}}}},"orderbook_delta"=>{let delta=number(message.get("delta_fp").or_else(||message.get("delta")));let mut e=event(SourceId::Kalshi,EventKind::KalshiLevel,arrival,0,sequence,if message.get("side").and_then(Value::as_str)==Some("yes"){Side::Yes}else{Side::No},number(message.get("price_dollars").or_else(||message.get("price"))),delta.abs(),0.0,0.0);e.negative_delta=delta<0.0;out.push(e)},"cfbenchmarks_value"=>out.push(event(SourceId::CfOfficial,EventKind::OfficialSample,arrival,integer(message.get("ts"))*1_000_000,sequence,Side::Flat,number(message.get("value").or_else(||message.get("price"))),1.0,0.0,0.0)),_=>{}}out}
