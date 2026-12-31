#![forbid(unsafe_code)]

use oracle_core::{is_execution_control_event, Engine, Event, ExecutionMode, Wal};
use oracle_strategy::EngineStrategy;
use std::env;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::Path;

#[derive(Debug)]
struct Args {
    input: String,
    output: String,
    intent_output: Option<String>,
    event_wal: Option<String>,
    intent_wal: Option<String>,
    ticker: String,
    execution_mode: ExecutionMode,
    max_position: f64,
    minimum_expression: f64,
    fee_rate: f64,
    paper_slippage: f64,
    max_predicted_odds_move: f64,
    edge_scale: f64,
    extra_execution_cost: f64,
    allow_noncausal_teacher_events: bool,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            input: String::new(),
            output: "-".to_owned(),
            intent_output: None,
            event_wal: None,
            intent_wal: None,
            ticker: "KXSOL".to_owned(),
            execution_mode: ExecutionMode::Paper,
            max_position: 10.0,
            minimum_expression: 0.0,
            fee_rate: 0.0,
            paper_slippage: 0.001,
            max_predicted_odds_move: 0.28,
            edge_scale: 0.025,
            extra_execution_cost: 0.0,
            allow_noncausal_teacher_events: false,
        }
    }
}

fn usage() -> &'static str {
    "oracle-app --replay FILE|- --out FILE|- [--intent-out FILE] [--wal FILE] \
     [--intent-wal FILE] [--market-ticker TICKER] [--execution-mode paper|reconciled] \
     [--max-position N] [--minimum-expression N] [--fee-rate N] [--paper-slippage N] \
     [--max-predicted-odds-move N] [--edge-scale N] [--extra-execution-cost N] \
     [--allow-noncausal-teacher-events]"
}

fn next_value<I>(arguments: &mut I, flag: &str) -> Result<String, String>
where
    I: Iterator<Item = String>,
{
    arguments
        .next()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn parse_number<I>(arguments: &mut I, flag: &str) -> Result<f64, String>
where
    I: Iterator<Item = String>,
{
    next_value(arguments, flag)?
        .parse::<f64>()
        .map_err(|_| format!("invalid number for {flag}"))
}

fn parse_args() -> Result<Args, String> {
    let mut output = Args::default();
    let mut arguments = env::args().skip(1);
    while let Some(flag) = arguments.next() {
        match flag.as_str() {
            "--replay" | "--input" => output.input = next_value(&mut arguments, &flag)?,
            "--out" => output.output = next_value(&mut arguments, &flag)?,
            "--intent-out" => output.intent_output = Some(next_value(&mut arguments, &flag)?),
            "--wal" => output.event_wal = Some(next_value(&mut arguments, &flag)?),
            "--intent-wal" => output.intent_wal = Some(next_value(&mut arguments, &flag)?),
            "--market-ticker" => output.ticker = next_value(&mut arguments, &flag)?,
            "--execution-mode" => {
                output.execution_mode = ExecutionMode::parse(&next_value(&mut arguments, &flag)?)?
            }
            "--max-position" => output.max_position = parse_number(&mut arguments, &flag)?,
            "--minimum-expression" => {
                output.minimum_expression = parse_number(&mut arguments, &flag)?
            }
            "--fee-rate" => output.fee_rate = parse_number(&mut arguments, &flag)?,
            "--paper-slippage" => output.paper_slippage = parse_number(&mut arguments, &flag)?,
            "--max-predicted-odds-move" => {
                output.max_predicted_odds_move = parse_number(&mut arguments, &flag)?
            }
            "--edge-scale" => output.edge_scale = parse_number(&mut arguments, &flag)?,
            "--extra-execution-cost" => {
                output.extra_execution_cost = parse_number(&mut arguments, &flag)?
            }
            "--allow-noncausal-teacher-events" => {
                output.allow_noncausal_teacher_events = true
            }
            "--help" | "-h" => {
                println!("{}", usage());
                std::process::exit(0);
            }
            _ => return Err(format!("unknown argument: {flag}\n{}", usage())),
        }
    }
    if output.input.is_empty() {
        return Err(format!("--replay is required\n{}", usage()));
    }
    if output.max_position <= 0.0 {
        return Err("--max-position must be positive".to_owned());
    }
    if !(0.0..=1.0).contains(&output.minimum_expression) {
        return Err("--minimum-expression must be inside [0,1]".to_owned());
    }
    if !(0.0 < output.max_predicted_odds_move && output.max_predicted_odds_move <= 1.0) {
        return Err("--max-predicted-odds-move must be inside (0,1]".to_owned());
    }
    if output.edge_scale <= 0.0 {
        return Err("--edge-scale must be positive".to_owned());
    }
    Ok(output)
}

fn open_reader(path: &str) -> io::Result<Box<dyn BufRead>> {
    if path == "-" {
        Ok(Box::new(BufReader::new(io::stdin())))
    } else {
        Ok(Box::new(BufReader::new(File::open(path)?)))
    }
}

fn create_parent(path: &str) -> io::Result<()> {
    if let Some(parent) = Path::new(path).parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    Ok(())
}

fn open_writer(path: &str) -> io::Result<Box<dyn Write>> {
    if path == "-" {
        Ok(Box::new(BufWriter::new(io::stdout())))
    } else {
        create_parent(path)?;
        Ok(Box::new(BufWriter::new(File::create(path)?)))
    }
}

fn optional_writer(path: Option<&str>) -> io::Result<Option<Box<dyn Write>>> {
    path.map(open_writer).transpose()
}

fn optional_wal(path: Option<&str>) -> io::Result<Option<Wal>> {
    path.map(Wal::open).transpose()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args().map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let mut input = open_reader(&args.input)?;
    let mut output = open_writer(&args.output)?;
    let mut intent_output = optional_writer(args.intent_output.as_deref())?;
    let mut event_wal = optional_wal(args.event_wal.as_deref())?;
    let mut intent_wal = optional_wal(args.intent_wal.as_deref())?;
    let mut engine = Engine::new(EngineStrategy::default(), args.ticker);
    engine.controller.execution_mode = args.execution_mode;
    engine.controller.max_position = args.max_position;
    engine.controller.minimum = args.minimum_expression;
    engine.controller.fee_rate = args.fee_rate;
    engine.controller.slippage = args.paper_slippage;
    engine.odds.config.max_predicted_odds_move = args.max_predicted_odds_move;
    engine.odds.config.edge_scale = args.edge_scale;
    engine.odds.config.extra_cost = args.extra_execution_cost;
    engine.allow_noncausal_teacher_events = args.allow_noncausal_teacher_events;

    writeln!(
        output,
        "seq\trecv_ns\tevent_kind\texecution_control\tteacher_blocked\ttarget\t\
         raw_strategy_target\tconfidence\tscore\texhaustion\treversal\tresumed_leg\t\
         predicted_yes_bid\tpredicted_no_bid\tyes_edge\tno_edge\tleader_residual\t\
         boundary_sensitivity\tyes_qty\tno_qty\tprojected_yes_qty\tprojected_no_qty\t\
         realized_pnl\treconciliation_epoch\tintent_count"
    )?;

    let mut line = String::new();
    loop {
        line.clear();
        if input.read_line(&mut line)? == 0 {
            break;
        }
        let record = line.trim_end_matches(&['\r', '\n'][..]);
        if record.is_empty() || record.starts_with('#') {
            continue;
        }
        let event = Event::parse(record)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if let Some(wal) = event_wal.as_mut() {
            wal.append(record)?;
        }

        let execution_control = is_execution_control_event(&event);
        let teacher_blocked = event.get("kind") == Some("teacher_target")
            && !engine.allow_noncausal_teacher_events;
        let event_kind = event.string("kind", "unknown");
        let (signal, intents) = engine.on_event(&event);
        let raw_strategy_target = signal
            .diagnostics
            .get("raw_strategy_target")
            .copied()
            .unwrap_or(signal.target);
        writeln!(
            output,
            "{}\t{}\t{}\t{}\t{}\t{:.12}\t{:.12}\t{:.12}\t{:.12}\t{:.12}\t\
             {:.12}\t{:.12}\t{:.12}\t{:.12}\t{:.12}\t{:.12}\t{:.12}\t{:.12}\t\
             {:.12}\t{:.12}\t{:.12}\t{:.12}\t{:.12}\t{}\t{}",
            event.integer("seq", engine.state.event_count),
            engine.state.recv_ns,
            event_kind,
            if execution_control { 1 } else { 0 },
            if teacher_blocked { 1 } else { 0 },
            signal.target,
            raw_strategy_target,
            signal.confidence,
            signal.score,
            signal.exhaustion,
            signal.reversal,
            signal.resumed,
            signal.predicted_yes_bid,
            signal.predicted_no_bid,
            signal.yes_edge,
            signal.no_edge,
            signal.leader_residual,
            signal.boundary_sensitivity,
            engine.controller.inventory.yes,
            engine.controller.inventory.no,
            engine.controller.projected_yes(),
            engine.controller.projected_no(),
            engine.controller.inventory.realized,
            engine.controller.reconciliation_epoch(),
            intents.len(),
        )?;

        for intent in intents {
            let serialized = intent.event().serialize();
            if let Some(writer) = intent_output.as_mut() {
                writeln!(writer, "{serialized}")?;
            }
            if let Some(wal) = intent_wal.as_mut() {
                wal.append(&serialized)?;
            }
        }
    }

    output.flush()?;
    if let Some(writer) = intent_output.as_mut() {
        writer.flush()?;
    }
    Ok(())
}
