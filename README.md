# Quarter Hour Prototypes

The bots that came before [Harvest](https://github.com/draconitic-labs/quarter-hour-bot), all for Kalshi's 15-minute crypto markets. Each folder is a separate program with its own idea about when to be on YES and when to be on NO.

They're part of [Quarter Hour](https://flintglade.com/quarter-hour/), a free set of software and recordings for these markets.

| Folder | Coin | Idea |
|---|---|---|
| `bitcoin-engine` | Bitcoin | Always in the market, on one side or the other, by an amount that changes with the evidence. Rebuilds the settlement average from exchange prices and marks likely turning points |
| `dual-momentum-scalper` | Bitcoin | The same engine with exposure as a fraction from -1 to +1 and a stop when the loss budget is used |
| `solana/1` | Solana | Corrected transfer: how a move on the exchanges carries over to Kalshi's price, and when the two turn |
| `solana/2` | Solana | Hybrid slot: speed and acceleration of the on-chain price, measured by Solana slot |
| `solana/3` | Solana | Graph geometry: tension between trading routes across the on-chain pools |
| `solana/4` | Solana | Marked flow: bursts of buying, selling and liquidations on each venue, and their exhaustion |
| `solana/5` | Solana | Oracle imitation: 16 features with weights that adjust as prices arrive |
| `doge/1` | Dogecoin | Exchange prices to a settlement probability, then a trade when Kalshi's quote is far enough away. In Rust |
| `doge/2` | Dogecoin | The same job in C++ with the hot path in C, tuned to answer faster |
| `trading-bot-suite` | Several | One desktop program that runs 14 of these strategies from profiles, with a separate process that owns the orders |
| `hype-manual-observer` | HYPE | A read-only screen for trading by hand: signals from other exchanges, a recorder and a replay |
| `hype-high-risk` | HYPE | The first HYPE design, with a panel of specialist signals. Replay only, the order gateway was never written |
| `hype-dual-momentum` | HYPE | Momentum on the coin and on the contract together, with a desktop window |
| `hype-stake` | HYPE | Part of the version Harvest grew from, with stake sizing |

`systems/` in the Dogecoin folders is an earlier draft of the same bot.

## Run one

You need a current stable Rust toolchain. The window versions also need GTK 3 and WebKitGTK 4.1.

```sh
cd solana/1
cargo test
cargo run --release -- --help
```

These are kept as they were left, some in the middle of a change:

| Folder | With `cargo test` |
|---|---|
| `bitcoin-engine`, `trading-bot-suite`, `solana/1` to `5`, `hype-dual-momentum`, `hype-high-risk` | They build. Most tests pass, and some fail |
| `hype-manual-observer`, `doge/1` | They build, and every test passes |
| `dual-momentum-scalper` | Doesn't compile. It stopped halfway through adding market dates and target sizes to its records |
| `hype-stake` | Doesn't compile. Several modules are missing |

`doge/2` and the `native/` folders are C++ and use CMake, OpenSSL, Boost and libcurl. They haven't been built from this copy.

None of them trades with real money unless you turn that on. The Solana bots start on paper, the Dogecoin bots have `live_execution` off, `trading-bot-suite` simulates without `--live`, and the desktop bots wait for you to connect a key and switch them on. Real orders go out once you do.

Harvest and [Quarter Hour Sim](https://github.com/draconitic-labs/quarter-hour-sim) are the finished versions, and the better place to start.

## License

MIT. These bots aren't affiliated with Kalshi.
