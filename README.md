# HFT L2 Order Book Collector

A multi-symbol L2 order book collector and signal engine for Binance USDT-M futures,
written in Rust and Tokio. It rebuilds local books from the depth WebSocket stream in real
time, compensates for latency, recovers from sequence gaps on its own, and writes ticks and
snapshots to Parquet for offline research. The focus is the systems side: low-latency
plumbing, safe shared state across async tasks, and fault tolerance.

## What it does

- **Fixed-point prices.** `fast_parse_price` shifts the bytes of `"90042.1234"` straight
  into an `i64` with 8 implied decimals, skipping the standard library's float parse.
- **Self-healing sync.** The `U`/`u`/`pu` update ids catch dropped packets; the book flags
  itself `WaitingForSnapshot` and re-fetches a REST snapshot on a cooldown. Reconnects use
  capped exponential backoff.
- **Stale-data guard.** An adaptive clock offset corrects the receive timestamp, and any
  book past the latency threshold is marked `Stale` so the strategy won't trade on it.
- **Decoupled pipeline.** WSS receivers feed a bounded Tokio `mpsc` channel makes slow
  consumer to apply backpressure instead of blocking the socket.
- **Durable output.** Incremental ticks and on-the-hour snapshots are written as Parquet
  through Arrow.
- **Signals.** Example: Mid price and N-level depth imbalance.

## Architecture

The data path is one direction:

    Binance WSS depth stream
        -> per-symbol receiver tasks (reconnect, mark Stale on drop)
        -> mpsc channel (backpressure buffer)
        -> processor (fast parse, clock compensation, latency/stale check)
        -> BookManager: HashMap<Key, Arc<RwLock<OrderBook>>>, bids/asks in BTreeMap<i64, f64>
        -> strategy reader (mid / imbalance) and Parquet storage

REST snapshots feed the books at startup and again during gap recovery.

## Why RwLock

Each exchange/symbol book is one `Arc<RwLock<OrderBook>>`. The workload is read-heavy: one
writer (the WSS processor) updates a book while several readers (strategy, snapshot flush,
monitoring) look at it. `RwLock` matches that shape, allows concurrent reads, and makes the
"readers see a consistent book" intent explicit. Pushing tail latency lower with a
lock-free pointer swap or seqlock-style reads is future work; this version keeps the simpler
and correct design.

## Build and run

Requires a stable Rust toolchain ([rustup.rs](https://rustup.rs)).

    cargo build --release
    cargo run --release

On start it fetches exchange info, opens a WSS connection per symbol, warms up, loads the
REST snapshots, then prints performance reports and live signals.

Telegram and Slack alerts are optional and read from environment variables; an unset channel
is simply disabled:

    export TG_BOT_TOKEN=...
    export TG_CHAT_ID=...
    export SLACK_WEBHOOK_URL=...

## Configuration

All tunables live in `config.toml` (network floor and latency threshold, mpsc buffer and
warmup, strategy depth, symbol list), each with a short comment.

## Benchmarks

Criterion microbenchmarks for the hot paths:

    cargo bench

HTML reports land in `target/criterion/`. Measured on an Apple M3 Pro (macOS 15.8,
rustc 1.95, `--release`), 100 samples each, 3s warm-up and 5s measurement. Figures are the
criterion mean with its 95% confidence interval, not tail-latency percentiles.

| Benchmark | What it measures | Time |
|---|---|---|
| `fast_parse_price` | one price string into an `i64` fixed point | ~10 ns |
| `update_pure_numbers` | apply a pre-parsed numeric diff | ~95 ns |
| `update_levels` | apply a ~5-level diff (parse + BTreeMap) | ~190 ns |
| `load_snapshot` | load a small REST snapshot | ~630 ns |
| `full_depth_update_processing` | one 20-level WSS frame, end to end | ~4.2 µs |

The last row is **local processing latency**: received JSON text to updated book, covering
the serde_json parse, borrow conversion, the `U`/`u`/`pu` sequence check, and the level
apply. It excludes network, socket read, and exchange time, so it is not a wire-to-wire HFT
figure. The parse dominates it: the book update itself is the ~190 ns row, the rest is JSON
deserialization and the temporary allocations around it.

## Testing

    cargo test

- Unit tests (3): the Parquet writer's empty-input guard, and the snapshot scheduler's
  bucket-trigger and invalid-interval fallback logic.
- Benchmarks double as regression guards for the hot paths above.

Not automated here: live reconnect and sequence-gap recovery (exercised by hand against the
real feed), concurrent reader/writer behaviour under load, and malformed-frame handling.
Those are integration-level scenarios without a harness in this repo.

## Data

Ticks and hourly snapshots are stored as Parquet (`timestamp`, `price`, `qty`, `side`).
`pull_s3_data.sh` syncs historical data from an S3 bucket set via `S3_BUCKET`; `pycode/` has
small Python helpers for inspecting Parquet.

## Layout

    src/
      main.rs          pipeline entry: WSS tasks, processor, consumer, gap recovery
      book.rs          i64 fixed-point OrderBook, BookManager (the RwLock matrix), fast parser
      model.rs         MarketMessage, Binance payloads, AppConfig
      parser.rs        earlier borrow-based parser prototype, kept for reference
      init_market.rs   exchange-info fetch and config loading
      storage.rs       Parquet writer and snapshot scheduler
      alert.rs         async Telegram / Slack alerts
    benches/           criterion hot-path benchmarks
    pycode/            Python helpers
    config.toml        engine / network / strategy settings

## Disclaimer

For research and educational use only. Not investment advice, and no guarantee of
profitability or stability in a live environment.
