# C++ Stock Exchange

A low-latency stock exchange built from scratch in C++20: binary TCP order entry, pre-trade risk, a global sequencer, a price-time priority matching engine, a crash-recovery journal and a UDP market data feed, plus a trader terminal and a liquidity bot.

## Architecture

```mermaid
flowchart LR
    traders(["👥 traders<br/>BUY 100 AAPL"])

    subgraph EX["exchange process"]
        direction LR
        gateway["<b>gateway</b><br/><i>binary TCP</i>"]
        risk["<b>risk</b><br/><i>collars · kill switch</i>"]
        sequencer["<b>sequencer</b><br/><i>one global order</i>"]
        engine["<b>matching engine</b><br/><i>price-time priority</i>"]
        md["<b>market data</b><br/><i>UDP · gaps · snapshots</i>"]
        journal[("<b>journal</b><br/><i>append · replay after crash</i>")]
    end

    terminal["<b>terminal</b><br/><i>fills · P&L</i>"]
    bot["<b>bot</b><br/><i>liquidity</i>"]
    dashboard["<b>web dashboard</b><br/><i>browser view</i>"]

    traders --> gateway --> risk --> sequencer --> engine --> md
    sequencer --> journal
    md --> terminal
    md --> bot
    md --> dashboard
    EX -. "monitor: stats · tape · admin" .-> dashboard
    bot -. "the bot keeps the market moving" .-> gateway
    engine -. "execution reports" .-> gateway
```

| Component | Source | Responsibility |
|-----------|--------|----------------|
| Gateway | `src/gateway/` | TCP sessions, login, framing, sequence checks, heartbeats, execution reports routed to each order's owner |
| Risk | `src/risk/` | Kill switch (exchange and participant), price collars, tick/lot, max qty, notional, open orders, position and message-rate limits, order ownership |
| Sequencer | `src/sequencer/` | One global sequence number shared by inbound requests and engine events |
| Matching engine | `src/matching/` | Limit, market, IOC, FOK, GTC, stop, stop-limit, iceberg, post-only, cancel, modify |
| Journal | `src/journal/` | CRC-protected append-only log of the sequenced stream, replayed on start |
| Market data | `src/marketdata/` | L2 incrementals, trades, status, snapshots, retransmission for gap recovery |
| Terminal | `tools/trader_terminal.cpp` | Interactive trading, open orders, fills, positions and P&L |
| Bot | `tools/liquidity_bot.cpp` | Market maker quoting both sides and crossing the spread to print trades |
| Web dashboard | `tools/web_dashboard.cpp`, `web/index.html` | Browser view of the whole pipeline: live books, trades, sequencer tape, latency, risk rejects, order entry and admin controls |

### Threads

```mermaid
flowchart LR
    G["gateway thread<br/>TCP I/O"] -- "SPSC: orders" --> E["engine thread<br/>risk → sequencer → matching"]
    E -- "SPSC: reports + risk rejects" --> G
    E -- "SPSC: sequenced orders" --> J["journal thread<br/>batched write + fsync"]
    E -- "SPSC: events" --> M["market data thread<br/>L2 book → UDP"]
```

- Four threads; every hand-off is a lock-free single-producer/single-consumer ring.
- **Zero allocation on the hot path**: pools, open-addressing tables and fixed buffers are sized at start-up (`src/exchange/config.h`).
- Gateway and engine threads busy-poll by default; `--no-spin` backs off, `--engine-core` / `--gateway-core` pin threads.
- `TCP_NODELAY` on every session; journal fsync runs on a timer, off the order path.

## Build

Requires CMake ≥ 3.24 and a C++20 compiler: Apple clang (macOS, kqueue), GCC/clang (Linux, epoll) or MinGW-w64 (Windows, WSAPoll).

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

On Windows use MinGW-w64 GCC (tested with [WinLibs](https://winlibs.com/) GCC 16, UCRT) with `mingw32-make` on `PATH`, and add `-G "MinGW Makefiles"`. The executables are linked statically, so no DLLs need to sit next to them. MSVC is not supported.

## Test results

Built and tested on Windows 11 with GCC 16.2 (MinGW-w64), Release build, no compiler warnings.

| Check | Result |
|-------|--------|
| Unit and end-to-end tests (`exchange_tests`) | 2,262 checks, 0 failures |
| Live run: exchange + 2 liquidity bots + trader terminal, ~14 s | 7,253 orders, 308 trades, 7,657 market data messages |
| Crash recovery: restart on the same journal | 7,246 records replayed, same global sequence and positions restored |
| Market data with 1 in 15 packets dropped (`--md-loss 15`) | 134 gaps detected, 134 recovered by retransmission, feed stayed in sync |

Engine latency per request (risk + sequencing + journal hand-off + matching + fan-out), measured inside the engine thread with `--no-spin`:

| p50 | p90 | p99 | p99.9 |
|-----|-----|-----|-------|
| 3.3 µs | 6.4 µs | 13.3 µs | 49 µs |

These figures exclude the network round trip. Busy polling (the default) and core pinning reduce them further.

## Run

```sh
mkdir -p data
./build/src/exchange                                  # gateway :9000, market data :31001-31003
./build/tools/liquidity_bot --user bot1 --seed 1
./build/tools/liquidity_bot --user bot2 --seed 2
./build/tools/trader_terminal --user trader1 --pass pass
```

On Windows the binaries are `build\src\exchange.exe`, `build\tools\liquidity_bot.exe`, `build\tools\trader_terminal.exe` and `build\tools\web_dashboard.exe`; run each in its own terminal.

Or start everything with `scripts/demo.sh` (macOS/Linux) or `scripts/demo.ps1` (Windows).

Default symbols: AAPL, MSFT, GOOG, AMZN, TSLA, NVDA, META, NFLX (override with `--symbols AAPL:189.50,MSFT:415`). Default users: `trader1`–`trader10`, `bot1`–`bot8`, password `pass`. Run `exchange --help` for all options.

### Web dashboard

```sh
./build/tools/web_dashboard          # run from the project folder, then open http://127.0.0.1:8080
```

The dashboard is a separate program and an ordinary client of the exchange. It reads the public market data feed, subscribes to the exchange's monitor channel, and logs into the gateway as `trader9` so you can trade from the page. It serves `web/index.html` and pushes a live JSON snapshot to the browser about seven times a second with Server-Sent Events.

| Panel | What it shows |
|-------|---------------|
| Order pipeline | Requests, risk passes, sequence numbers, trades, journal records and feed messages per second, with counters for each stage |
| Markets, order book, trades | Every symbol's top of book, a depth ladder and price chart for the selected symbol, and the trade tape |
| Order ticket, my orders and P&L | Every order type; open orders with cancel buttons; positions with realized and unrealized P&L |
| Sequencer tape | Engine events in global sequence order, with the inbound request numbers between them |
| Engine latency, risk rejects | p50 to max per request, a p50/p99 trend, and rejects broken down by reason |
| Admin and feed | Halt and resume, the participant kill switch, symbol halts, the price collar, mass cancel, and a switch that drops feed packets to show gap recovery |

The monitor channel is a UDP side channel on port 31010 (`--monitor-port`, `--no-monitor`). The market data thread serves it, so it adds nothing to the order path beyond a counter snapshot every 200 ms. It accepts admin commands, so keep it on a loopback or private address. Run `web_dashboard --help` for its ports and login.

### Docker and deployment

One container runs the exchange, three liquidity bots and the web dashboard. Only the dashboard port is published; the gateway, feed and monitor stay on localhost inside the container. The image build compiles on Linux and runs the full test suite, so a failing build never ships.

```sh
docker build -t c-stock-exchange .
docker run --rm -p 8080:8080 c-stock-exchange                  # http://localhost:8080, view only
docker run --rm -p 8080:8080 -e READ_ONLY=0 c-stock-exchange   # allow trading and admin from the page
```

| Variable | Default | Meaning |
|----------|---------|---------|
| `PORT` | 8080 | Dashboard port; hosting platforms set it |
| `READ_ONLY` | 1 | 1 = the page can watch but not trade or send admin commands |
| `BOTS` / `BOT_RATE` | 3 / 60 | Number of liquidity bots and actions per second each |
| `JOURNAL` | 1 | Keep `data/journal.bin` and replay it on restart |
| `EXCHANGE_ARGS` | | Extra `exchange` options |

The image is built with `-DEXCHANGE_COMPACT=ON` (smaller pre-allocated tables) and runs the exchange with `--low-power` (idle threads sleep instead of spinning). It uses about 230 MB of memory and a quarter of a CPU core. Neither setting affects a normal local build.

To deploy on [Render](https://render.com), push this repository to GitHub, then choose **New > Blueprint** and select it; `render.yaml` describes the service. Any host that runs a Dockerfile (Railway, Fly.io, a VM with Docker) works the same way. Keep `READ_ONLY=1` on a public URL: the dashboard has no login.

### Exchange admin console

| Command | Effect |
|---------|--------|
| `status` / `latency` | Pipeline counters / engine latency percentiles |
| `book AAPL` | Aggregated order book |
| `participant <id>` | Open orders, positions, counters |
| `halt` / `resume` | Exchange-wide kill switch |
| `kill <id>` / `revive <id>` | Block a participant and cancel its orders |
| `halt-symbol AAPL` / `resume-symbol AAPL` | Halt one instrument |
| `cancel-all [id]` | Mass cancel |
| `collar <bps>` | Change the price collar |

### Trader terminal

```
buy AAPL 100 189.40 [gtc|ioc|fok]       market sell AAPL 50
iceberg buy AAPL 1000 189.00 100        postonly sell AAPL 100 190.00
stop sell AAPL 100 188.00               stoplimit buy AAPL 100 190.50 190.00
cancel <id> | cancel all                modify <id> <qty> <price>
orders | fills | pos | book AAPL 10 | top | md | quit
```

`--md-loss 20` drops every 20th feed packet to demonstrate gap detection and recovery; the terminal prints one line per gap it repairs.

### Crash recovery

Stop or kill the exchange and start it again: `data/journal.bin` is replayed before any socket opens, so books, positions and the global sequence continue where they left off. `--no-replay` starts fresh, `--no-journal` disables persistence.

## Protocols

- **Order entry (TCP)**, `src/gateway/protocol.h`: 15-byte header (`length, msg_type, sequence, client_request_id`) followed by packed little-endian messages. Rejects carry a domain (gateway, risk, matching) and a reason code.
- **Market data (UDP)**, `src/marketdata/md_protocol.h`: 24-byte packet header (`magic, channel, count, length, first_sequence, timestamp`). Incrementals: `LEVEL_UPDATE`, `TRADE`, `INSTRUMENT_STATUS`. Snapshots: `BEGIN` / `SYMBOL` / `END`. Requests: `SUBSCRIBE`, `SNAPSHOT_REQUEST`, `RETRANSMIT_REQUEST`.

- **Monitor (UDP)**, `src/monitor/monitor_protocol.h`: a dashboard sends `SUBSCRIBE` every few seconds and receives `STATS` (pipeline counters, latency percentiles, rejects by reason, halted symbols, killed participants) and `TAPE` (the newest engine events with their sequence numbers) every 200 ms. `ADMIN` carries the console's control commands.

Reference clients: `src/client/exchange_client.h` and `src/marketdata/md_client.h`.
