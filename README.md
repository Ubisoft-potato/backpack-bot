# backpack-bot

A bracket trading bot for [Backpack Exchange](https://backpack.exchange) written in Go. Opens simultaneous long and short positions and closes each leg once unrealised profit meets the configured threshold.

## Strategy

- Places a **long** entry at `mid × (1 − spread)` and a **short** entry at `mid × (1 + spread)`
- Both entries are post-only GTC limit orders
- Once a position's unrealised profit ≥ `minProfitRate`, an exit limit order is placed at mid
- Each leg cycles independently: `Idle → Entering → Active → Exiting → Idle`

## Quick start

```bash
# Build
go build -o backpack .

# Run with flags
./backpack --api-key YOUR_KEY --secret-key YOUR_SECRET --symbol SOL_USDC

# Or copy .env.example → .env, fill in credentials, then run
./backpack
```

The dashboard is available at `http://127.0.0.1:8080` by default.

## Configuration

All options can be set via CLI flags or `BP_*` environment variables (`.env` in the binary's directory is loaded automatically).

| Flag | Env var | Default | Description |
|---|---|---|---|
| `--api-key` | `BP_API_KEY` | — | Backpack API key |
| `--secret-key` | `BP_SECRET_KEY` | — | Backpack secret key |
| `--symbol` | `BP_SYMBOL` | `SOL_USDC` | Trading pair |
| `--spread` | `BP_SPREAD` | `0.002` | Entry offset from mid, each side (e.g. `0.002` = 0.2%) |
| `--size` | `BP_ORDER_SIZE` | `0.1` | Order quantity in base asset |
| `--min-profit` | `BP_MIN_PROFIT` | `0.002` | Min profit fraction to close a leg (e.g. `0.002` = 0.2%) |
| `--interval` | `BP_REFRESH_INTERVAL` | `10s` | How often to poll the exchange |
| `--addr` | `BP_ADDR` | `127.0.0.1:8080` | Dashboard listen address |
| `--debug` | — | `false` | Enable debug logging |

## API

| Method | Path | Description |
|---|---|---|
| `GET` | `/` | Web dashboard |
| `GET` | `/api/state` | Bot state, leg phases, PnL, event log |
| `GET/POST` | `/api/config` | Read or update configuration |
| `POST` | `/api/start` | Start trading |
| `POST` | `/api/stop` | Stop trading and cancel open orders |
| `GET` | `/api/balances` | Account balances |
| `GET` | `/api/fills` | Recent fill history |

## Requirements

- Go 1.25+
- Backpack Exchange account with API credentials
