# Lighter Liquidation Bot

Real-time liquidation detection system for [Lighter DEX](https://lighter.xyz). Monitors all markets via WebSocket and sends instant alerts to a Telegram channel.

**Telegram Channel:** [t.me/LighterLiquidations](https://t.me/LighterLiquidations)

## Features

- **Real-time monitoring** — WebSocket connection to Lighter's trade streams
- **Auto market discovery** — Dynamically fetches and subscribes to all markets from Lighter API
- **Periodic sync** — Discovers newly listed markets and subscribes on the fly
- **USD filtering** — Only alerts for liquidations above configurable threshold
- **Transaction links** — Direct links to Lighter explorer for each liquidation
- **Auto-reconnection** — Exponential backoff with policy violation handling
- **Connection lifecycle** — Proactive reconnection before server-side timeouts

## Alert Format

```
🔴 #ETH Long Liquidation: $314.9k @ $4,319.2 🔗 tx
🟢 #BTC Short Liquidation: $20.3M @ $64,647 🔗 tx
```

## Setup

```bash
git clone https://github.com/smvlx/lighter-liquidation-bot.git
cd lighter-liquidation-bot
pip install -r requirements.txt
cp .env.example .env
# Edit .env with your Telegram bot token and channel ID
python3 main.py
```

## Configuration

All settings are configured via environment variables (or `.env` file):

| Variable | Default | Description |
|----------|---------|-------------|
| `TELEGRAM_BOT_TOKEN` | *required* | Telegram bot token from [@BotFather](https://t.me/BotFather) |
| `TELEGRAM_CHANNEL_ID` | *required* | Telegram channel ID |
| `LIGHTER_WEBSOCKET_URL` | `wss://mainnet.zklighter.elliot.ai/stream` | Lighter WebSocket endpoint |
| `MIN_LIQUIDATION_USD` | `30000.0` | Minimum USD amount for alerts |
| `MARKET_SYNC_INTERVAL` | `3600` | Market sync interval in seconds |
| `LOG_LEVEL` | `INFO` | Logging level |
| `RECONNECT_DELAY` | `5` | Base reconnect delay in seconds |
| `MAX_RECONNECT_ATTEMPTS` | `10` | Max reconnect attempts per cycle |
| `STATUS_UPDATE_INTERVAL` | `300` | Status log interval in seconds |
| `MAX_CONNECTION_LIFETIME` | `3600` | Max WebSocket connection age before proactive reconnect |

## Architecture

```
main.py                         # Entry point, loads .env
├── src/
│   ├── config.py               # Environment-based configuration
│   ├── liquidation_detector.py # WebSocket monitoring & Telegram alerts
│   └── market_syncer.py        # Dynamic market discovery from API
├── .env.example                # Environment template
└── requirements.txt            # Python dependencies
```

## Deployment

The bot includes Railway deployment support (`Procfile`, `railway.json`, `runtime.txt`). Set environment variables in your Railway project settings.

## License

MIT
