# StreamTrader AI

> Real-time AI trading assistant that streams market data through Confluent Cloud, computes technical indicators with Flink SQL, generates LLM-powered signals, and lets you trade through a conversational chat interface.

---

## The Problem

Day traders face two latency problems. **Data latency**: markets move in milliseconds, but computing indicators and spotting anomalies by hand takes minutes. **Analysis latency**: synthesizing SMA crossovers, volume spikes, and price ranges into a decision takes more minutes. By then, the opportunity is gone.

**Real-time streaming** (Confluent Cloud / Kafka / Flink SQL) eliminates data latency -- indicators are computed continuously as bars arrive. **AI agents** (LLM-powered) eliminate analysis latency -- an agent synthesizes signals and presents actionable recommendations instantly.

## Architecture

```
  MARKET DATA SOURCE                CONFLUENT CLOUD
  ==================     ==========================================

  +----------------+     +------------------+
  | Alpaca         |     |   Kafka Topic    |
  | Market Data    +---->+  market.bars     |
  | (IEX Feed)     |     |  (6 partitions)  |
  +----------------+     +--------+---------+
                                  |
        Producer                  |
  (ingest/producer.py)            v
  Modes:                 +------------------+
  - Live websocket       |   Flink SQL      |     Windowed aggregates:
  - Historical replay    |   Continuous     |     - SMA-20 (20-bar AVG)
                         |   Query          |     - Rolling high/low
                         |                  |     - Avg volume
                         +---+---------+----+     - Volume spike detection
                             |         |
                  +----------+         +------------+
                  |                                  |
                  v                                  v
  +------------------+                  +-----------------------+
  |   Kafka Topic    |                  |  TUMBLE 5-min windows |
  | market.indicators|                  |  ML_DETECT_ANOMALIES  |
  +---+---------+----+                  +-----------+-----------+
      |         |                                   |
      |         |                                   v
      v         v                       +---------------------+
  ML_PREDICT  CREATE AGENT              |  market.anomalies   |
      |       + AI_RUN_AGENT            +---------------------+
      |       (volume spikes only)
      v              |
  market.signals     v
                 agent.signals -----> Chat Agent (GPT-4o) <---> Streamlit UI
                                           |
                                           v
                                    Alpaca Paper Trading
```

## Design Decisions

- **Two-tier AI**: The Flink streaming agent runs autonomously on high-signal events (volume spikes), while the chat agent provides on-demand interactive analysis. Opportunities are detected even when the trader is not actively asking.
- **Human-in-the-loop**: All order placement requires explicit user confirmation through the chat interface. The agent suggests, the human confirms.
- **Event-driven over request-response**: Indicators are computed continuously by Flink, not on-demand. Always fresh when the agent needs them.
- **Paper trading only**: Hardcoded to `paper-api.alpaca.markets`. Safe for demos; switching to live is a config change.

## Confluent Intelligence Features

These are the AI-native capabilities running **inside** Flink SQL -- no external ML infrastructure required.

| Feature | What It Does in This Project |
|---|---|
| **`CREATE MODEL`** | Registers a GPT-4o model (`trading_llm`) as a first-class Flink SQL resource with a system prompt tuned for trading signal generation |
| **`ML_PREDICT`** | Calls the LLM on every indicator row to produce buy/sell/hold signals, written to `market.signals` |
| **`ML_DETECT_ANOMALIES`** | Runs anomaly detection on 5-minute tumbling windows of price data to flag unusual price movements |
| **`CREATE AGENT`** | Defines `trading_agent`, an autonomous agent backed by the LLM model with multi-iteration reasoning |
| **`AI_RUN_AGENT`** | Executes the agent via `LATERAL TABLE` join, triggered only on volume spike events, writing results to `agent.signals` |

## Tech Stack

- **Confluent Cloud** -- Kafka (6 topics), Flink SQL, Schema Registry, AI model + agent
- **OpenAI GPT-4o** -- LLM backend for Flink `CREATE MODEL` and chat agent
- **Alpaca Markets** -- Live/historical market data (IEX feed) and paper trading execution
- **Streamlit** -- Chat UI with portfolio sidebar (equity, positions, P&L)
- **Python 3.11+** -- Producer, chat agent with function calling, tool dispatch

## Kafka Topics

| Topic | Purpose | Retention |
|---|---|---|
| `market.bars` | Raw 1-min OHLCV bars from Alpaca | 1 hour |
| `market.indicators` | Flink-computed SMA-20, volume spikes | 24 hours |
| `market.signals` | ML_PREDICT LLM signals per bar | 24 hours |
| `market.anomalies` | ML_DETECT_ANOMALIES results | 24 hours |
| `agent.signals` | AI_RUN_AGENT output on volume spikes | 24 hours |
| `agent.trades` | Trade execution confirmations | 7 days |

## How to Run

**Prerequisites**: Confluent Cloud account, Alpaca paper trading account, OpenAI API key, Python 3.11+, [uv](https://docs.astral.sh/uv/)

```bash
make install                # 1. Install dependencies
cp .env.example .env        # 2. Configure credentials (fill in your keys)
make topics                 # 3. Create Kafka topics
# 4. Run scripts/setup_flink.sql in Confluent Cloud Flink shell
make producer-replay        # 5a. Historical replay (works anytime)
make producer               # 5b. Live stream (market hours only)
make app                    # 6. Launch chat UI at localhost:8501
```

Then ask: *"Analyze NVDA"* or *"Show my positions"* or *"Buy 10 shares of AAPL"*

## Team

| Name | Role |
|---|---|
| TBD | TBD |

---

*Built at Confluent AI Day -- Data Streaming World Tour, Seattle 2026*
