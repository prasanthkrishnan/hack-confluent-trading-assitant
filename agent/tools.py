"""Agent tools — Alpaca REST + Kafka indicator consumer."""

import json

from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.requests import StockLatestBarRequest
from alpaca.trading.client import TradingClient
from alpaca.trading.requests import MarketOrderRequest, LimitOrderRequest
from alpaca.trading.enums import OrderSide, TimeInForce
from confluent_kafka import Consumer

from config import settings

# --- Alpaca clients ---
_data_client = StockHistoricalDataClient(
    api_key=settings.alpaca_api_key,
    secret_key=settings.alpaca_api_secret,
)
_trading_client = TradingClient(
    api_key=settings.alpaca_api_key,
    secret_key=settings.alpaca_api_secret,
    paper=True,
)

# --- Tool definitions (OpenAI function calling schema) ---
TOOL_DEFINITIONS = [
    {
        "type": "function",
        "function": {
            "name": "get_current_price",
            "description": "Get the latest price bar for a stock symbol",
            "parameters": {
                "type": "object",
                "properties": {
                    "symbol": {"type": "string", "description": "Stock ticker symbol (e.g. AAPL)"}
                },
                "required": ["symbol"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_technical_indicators",
            "description": "Get the latest Flink-computed technical indicators (SMA-20, rolling high/low, avg volume, volume spike) for a symbol from Kafka",
            "parameters": {
                "type": "object",
                "properties": {
                    "symbol": {"type": "string", "description": "Stock ticker symbol"}
                },
                "required": ["symbol"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_flink_agent_signals",
            "description": "Get the latest AI-generated trading signals from the Confluent Flink streaming agent for a symbol",
            "parameters": {
                "type": "object",
                "properties": {
                    "symbol": {"type": "string", "description": "Stock ticker symbol"}
                },
                "required": ["symbol"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_positions",
            "description": "Get all current open paper trading positions",
            "parameters": {"type": "object", "properties": {}},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_account_info",
            "description": "Get paper trading account info: buying power, equity, P&L",
            "parameters": {"type": "object", "properties": {}},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "place_order",
            "description": "Place a paper trade order. Always confirm with the user before calling this.",
            "parameters": {
                "type": "object",
                "properties": {
                    "symbol": {"type": "string", "description": "Stock ticker symbol"},
                    "side": {"type": "string", "enum": ["buy", "sell"]},
                    "qty": {"type": "integer", "description": "Number of shares"},
                    "order_type": {"type": "string", "enum": ["market", "limit"], "default": "market"},
                    "limit_price": {"type": "number", "description": "Limit price (required for limit orders)"},
                },
                "required": ["symbol", "side", "qty"],
            },
        },
    },
]


def _consume_latest(topic: str, symbol: str, max_messages: int = 200) -> dict | None:
    """Consume from a Kafka topic and return the latest message for a symbol."""
    consumer = Consumer({
        **settings.kafka_config,
        "group.id": f"agent-tool-{topic}-{symbol}",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])

    latest = None
    empty_polls = 0
    try:
        while empty_polls < 3:
            msg = consumer.poll(timeout=2.0)
            if msg is None:
                empty_polls += 1
                continue
            if msg.error():
                continue
            try:
                value = json.loads(msg.value().decode())
                if value.get("symbol") == symbol:
                    latest = value
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
    finally:
        consumer.close()
    return latest


def get_current_price(symbol: str) -> dict:
    request = StockLatestBarRequest(symbol_or_symbols=symbol)
    bars = _data_client.get_stock_latest_bar(request)
    bar = bars[symbol]
    return {
        "symbol": symbol,
        "price": float(bar.close),
        "open": float(bar.open),
        "high": float(bar.high),
        "low": float(bar.low),
        "volume": int(bar.volume),
        "vwap": float(bar.vwap) if bar.vwap else None,
        "timestamp": str(bar.timestamp),
    }


def get_technical_indicators(symbol: str) -> dict:
    result = _consume_latest("market.indicators", symbol)
    if result:
        return result
    return {"error": f"No indicators available for {symbol}. Flink pipeline may still be warming up."}


def get_flink_agent_signals(symbol: str) -> dict:
    result = _consume_latest("agent.signals", symbol)
    if result:
        return result
    return {"error": f"No Flink agent signals for {symbol}. The streaming agent may not have triggered yet (only fires on volume spikes)."}


def get_positions() -> dict:
    positions = _trading_client.get_all_positions()
    if not positions:
        return {"positions": [], "message": "No open positions"}
    return {
        "positions": [
            {
                "symbol": p.symbol,
                "qty": str(p.qty),
                "side": p.side.value if hasattr(p.side, 'value') else str(p.side),
                "avg_entry": str(p.avg_entry_price),
                "current_price": str(p.current_price),
                "unrealized_pl": str(p.unrealized_pl),
                "unrealized_plpc": str(p.unrealized_plpc),
            }
            for p in positions
        ]
    }


def get_account_info() -> dict:
    account = _trading_client.get_account()
    return {
        "equity": str(account.equity),
        "buying_power": str(account.buying_power),
        "cash": str(account.cash),
        "portfolio_value": str(account.portfolio_value),
        "day_trade_count": str(account.daytrade_count),
    }


def place_order(symbol: str, side: str, qty: int, order_type: str = "market", limit_price: float | None = None) -> dict:
    order_side = OrderSide.BUY if side == "buy" else OrderSide.SELL

    if order_type == "limit" and limit_price is not None:
        request = LimitOrderRequest(
            symbol=symbol,
            qty=qty,
            side=order_side,
            time_in_force=TimeInForce.DAY,
            limit_price=limit_price,
        )
    else:
        request = MarketOrderRequest(
            symbol=symbol,
            qty=qty,
            side=order_side,
            time_in_force=TimeInForce.DAY,
        )

    order = _trading_client.submit_order(request)
    return {
        "order_id": str(order.id),
        "symbol": order.symbol,
        "side": order.side.value if hasattr(order.side, 'value') else str(order.side),
        "qty": str(order.qty),
        "type": order.type.value if hasattr(order.type, 'value') else str(order.type),
        "status": order.status.value if hasattr(order.status, 'value') else str(order.status),
    }


# --- Dispatcher ---
TOOL_FUNCTIONS = {
    "get_current_price": lambda args: get_current_price(args["symbol"]),
    "get_technical_indicators": lambda args: get_technical_indicators(args["symbol"]),
    "get_flink_agent_signals": lambda args: get_flink_agent_signals(args["symbol"]),
    "get_positions": lambda args: get_positions(),
    "get_account_info": lambda args: get_account_info(),
    "place_order": lambda args: place_order(**args),
}


def execute_tool(name: str, arguments: str) -> str:
    args = json.loads(arguments) if isinstance(arguments, str) else arguments
    fn = TOOL_FUNCTIONS.get(name)
    if not fn:
        return json.dumps({"error": f"Unknown tool: {name}"})
    try:
        result = fn(args)
        return json.dumps(result)
    except Exception as e:
        return json.dumps({"error": str(e)})
