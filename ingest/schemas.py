from datetime import datetime
from typing import Literal

from pydantic import BaseModel


class BarData(BaseModel):
    """1-minute OHLCV bar from Alpaca."""
    symbol: str
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    vwap: float | None = None


class Indicator(BaseModel):
    """Technical indicator computed by Flink SQL."""
    symbol: str
    timestamp: str
    close: float
    volume: float
    vwap: float | None = None
    sma_20: float | None = None
    rolling_high: float | None = None
    rolling_low: float | None = None
    avg_volume: float | None = None
    volume_spike: bool = False


class Signal(BaseModel):
    """Buy/sell/hold recommendation."""
    symbol: str
    action: Literal["buy", "sell", "hold"]
    confidence: float
    reasoning: str
    timestamp: datetime
    suggested_qty: int | None = None
    suggested_limit_price: float | None = None


class TradeConfirmation(BaseModel):
    """Execution confirmation from Alpaca."""
    symbol: str
    side: str
    qty: int
    filled_price: float | None
    order_id: str
    status: str
    timestamp: datetime
