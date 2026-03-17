"""Alpaca market data → Kafka producer.

Usage:
    python -m ingest.producer              # live websocket (market hours only)
    python -m ingest.producer --replay     # replay yesterday's bars for demo
"""

import argparse
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from alpaca.data.live import StockDataStream
from alpaca.data.enums import DataFeed
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.requests import StockBarsRequest
from alpaca.data.timeframe import TimeFrame
from confluent_kafka import Producer

from config import settings
from ingest.schemas import BarData

TOPIC = "market.bars"


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered: {msg.key().decode()} → {msg.topic()}[{msg.partition()}]")


def create_producer() -> Producer:
    return Producer(settings.kafka_config)


def bar_to_message(symbol: str, bar) -> BarData:
    return BarData(
        symbol=symbol,
        timestamp=bar.timestamp,
        open=float(bar.open),
        high=float(bar.high),
        low=float(bar.low),
        close=float(bar.close),
        volume=int(bar.volume),
        vwap=float(bar.vwap) if bar.vwap else None,
    )


def produce_bar(producer: Producer, bar_data: BarData):
    producer.produce(
        topic=TOPIC,
        key=bar_data.symbol.encode(),
        value=bar_data.model_dump_json().encode(),
        callback=delivery_report,
    )
    producer.poll(0)


def run_live():
    """Stream live bars from Alpaca websocket into Kafka."""
    producer = create_producer()
    stream = StockDataStream(
        api_key=settings.alpaca_api_key,
        secret_key=settings.alpaca_api_secret,
        feed=DataFeed.IEX,
    )

    async def on_bar(bar):
        bar_data = bar_to_message(bar.symbol, bar)
        produce_bar(producer, bar_data)
        print(
            f"[LIVE] {bar_data.symbol} | {bar_data.timestamp} | O:{bar_data.open} H:{bar_data.high} L:{bar_data.low} C:{bar_data.close} V:{bar_data.volume}"
        )

    print(f"Subscribing to live bars for: {settings.symbol_list}")
    stream.subscribe_bars(on_bar, *settings.symbol_list)

    try:
        stream.run()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        producer.flush()
        print("Producer flushed and stopped.")


def run_replay():
    """Replay yesterday's bars from Alpaca REST API into Kafka (for demo outside market hours)."""
    producer = create_producer()
    client = StockHistoricalDataClient(
        api_key=settings.alpaca_api_key,
        secret_key=settings.alpaca_api_secret,
    )

    et = ZoneInfo("America/New_York")
    today = datetime.now(et).date()
    yesterday = today - timedelta(days=1)
    # Skip weekends: if yesterday is Sunday, go to Friday
    while yesterday.weekday() >= 5:
        yesterday -= timedelta(days=1)
    start = datetime(yesterday.year, yesterday.month, yesterday.day, 9, 30, tzinfo=et)
    end = datetime(yesterday.year, yesterday.month, yesterday.day, 16, 0, tzinfo=et)

    print(f"Fetching historical bars for: {settings.symbol_list}")
    print(f"  Market hours: {start} → {end}")
    request = StockBarsRequest(
        symbol_or_symbols=settings.symbol_list,
        timeframe=TimeFrame.Minute,
        start=start,
        end=end,
        feed=DataFeed.IEX,
    )
    bars = client.get_stock_bars(request)

    bar_count = 0
    for symbol in settings.symbol_list:
        symbol_bars = bars.data.get(symbol, [])
        print(f"  {symbol}: {len(symbol_bars)} bars")
        for bar in symbol_bars:
            bar_data = bar_to_message(symbol, bar)
            produce_bar(producer, bar_data)
            bar_count += 1
            if bar_count % 50 == 0:
                producer.flush()
                time.sleep(0.25)  # small delay to simulate streaming

    producer.flush()
    print(f"Replay complete. Produced {bar_count} bars to {TOPIC}.")


def main():
    parser = argparse.ArgumentParser(description="Alpaca → Kafka market data producer")
    parser.add_argument(
        "--replay",
        action="store_true",
        help="Replay historical bars instead of live websocket",
    )
    args = parser.parse_args()

    if args.replay:
        run_replay()
    else:
        run_live()


if __name__ == "__main__":
    main()
