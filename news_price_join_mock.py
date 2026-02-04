# news_price_join_mock.py
# Test join logic with mock data (no Kafka needed)

from pyflink.common import Types, WatermarkStrategy, Duration
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.window import TumblingEventTimeWindows, Time
from pyflink.common.watermark_strategy import TimestampAssigner
import json
from datetime import datetime

# ─── Models ────────────────────────────────────────────────────────────────

class CryptoPrice:
    def __init__(self, symbol: str, price: float, ts_ms: int):
        self.symbol = symbol
        self.price = price
        self.ts_ms = ts_ms

    @staticmethod
    def from_json(s: str) -> 'CryptoPrice':
        d = json.loads(s)
        return CryptoPrice(
            symbol=d.get('symbol', 'UNKNOWN'),
            price=float(d.get('price_usd', 0.0)),
            ts_ms=d.get('provider_timestamp', int(datetime.now().timestamp() * 1000))
        )

class CryptoNews:
    def __init__(self, symbol: str, sentiment: float, headline: str, ts_ms: int):
        self.symbol = symbol
        self.sentiment = sentiment
        self.headline = headline
        self.ts_ms = ts_ms

    @staticmethod
    def from_json(s: str) -> 'CryptoNews':
        d = json.loads(s)
        return CryptoNews(
            symbol=d.get('symbol', 'UNKNOWN'),
            sentiment=float(d.get('sentiment_score', 0.0)),
            headline=d.get('headline', ''),
            ts_ms=d.get('event_timestamp_ms', int(datetime.now().timestamp() * 1000))
        )

# ─── Timestamp Assigners ───────────────────────────────────────────────────

class PriceTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value.ts_ms

class NewsTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value.ts_ms

# ─── Main ──────────────────────────────────────────────────────────────────

def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # Mock price data (using current time for testing)
    base_time = int(datetime.now().timestamp() * 1000)

    price_data = [
        json.dumps({"symbol":"BTC", "price_usd":"45000.50", "provider_timestamp": base_time}),
        json.dumps({"symbol":"ETH", "price_usd":"3200.25", "provider_timestamp": base_time + 10000}),
        json.dumps({"symbol":"BTC", "price_usd":"45100.00", "provider_timestamp": base_time + 60000}),
        json.dumps({"symbol":"SOL", "price_usd":"100.50", "provider_timestamp": base_time + 120000}),
    ]

    # Mock news data
    news_data = [
        json.dumps({"symbol":"BTC", "sentiment_score": 0.75, "headline": "BTC surges on ETF news", "event_timestamp_ms": base_time + 5000}),
        json.dumps({"symbol":"ETH", "sentiment_score": -0.65, "headline": "ETH drops on network issues", "event_timestamp_ms": base_time + 15000}),
        json.dumps({"symbol":"BTC", "sentiment_score": 0.85, "headline": "Whale accumulates BTC", "event_timestamp_ms": base_time + 65000}),
    ]

    # Create price stream
    price_stream = env.from_collection(price_data) \
        .map(lambda s: CryptoPrice.from_json(s), output_type=Types.PICKLED_BYTE_ARRAY()) \
        .assign_timestamps_and_watermarks(
            WatermarkStrategy
                .for_monotonous_timestamps()
                .with_timestamp_assigner(PriceTimestampAssigner())
        )

    # Create news stream
    news_stream = env.from_collection(news_data) \
        .map(lambda s: CryptoNews.from_json(s), output_type=Types.PICKLED_BYTE_ARRAY()) \
        .assign_timestamps_and_watermarks(
            WatermarkStrategy
                .for_monotonous_timestamps()
                .with_timestamp_assigner(NewsTimestampAssigner())
        )

    # Join in 5-minute tumbling windows
    enriched = price_stream \
        .join(news_stream) \
        .where(lambda p: p.symbol) \
        .equal_to(lambda n: n.symbol) \
        .window(TumblingEventTimeWindows.of(Time.minutes(5))) \
        .apply(
            lambda p, n: json.dumps({
                "symbol": p.symbol,
                "price_usd": p.price,
                "sentiment": n.sentiment,
                "headline": n.headline,
                "price_ts": datetime.fromtimestamp(p.ts_ms / 1000).strftime("%H:%M:%S"),
                "news_ts": datetime.fromtimestamp(n.ts_ms / 1000).strftime("%H:%M:%S")
            }, indent=2),
            output_type=Types.STRING()
        )

    enriched.print("JOINED →")
    env.execute("Mock Join Test")

if __name__ == "__main__":
    main()
