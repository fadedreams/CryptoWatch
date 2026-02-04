# news_price_join_mock.py
# Test join logic with mock data (no Kafka needed)

from pyflink.common import Types, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.window import TumblingEventTimeWindows, Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream.functions import CoProcessFunction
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

# ─── Simple Join Function ──────────────────────────────────────────────────

class SimpleJoinFunction(CoProcessFunction):
    """Join price and news events that arrive close in time"""

    def __init__(self):
        self.price_buffer = {}
        self.news_buffer = {}

    def process_element1(self, price: CryptoPrice, ctx):
        """Process price events"""
        symbol = price.symbol
        self.price_buffer[symbol] = price

        # Check if we have matching news
        if symbol in self.news_buffer:
            news = self.news_buffer[symbol]
            result = {
                "symbol": symbol,
                "price_usd": round(price.price, 2),
                "price_ts": datetime.fromtimestamp(price.ts_ms / 1000).strftime("%H:%M:%S"),
                "sentiment": news.sentiment,
                "headline": news.headline,
                "news_ts": datetime.fromtimestamp(news.ts_ms / 1000).strftime("%H:%M:%S"),
                "alert": "STRONG_SENTIMENT" if abs(news.sentiment) > 0.6 else "normal"
            }
            yield json.dumps(result, indent=2)

    def process_element2(self, news: CryptoNews, ctx):
        """Process news events"""
        symbol = news.symbol
        self.news_buffer[symbol] = news

        # Check if we have matching price
        if symbol in self.price_buffer:
            price = self.price_buffer[symbol]
            result = {
                "symbol": symbol,
                "price_usd": round(price.price, 2),
                "price_ts": datetime.fromtimestamp(price.ts_ms / 1000).strftime("%H:%M:%S"),
                "sentiment": news.sentiment,
                "headline": news.headline,
                "news_ts": datetime.fromtimestamp(news.ts_ms / 1000).strftime("%H:%M:%S"),
                "alert": "STRONG_SENTIMENT" if abs(news.sentiment) > 0.6 else "normal"
            }
            yield json.dumps(result, indent=2)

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

    # Create price stream with watermarks
    price_stream = env.from_collection(price_data) \
        .map(lambda s: CryptoPrice.from_json(s), output_type=Types.PICKLED_BYTE_ARRAY()) \
        .assign_timestamps_and_watermarks(
            WatermarkStrategy
                .for_monotonous_timestamps()
                .with_timestamp_assigner(PriceTimestampAssigner())
        ) \
        .key_by(lambda p: p.symbol)

    # Create news stream with watermarks
    news_stream = env.from_collection(news_data) \
        .map(lambda s: CryptoNews.from_json(s), output_type=Types.PICKLED_BYTE_ARRAY()) \
        .assign_timestamps_and_watermarks(
            WatermarkStrategy
                .for_monotonous_timestamps()
                .with_timestamp_assigner(NewsTimestampAssigner())
        ) \
        .key_by(lambda n: n.symbol)

    # Connect and join the streams
    enriched = price_stream \
        .connect(news_stream) \
        .process(SimpleJoinFunction(), output_type=Types.STRING())

    enriched.print("JOINED →")
    env.execute("Mock Join Test")

if __name__ == "__main__":
    main()
