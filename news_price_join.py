# news_price_join.py
# PyFlink 1.19.x — Interval Join: price enriched with recent news

import json
import time
from datetime import datetime
from pyflink.common import Types, WatermarkStrategy, Duration, Time
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.datastream.functions import CoProcessFunction

# ─── Models ────────────────────────────────────────────────────────────────

class CryptoPrice:
    def __init__(self, symbol: str, price: float, ts_ms: int):
        self.symbol = symbol
        self.price = price
        self.ts_ms = ts_ms

    @staticmethod
    def from_dict(d: dict) -> 'CryptoPrice':
        return CryptoPrice(
            symbol=d.get('symbol', 'UNKNOWN'),
            price=float(d.get('price_usd', 0.0)),
            ts_ms=d.get('provider_timestamp', int(time.time() * 1000))
        )

    def __repr__(self):
        return f"Price({self.symbol}, USD {self.price:.2f})"

class CryptoNews:
    def __init__(self, symbol: str, sentiment: float, headline: str, ts_ms: int):
        self.symbol = symbol
        self.sentiment = sentiment
        self.headline = headline
        self.ts_ms = ts_ms

    @staticmethod
    def from_dict(d: dict) -> 'CryptoNews':
        return CryptoNews(
            symbol=d.get('symbol', 'UNKNOWN'),
            sentiment=float(d.get('sentiment_score', 0.0)),
            headline=d.get('headline', ''),
            ts_ms=d.get('event_timestamp_ms', int(time.time() * 1000))
        )

    def __repr__(self):
        return f"News({self.symbol}, sent={self.sentiment:.2f})"

# ─── Timestamp Extractors ──────────────────────────────────────────────────

class PriceTimestampAssigner:
    def extract_timestamp(self, value, record_timestamp):
        try:
            d = json.loads(value)
            return d.get('provider_timestamp', int(time.time() * 1000))
        except:
            return int(time.time() * 1000)

class NewsTimestampAssigner:
    def extract_timestamp(self, value, record_timestamp):
        try:
            d = json.loads(value)
            return d.get('event_timestamp_ms', int(time.time() * 1000))
        except:
            return int(time.time() * 1000)

# ─── Manual Interval Join with State ────────────────────────────────────────
# PyFlink doesn't expose ProcessJoinFunction, so we implement with CoProcessFunction

class IntervalJoinFunction(CoProcessFunction):
    """
    Joins price events with news events within a time window:
    - When a price arrives, look for news in [-30 min, +5 min]
    - Store news in state, clean up old entries
    """

    def __init__(self, lower_bound_ms: int, upper_bound_ms: int):
        self.lower_bound_ms = lower_bound_ms  # -30 minutes
        self.upper_bound_ms = upper_bound_ms  # +5 minutes
        self.news_state = None

    def open(self, runtime_context):
        from pyflink.datastream.state import MapStateDescriptor
        # Store news events: key = timestamp, value = CryptoNews object
        self.news_state = runtime_context.get_map_state(
            MapStateDescriptor("news-buffer", Types.LONG(), Types.PICKLED_BYTE_ARRAY())
        )

    def process_element1(self, price: CryptoPrice, ctx):
        """Process price events (left stream)"""
        price_ts = price.ts_ms

        # Look for matching news in the time window
        if self.news_state:
            for news_ts, news in self.news_state.items():
                time_diff = price_ts - news_ts

                # Check if news is within join window
                if self.lower_bound_ms <= time_diff <= self.upper_bound_ms:
                    enriched = {
                        "symbol": price.symbol,
                        "price_usd": price.price,
                        "price_ts": datetime.fromtimestamp(price_ts / 1000).strftime("%Y-%m-%d %H:%M:%S"),
                        "news_sentiment": news.sentiment,
                        "news_headline": news.headline,
                        "news_ts": datetime.fromtimestamp(news_ts / 1000).strftime("%Y-%m-%d %H:%M:%S"),
                        "time_diff_sec": round(time_diff / 1000, 1),
                        "enriched_at": int(time.time() * 1000)
                    }

                    # Alert on strong sentiment
                    if abs(news.sentiment) > 0.6:
                        print(f"[ALERT] {price.symbol}: Strong sentiment {news.sentiment:.2f} with price USD {price.price:.2f}")

                    yield json.dumps(enriched, indent=2)

        # Clean up old news (older than price_ts - lower_bound)
        cleanup_threshold = price_ts + self.lower_bound_ms - 60000  # extra 1 min buffer
        if self.news_state:
            keys_to_remove = [ts for ts in self.news_state.keys() if ts < cleanup_threshold]
            for ts in keys_to_remove:
                self.news_state.remove(ts)

    def process_element2(self, news: CryptoNews, ctx):
        """Process news events (right stream)"""
        # Store news in state for later matching
        if self.news_state:
            self.news_state.put(news.ts_ms, news)

# ─── Main ──────────────────────────────────────────────────────────────────

def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # Enable checkpointing for state management
    env.enable_checkpointing(10000)  # checkpoint every 10 seconds

    props = {
        "bootstrap.servers": "localhost:9092,localhost:9093",
        "group.id": "flink-price-news-join",
        "auto.offset.reset": "latest"
    }

    # ── Price stream ──
    price_stream = env.add_source(
        FlinkKafkaConsumer("crypto-prices", SimpleStringSchema(), props)
    ).assign_timestamps_and_watermarks(
        WatermarkStrategy
            .for_bounded_out_of_orderness(Duration.of_seconds(5))
            .with_timestamp_assigner(PriceTimestampAssigner())
    ).map(
        lambda v: CryptoPrice.from_dict(json.loads(v)),
        output_type=Types.PICKLED_BYTE_ARRAY()
    ).key_by(lambda p: p.symbol)

    # ── News stream ──
    news_stream = env.add_source(
        FlinkKafkaConsumer("crypto-news", SimpleStringSchema(), props)
    ).assign_timestamps_and_watermarks(
        WatermarkStrategy
            .for_bounded_out_of_orderness(Duration.of_seconds(30))
            .with_timestamp_assigner(NewsTimestampAssigner())
    ).map(
        lambda v: CryptoNews.from_dict(json.loads(v)),
        output_type=Types.PICKLED_BYTE_ARRAY()
    ).key_by(lambda n: n.symbol)

    # ── Interval Join using CoProcessFunction ──
    # Join window: look for news from 30 minutes before to 5 minutes after each price
    enriched = price_stream.connect(news_stream).process(
        IntervalJoinFunction(
            lower_bound_ms=-30 * 60 * 1000,  # -30 minutes
            upper_bound_ms=5 * 60 * 1000      # +5 minutes
        ),
        output_type=Types.STRING()
    )

    enriched.print("ENRICHED →")

    env.execute("Crypto Price-News Interval Join")

if __name__ == "__main__":
    main()
