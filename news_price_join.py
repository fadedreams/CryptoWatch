# news_price_join.py
# Real Kafka version with connect/process pattern

import json
from datetime import datetime
from pyflink.common import Types, WatermarkStrategy, Duration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.datastream.functions import CoProcessFunction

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
            ts_ms=d.get('provider_timestamp', 0)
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
            ts_ms=d.get('event_timestamp_ms', 0)
        )

# ─── Timestamp Assigners ───────────────────────────────────────────────────

class PriceTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value.ts_ms

class NewsTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value.ts_ms

# ─── Join Function ─────────────────────────────────────────────────────────

class PriceNewsJoinFunction(CoProcessFunction):
    """Join price and news events - emit when both are available"""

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
            yield self._create_enriched(price, news)

    def process_element2(self, news: CryptoNews, ctx):
        """Process news events"""
        symbol = news.symbol
        self.news_buffer[symbol] = news

        # Check if we have matching price
        if symbol in self.price_buffer:
            price = self.price_buffer[symbol]
            yield self._create_enriched(price, news)

    def _create_enriched(self, price: CryptoPrice, news: CryptoNews):
        """Create enriched record"""
        result = {
            "symbol": price.symbol,
            "price_usd": round(price.price, 2),
            "price_ts": datetime.fromtimestamp(price.ts_ms / 1000).strftime("%H:%M:%S"),
            "sentiment": news.sentiment,
            "headline": news.headline,
            "news_ts": datetime.fromtimestamp(news.ts_ms / 1000).strftime("%H:%M:%S"),
            "time_diff_sec": round((price.ts_ms - news.ts_ms) / 1000, 1),
            "alert": "STRONG_SENTIMENT" if abs(news.sentiment) > 0.6 else "normal"
        }

        if abs(news.sentiment) > 0.6:
            print(f"[ALERT] {price.symbol}: sentiment={news.sentiment:.2f} @ USD {price.price:.2f}")

        return json.dumps(result, indent=2)

# ─── Main ──────────────────────────────────────────────────────────────────

def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # Add your existing Kafka connector JARs
    jar_path = "/home/m/prj/kf1/jars"
    env.add_jars(
        f"file://{jar_path}/flink-sql-connector-kafka-3.2.0-1.19.jar",
        f"file://{jar_path}/kafka-clients-3.7.0.jar"
    )

    props = {
        "bootstrap.servers": "localhost:9092,localhost:9093",
        "group.id": "flink-price-news-join",
        "auto.offset.reset": "latest"
    }

    # ── Price stream ──
    price_stream = env.add_source(
        FlinkKafkaConsumer("crypto-prices", SimpleStringSchema(), props)
    ).map(
        lambda s: CryptoPrice.from_json(s),
        output_type=Types.PICKLED_BYTE_ARRAY()
    ).assign_timestamps_and_watermarks(
        WatermarkStrategy
            .for_bounded_out_of_orderness(Duration.of_seconds(5))
            .with_timestamp_assigner(PriceTimestampAssigner())
    ).key_by(lambda p: p.symbol)

    # ── News stream ──
    news_stream = env.add_source(
        FlinkKafkaConsumer("crypto-news", SimpleStringSchema(), props)
    ).map(
        lambda s: CryptoNews.from_json(s),
        output_type=Types.PICKLED_BYTE_ARRAY()
    ).assign_timestamps_and_watermarks(
        WatermarkStrategy
            .for_bounded_out_of_orderness(Duration.of_seconds(30))
            .with_timestamp_assigner(NewsTimestampAssigner())
    ).key_by(lambda n: n.symbol)

    # ── Connect and join ──
    enriched = price_stream \
        .connect(news_stream) \
        .process(PriceNewsJoinFunction(), output_type=Types.STRING())

    enriched.print("ENRICHED →")

    env.execute("Crypto Price-News Join")

if __name__ == "__main__":
    main()
