# news_price_join.py
# PyFlink 1.19.x — Interval Join example: price enriched with recent news

import json
import time
from datetime import datetime
from pyflink.common import Types, WatermarkStrategy, Duration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.datastream.functions import ProcessJoinFunction, MapFunction, RuntimeContext
from pyflink.datastream.window import Time
from pyflink.common.time import Time as FlinkTime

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
        return f"Price({self.symbol}, ${self.price:.2f})"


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
        return f"News({self.symbol}, sent={self.sentiment:.2f}, '{self.headline[:30]}...')"


# ─── Timestamp Assigners ───────────────────────────────────────────────────

class PriceTimestampAssigner:
    def extract_timestamp(self, value, _record_timestamp):
        try:
            d = json.loads(value)
            return d.get('provider_timestamp', int(time.time() * 1000))
        except:
            return int(time.time() * 1000)


class NewsTimestampAssigner:
    def extract_timestamp(self, value, _record_timestamp):
        try:
            d = json.loads(value)
            return d.get('event_timestamp_ms', int(time.time() * 1000))
        except:
            return int(time.time() * 1000)


# ─── Join Processor ────────────────────────────────────────────────────────

class PriceNewsEnricher(ProcessJoinFunction):
    def process_element(self, price: CryptoPrice, news: CryptoNews, ctx):
        enriched = {
            "symbol": price.symbol,
            "price_usd": price.price,
            "price_ts": datetime.fromtimestamp(price.ts_ms / 1000).strftime("%H:%M:%S"),
            "news_sentiment": news.sentiment,
            "news_headline": news.headline,
            "news_ts": datetime.fromtimestamp(news.ts_ms / 1000).strftime("%H:%M:%S"),
            "time_diff_min": round((price.ts_ms - news.ts_ms) / 60000, 1),
            "enriched_at": int(time.time() * 1000)
        }

        # Optional: simple alert logic
        if abs(news.sentiment) > 0.6 and abs(price.price - 10000) > 500:  # dummy condition
            print(f"[ALERT] Strong sentiment + price move: {enriched['symbol']}")

        yield json.dumps(enriched, indent=2) + "\n"


# ─── Main ──────────────────────────────────────────────────────────────────

def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)  # keep simple for local testing

    # Add your Kafka connector jars here (same as your original file)
    # env.add_jars(...)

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
    )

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
    )

    # ── Interval Join ──
    # For each PRICE event → look for NEWS in [-30 min, +5 min]
    enriched = price_stream \
        .key_by(lambda p: p.symbol) \
        .interval_join(news_stream.key_by(lambda n: n.symbol)) \
        .between(FlinkTime.minutes(-30), FlinkTime.minutes(5)) \
        .process(PriceNewsEnricher(), output_type=Types.STRING())

    enriched.print("ENRICHED PRICE + NEWS →")

    env.execute("Crypto Price-News Interval Join Example")


if __name__ == "__main__":
    main()
