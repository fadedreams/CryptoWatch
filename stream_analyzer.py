# stream_analyzer.py
import json
from datetime import datetime
from pyflink.common import Types, WatermarkStrategy, Configuration
from pyflink.common.serialization import SimpleStringSchema, JsonRowDeserializationSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.window import TumblingEventTimeWindows, TimeWindow
from pyflink.datastream.functions import ProcessWindowFunction, RuntimeContext
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.common.time import Time
from pyflink.datastream.connectors.file_system import FileSink, OutputFileConfig
from pyflink.common import Encoder

class CryptoRecord:
    def __init__(self, symbol: str, price: float, timestamp_ms: int):
        self.symbol = symbol
        self.price = price  # we'll use price as proxy for both "price" and "volume" here
        self.timestamp_ms = timestamp_ms  # for event time

    @staticmethod
    def from_dict(d: dict) -> 'CryptoRecord':
        return CryptoRecord(
            symbol=d['symbol'],
            price=float(d['price_usd']),
            timestamp_ms=int(d['provider_timestamp'])
        )


class TrackChange(ProcessWindowFunction):
    def __init__(self):
        self.prev_max_price_state = None
        # self.prev_max_vol_state = None   # uncomment + implement when you have real volume

    def open(self, runtime_context: RuntimeContext):
        self.prev_max_price_state = runtime_context.get_state(
            ValueStateDescriptor("prev_max_price", Types.FLOAT(), 0.0)
        )
        # self.prev_max_vol_state = runtime_context.get_state(
        #     ValueStateDescriptor("prev_max_vol", Types.FLOAT(), 0.0)
        # )

    def process(self, key: str, context: ProcessWindowFunction.Context,
                elements: list, collector) -> None:

        if not elements:
            return

        window: TimeWindow = context.window()
        start_dt = datetime.fromtimestamp(window.get_start() / 1000)
        end_dt   = datetime.fromtimestamp(window.get_end() / 1000)
        window_start = start_dt.strftime("%Y-%m-%d %H:%M:%S")
        window_end   = end_dt.strftime("%Y-%m-%d %H:%M:%S")

        max_price = max(el.price for el in elements)
        min_price = min(el.price for el in elements)

        # Placeholder: using price range as proxy — replace with real volume when available
        max_vol_proxy = max_price
        min_vol_proxy = min_price

        prev_max_price = self.prev_max_price_state.value() or 0.0
        # prev_max_vol   = self.prev_max_vol_state.value() or 0

        price_change_pct = 0.0
        if prev_max_price > 0:
            price_change_pct = ((max_price - prev_max_price) / prev_max_price) * 100

        # vol_change_pct = 0.0
        # if prev_max_vol > 0:
        #     vol_change_pct = ((max_vol_proxy - prev_max_vol) / prev_max_vol) * 100

        line = (
            f"{window_start} - {window_end}, "
            f"symbol={key}, "
            f"min_price={min_price:.8f}, max_price={max_price:.8f}, "
            f"price_change_pct={price_change_pct:.2f}, "
            f"min_vol_proxy={min_vol_proxy:.8f}, max_vol_proxy={max_vol_proxy:.8f}"
            # f", vol_change_pct={vol_change_pct:.2f}"
        )

        collector.collect(line + "\n")

        # Update state for next window
        self.prev_max_price_state.update(max_price)
        # self.prev_max_vol_state.update(max_vol_proxy)


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)  # adjust as needed

    # ── Kafka Source (Redpanda) ───────────────────────────────────────
    brokers = "redpanda-1:29092,redpanda-2:29093"  # internal docker network

    source = KafkaSource.builder() \
        .set_bootstrap_servers(brokers) \
        .set_topics("crypto-prices") \
        .set_group_id("flink-crypto-analyzer") \
        .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .build()

    # Or use JsonRowDeserializationSchema if you prefer Table-like rows (more complex)
    # But here we deserialize manually for simplicity

    stream = env.from_source(
        source,
        WatermarkStrategy.for_monotonous_timestamps()
            .with_timestamp_assigner(
                lambda event_str, _ts: json.loads(event_str)['provider_timestamp']
            ),
        "Kafka Crypto Prices"
    )

    # Parse JSON → custom object
    parsed = stream.map(
        lambda json_str: CryptoRecord.from_dict(json.loads(json_str)),
        output_type=Types.PICKLED_OBJECT()  # or create custom TypeInformation
    )

    # Key by symbol + 1-minute tumbling event-time windows
    windowed = parsed \
        .key_by(lambda rec: rec.symbol, key_type=Types.STRING()) \
        .window(TumblingEventTimeWindows.of(Time.minutes(1))) \
        .process(TrackChange(), output_type=Types.STRING())

    # Write to local text file (in container → mount volume if needed)
    # For production consider better sink (Kafka, S3, etc.)
    output_path = "file:///Ist_report.txt"  # local in container

    windowed.sink_to(
        FileSink.for_row_format(
            output_path,
            Encoder.simple_string_encoder()
        )
        .with_output_file_config(
            OutputFileConfig.builder()
                .with_part_prefix("crypto-stats")
                .with_part_suffix(".txt")
                .build()
        )
        .build()
    )

    env.execute("Crypto 1-min Window Statistics with Change %")


if __name__ == "__main__":
    main()
