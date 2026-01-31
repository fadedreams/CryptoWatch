# stream_analyzer.py   # Fixed for PyFlink 1.19.1
import json
from datetime import datetime
import time
from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.datastream.window import TumblingEventTimeWindows, TimeWindow
from pyflink.datastream.functions import ProcessWindowFunction, RuntimeContext, TimestampAssigner
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.common.time import Time
from pyflink.datastream.connectors.file_system import FileSink, OutputFileConfig
from pyflink.common import Encoder

class CryptoRecord:
    def __init__(self, symbol: str, price: float, timestamp_ms: int):
        self.symbol = symbol
        self.price = price
        self.timestamp_ms = timestamp_ms

    @staticmethod
    def from_dict(d: dict) -> 'CryptoRecord':
        ts = d.get('provider_timestamp')
        if ts is None:
            ts = int(time.time() * 1000)
            print(f"Warning: 'provider_timestamp' missing → using current time: {ts}")
        return CryptoRecord(
            symbol=d.get('symbol', 'UNKNOWN'),
            price=float(d.get('price_usd', 0.0)),
            timestamp_ms=ts
        )


class CryptoTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        try:
            d = json.loads(value)
            ts = d.get('provider_timestamp')
            if ts is None:
                ts = int(time.time() * 1000)
                print(f"TS missing → fallback: {ts}")
            return ts
        except Exception as e:
            print(f"TS parse error: {e}")
            return int(time.time() * 1000)


class TrackChange(ProcessWindowFunction):
    def __init__(self):
        self.prev_max_price_state = None

    def open(self, runtime_context: RuntimeContext):
        self.prev_max_price_state = runtime_context.get_state(
            ValueStateDescriptor("prev_max_price", Types.FLOAT(), 0.0)
        )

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

        max_vol_proxy = max_price
        min_vol_proxy = min_price

        prev_max_price = self.prev_max_price_state.value() or 0.0

        price_change_pct = 0.0
        if prev_max_price > 0:
            price_change_pct = ((max_price - prev_max_price) / prev_max_price) * 100

        line = (
            f"{window_start} - {window_end}, "
            f"symbol={key}, "
            f"min_price={min_price:.8f}, max_price={max_price:.8f}, "
            f"price_change_pct={price_change_pct:.2f}, "
            f"min_vol_proxy={min_vol_proxy:.8f}, max_vol_proxy={max_vol_proxy:.8f}"
        )

        collector.collect(line + "\n")

        self.prev_max_price_state.update(max_price)


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)

    # Add required JARs
    env.add_jars(
        "file:///home/m/prj/kf1/jars/flink-connector-kafka-3.2.0-1.19.jar",
        "file:///home/m/prj/kf1/jars/kafka-clients-3.2.3.jar"  # adjust version if different
    )

    properties = {
        "bootstrap.servers": "localhost:9092,localhost:9093",
        "group.id": "flink-crypto-analyzer-local",
        "auto.offset.reset": "earliest"
    }

    kafka_consumer = FlinkKafkaConsumer(
        topics="crypto-prices",
        deserialization_schema=SimpleStringSchema(),
        properties=properties
    )

    stream = env.add_source(kafka_consumer) \
        .assign_timestamps_and_watermarks(
            WatermarkStrategy
                .for_monotonous_timestamps()
                .with_timestamp_assigner(CryptoTimestampAssigner())
        )

    parsed = stream.map(
        lambda value: CryptoRecord.from_dict(json.loads(value)),
        output_type=Types.PICKLED_BYTE_ARRAY()
    )

    windowed = parsed \
        .key_by(lambda rec: rec.symbol, key_type=Types.STRING()) \
        .window(TumblingEventTimeWindows.of(Time.minutes(1))) \
        .process(TrackChange(), output_type=Types.STRING())

    output_path = "file:///home/m/prj/kf1/Ist_report.txt"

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
