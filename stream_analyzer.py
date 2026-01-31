# stream_analyzer.py
# PyFlink 1.19.1
import os
import json
from datetime import datetime
import time
from pyflink.common import Types, WatermarkStrategy, Configuration, Duration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.datastream.window import TumblingEventTimeWindows, TimeWindow
from pyflink.datastream.functions import ProcessWindowFunction, RuntimeContext, MapFunction
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner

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
            return ts
        except Exception as e:
            return int(time.time() * 1000)

class DebugMapFunction(MapFunction):
    def map(self, value):
        print(f"[DEBUG] Raw message: {value[:150]}")
        record = CryptoRecord.from_dict(json.loads(value))
        print(f"[DEBUG] Parsed: {record.symbol} @ {record.price} @ {record.timestamp_ms}")
        return record

class TrackChange(ProcessWindowFunction):
    def __init__(self):
        self.prev_max_price_state = None
        self.report_file = None
        self.alert_file = None

    def open(self, runtime_context: RuntimeContext):
        self.prev_max_price_state = runtime_context.get_state(
            ValueStateDescriptor("prev_max_price", Types.FLOAT())
        )

        # Initialize file paths
        script_dir = os.path.dirname(os.path.abspath(__file__))
        self.report_file = os.path.join(script_dir, "Ist_report.txt")
        self.alert_file = os.path.join(script_dir, "Alert.txt")

        # Create files if they don't exist
        for filepath in [self.report_file, self.alert_file]:
            if not os.path.exists(filepath):
                with open(filepath, "w") as f:
                    f.write(f"# Started at {datetime.now()}\n")

        print(f"[INIT] Report file: {self.report_file}")
        print(f"[INIT] Alert file: {self.alert_file}")

    def process(self, key: str, context: ProcessWindowFunction.Context, elements):
        elements_list = list(elements)

        print(f"[WINDOW] Processing window for {key}, elements: {len(elements_list)}")

        if not elements_list:
            return

        window: TimeWindow = context.window()
        start_dt = datetime.fromtimestamp(window.start / 1000)
        end_dt = datetime.fromtimestamp(window.end / 1000)
        window_start = start_dt.strftime("%Y-%m-%d %H:%M:%S")
        window_end = end_dt.strftime("%Y-%m-%d %H:%M:%S")

        max_price = max(el.price for el in elements_list)
        min_price = min(el.price for el in elements_list)

        prev_max_price = self.prev_max_price_state.value()
        if prev_max_price is None:
            prev_max_price = 0.0

        price_change_pct = 0.0
        if prev_max_price > 0:
            price_change_pct = ((max_price - prev_max_price) / prev_max_price) * 100

        line = (
            f"{window_start} - {window_end}, "
            f"symbol={key}, "
            f"min_price={min_price:.8f}, max_price={max_price:.8f}, "
            f"price_change_pct={price_change_pct:.2f}, "
            f"min_vol_proxy={min_price:.8f}, max_vol_proxy={max_price:.8f}"
        )

        print(f"[OUTPUT] {line}")

        # Write to report file
        try:
            with open(self.report_file, "a") as f:
                f.write(line + "\n")
        except Exception as e:
            print(f"[ERROR] Failed to write report: {e}")

        # Check if alert condition is met (±5% change)
        if prev_max_price > 0 and abs(price_change_pct) > 5.0:
            alert_msg = (
                f"ALERT: {window_start} - {window_end}, "
                f"symbol={key}, "
                f"max_price={max_price:.8f}, "
                f"prev_max_price={prev_max_price:.8f}, "
                f"price_change_pct={price_change_pct:.2f}%"
            )
            print(f"[ALERT] {alert_msg}")

            # Write alert to Alert.txt
            try:
                with open(self.alert_file, "a") as f:
                    f.write(alert_msg + "\n")
                print(f"[ALERT] Written to {self.alert_file}")
            except Exception as e:
                print(f"[ERROR] Failed to write alert: {e}")

        self.prev_max_price_state.update(max_price)

        # Still yield for downstream operators (like print)
        yield line + "\n"

def main():
    config = Configuration()
    config.set_string("execution.runtime-mode", "streaming")
    config.set_string("python.execution-mode", "process")

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)

    script_dir = os.path.dirname(os.path.abspath(__file__))
    jars_dir = os.path.join(script_dir, "jars")

    env.add_jars(
        f"file://{os.path.join(jars_dir, 'flink-connector-kafka-3.2.0-1.19.jar')}",
        f"file://{os.path.join(jars_dir, 'kafka-clients-3.2.3.jar')}"
    )

    properties = {
        "bootstrap.servers": "localhost:9092,localhost:9093",
        "group.id": "flink-crypto-analyzer-local",
        "auto.offset.reset": "latest"
    }

    kafka_consumer = FlinkKafkaConsumer(
        topics="crypto-prices",
        deserialization_schema=SimpleStringSchema(),
        properties=properties
    )

    print("Starting Flink job...")
    print("Connecting to Kafka...")

    stream = env.add_source(kafka_consumer) \
        .assign_timestamps_and_watermarks(
            WatermarkStrategy
                .for_bounded_out_of_orderness(Duration.of_seconds(5))
                .with_timestamp_assigner(CryptoTimestampAssigner())
        )

    parsed = stream.map(
        DebugMapFunction(),
        output_type=Types.PICKLED_BYTE_ARRAY()
    )

    windowed = parsed \
        .key_by(lambda rec: rec.symbol, key_type=Types.STRING()) \
        .window(TumblingEventTimeWindows.of(Time.seconds(15))) \
        .process(TrackChange(), output_type=Types.STRING())

    # Just print to console - file writing handled in ProcessWindowFunction
    windowed.print()

    print("Job submitted. Waiting for data...")
    env.execute("Crypto 15-sec Window Statistics with Change % and Alerts")

if __name__ == "__main__":
    main()
