import json
from datetime import datetime
from typing import List
import ccxt
import pandas as pd
from kafka import KafkaProducer
from cfg.cfg import config   # ← keep your existing config (or move brokers there)

def get_producer(brokers: List[str]):
    producer = KafkaProducer(
        bootstrap_servers=brokers,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    return producer


def produce_historical_price(
    redpanda_client: KafkaProducer,
    topic: str,
    start_date: str,          # '2024-01-01'
    end_date: str,            # '2024-06-08'
    symbol: str,              # e.g. 'BTC/USDT', 'ETH/USDT', 'SOL/USDT'
    exchange_name: str = 'binance'
):
    # Initialize exchange (public data → no api key needed)
    exchange_class = getattr(ccxt, exchange_name)
    exchange = exchange_class({
        'enableRateLimit': True,   # very important — prevents bans
        'options': {
            'defaultType': 'spot',     # 'spot', 'future', 'swap' etc.
        }
    })

    start_ts = int(datetime.strptime(start_date, '%Y-%m-%d').timestamp() * 1000)
    end_ts   = int(datetime.strptime(end_date,   '%Y-%m-%d').timestamp() * 1000)

    timeframe = '1m'           # 1 minute candles
    all_ohlcv = []

    since = start_ts
    while since < end_ts:
        try:
            ohlcv = exchange.fetch_ohlcv(
                symbol,
                timeframe,
                since=since,
                limit=1000               # most exchanges allow 500–1500
            )
            if not ohlcv:
                break

            all_ohlcv.extend(ohlcv)
            since = ohlcv[-1][0] + 1     # next batch starts right after last candle
            print(f"Fetched {len(ohlcv)} candles → up to {exchange.iso8601(since)}")

        except Exception as e:
            print(f"Error fetching from {since}: {e}")
            break  # or implement retry/backoff

    if not all_ohlcv:
        print("No data returned.")
        return

    # Convert to DataFrame (very similar shape to Alpaca)
    df = pd.DataFrame(all_ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
    df['timestamp'] = pd.to_datetime(df['timestamp'], unit='ms')   # human-readable
    df['symbol'] = symbol.replace('/', '')   # e.g. BTCUSDT

    records = json.loads(df.to_json(orient='records'))

    for record in records:
        record['provider'] = f'ccxt-{exchange_name}'
        record['symbol'] = symbol   # keep original format BTC/USDT if you prefer

        try:
            future = redpanda_client.send(
                topic=topic,
                key=record['symbol'],
                value=record,
                timestamp_ms=record['timestamp']   # already in ms
            )
            _ = future.get(timeout=10)
            print(f"Record sent successfully for {record['timestamp']}")
        except Exception as e:
            print(f"Error sending message for {symbol}: {e.__class__.__name__} - {e}")


if __name__ == '__main__':
    redpanda_client = get_producer(config['redpanda_brokers'])

    produce_historical_price(
        redpanda_client,
        topic='crypto-prices',          # ← maybe change topic name?
        start_date='2024-01-01',
        end_date='2024-06-08',
        symbol='BTC/USDT',              # ← crypto pair format
        exchange_name='binance'         # try also: bybit, okx, kraken, coinbase, etc.
    )

    redpanda_client.close()
