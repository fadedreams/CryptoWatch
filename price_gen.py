import asyncio
import json
import requests
import time
from aiokafka import AIOKafkaProducer
from cfg.cfg import config

COINLORE_IDS = {
    "BTC": "90",
    "ETH": "80",
    "TRX": "1958",
    "SOL": "48543",
    "BNB": "2710",
    "XRP": "58",
    "ADA": "257",
    "DOGE": "2",
    "DOT": "45219",
    "LTC": "1",
}

async def fetch_prices(symbols):
    ids = ",".join(COINLORE_IDS[s] for s in symbols if s in COINLORE_IDS)
    url = f"https://api.coinlore.net/api/ticker/?id={ids}"
    r = requests.get(url, timeout=10)
    r.raise_for_status()
    return r.json()

async def main():
    brokers = config["redpanda_brokers"]
    if isinstance(brokers, str):
        brokers = [b.strip() for b in brokers.split(",")]

    producer = AIOKafkaProducer(
        bootstrap_servers=brokers,
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: k.encode()
    )

    await producer.start()
    print("Producer connected")

    symbols = list(COINLORE_IDS.keys())

    try:
        while True:
            prices = await fetch_prices(symbols)
            now_ms = int(time.time() * 1000)

            for p in prices:
                record = {
                    "symbol": p["symbol"],
                    "name": p["name"],
                    "price_usd": p["price_usd"],
                    "percent_change_24h": p["percent_change_24h"],
                    "provider": "coinlore",
                    "provider_timestamp": now_ms
                }

                await producer.send_and_wait(
                    topic="crypto-prices",
                    key=record["symbol"],
                    value=record,
                    timestamp_ms=now_ms
                )

                print(f"Sent {record['symbol']} @ {record['price_usd']}")

            await asyncio.sleep(5)  # fetch every 5 seconds

    except KeyboardInterrupt:
        print("Stopping producer...")

    finally:
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(main())

