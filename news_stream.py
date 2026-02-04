# news_stream.py
import asyncio
import json
import random
import time
from aiokafka import AIOKafkaProducer
from cfg.cfg import config  # assuming you have the same config as price_gen.py

# Same symbols as your price generator
SYMBOLS = ["BTC", "ETH", "TRX", "SOL", "BNB", "XRP", "ADA", "DOGE", "DOT", "LTC"]

# Fake headlines with sentiment bias
HEADLINES = [
    ("Bitcoin ETF sees record inflows", 0.75),
    ("Ethereum upgrade delayed again", -0.45),
    ("Solana network congestion reported", -0.30),
    ("Ripple wins partial SEC case", 0.65),
    ("Dogecoin meme surge on social media", 0.40),
    ("Market fears new regulation wave", -0.60),
    ("Major whale accumulates BTC", 0.55),
    ("Cardano smart contract milestone", 0.50),
    ("Binance adds new trading pair", 0.35),
    ("Crypto winter fears return", -0.70),
]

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
    print("News producer connected")

    try:
        while True:
            symbol = random.choice(SYMBOLS)
            headline, base_sentiment = random.choice(HEADLINES)
            # Add some randomness to sentiment
            sentiment = round(base_sentiment + random.uniform(-0.25, 0.25), 2)
            sentiment = max(-1.0, min(1.0, sentiment))

            now_ms = int(time.time() * 1000)

            record = {
                "symbol": symbol,
                "headline": headline,
                "sentiment_score": sentiment,
                "event_timestamp_ms": now_ms,
                "source": "simulated-news"
            }

            await producer.send_and_wait(
                topic="crypto-news",
                key=record["symbol"],
                value=record,
                timestamp_ms=now_ms
            )
            print(f"Sent news → {symbol} | {headline} | sentiment={sentiment}")

            # News is infrequent → sleep longer (30–120 seconds)
            await asyncio.sleep(random.uniform(30, 120))

    except KeyboardInterrupt:
        print("Stopping news producer...")
    finally:
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(main())
