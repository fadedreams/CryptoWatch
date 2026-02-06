# stream_price_aiokafka.py
import asyncio
import json
from aiokafka import AIOKafkaConsumer
from datetime import datetime

async def consume():
    consumer = AIOKafkaConsumer(
        'crypto-prices',
        bootstrap_servers='localhost:9092',
        group_id='price-stream',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )
    await consumer.start()
    try:
        async for msg in consumer:
            ts = datetime.utcnow()
            print(f"{msg.key.decode()} -> {msg.value['price_usd']} at {ts}")
    finally:
        await consumer.stop()

asyncio.run(consume())
