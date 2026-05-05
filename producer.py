# producer.py
from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

products = ["Phone", "Laptop", "Shoes"]

while True:
    data = {
        "user_id": random.randint(1, 100),
        "product": random.choice(products),
        "price": random.randint(1000, 50000)
    }

    producer.send("ecommerce", data)
    print("Sent:", data)
    time.sleep(1)