#producer code
from kafka import KafkaProducer
import json
import time
import random

# Initialize producer
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Function to create fake ride events
def generate_event():
    return {
        "ride_id": random.randint(1000, 9999),
        "driver_id": random.randint(1, 50),
        "lat": round(random.uniform(18.0, 28.0), 6),
        "lon": round(random.uniform(70.0, 85.0), 6),
        "timestamp": time.time()
    }

print("Producing events...")

while True:
    event = generate_event()
    producer.send("ride_events", event)
    print("Sent:", event)
    time.sleep(1)
