from kafka import KafkaConsumer
import json

# Initialize consumer
consumer = KafkaConsumer(
    "ride_events",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    auto_offset_reset="earliest",
    enable_auto_commit=True
)

print("Listening to Kafka topic 'ride_events'...")

# Poll messages continuously
for message in consumer:
    print("Received:", message.value)
