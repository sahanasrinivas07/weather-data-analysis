from kafka import KafkaConsumer
import json

TOPIC_NAME = "weather"
KAFKA_SERVER = "localhost:9092"

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=[KAFKA_SERVER],
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True
)

print("Listening for weather data...\n")
for message in consumer:
    print(f"Received: {message.value}")
