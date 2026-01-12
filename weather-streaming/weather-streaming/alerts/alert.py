from kafka import KafkaConsumer
import json

# Kafka setup
KAFKA_TOPIC = "weather"
KAFKA_SERVER = "localhost:9092"

# Create Kafka Consumer
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=[KAFKA_SERVER],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    enable_auto_commit=True,
    group_id='weather-alert-group'
)

print("🔔 Weather Alert System is now running...")

# Define alert thresholds
TEMP_THRESHOLD = 35   # °C
HUMIDITY_THRESHOLD = 80  # %
PRESSURE_THRESHOLD = 1005

for message in consumer:
    data = message.value
    city = data.get("city")
    temp = data.get("temperature")
    humidity = data.get("humidity")
    pressure = data.get("pressure")
    weather = data.get("weather")

    print(f"Received: {data}")

    alerts = []
    if temp and temp > TEMP_THRESHOLD:
        alerts.append(f"🔥 High Temperature Alert: {temp}°C")
    if humidity and humidity > HUMIDITY_THRESHOLD:
        alerts.append(f"💧 High Humidity Alert: {humidity}%")
    if pressure and pressure < PRESSURE_THRESHOLD:
        alerts.append(f"⚠️ Low Pressure Alert: {pressure} hPa")
    if weather and weather.lower() in ["rain", "storm", "thunderstorm"]:
        alerts.append(f"🌩️ Weather Alert: {weather}")

    if alerts:
        print(f"\n🚨 ALERT for {city} 🚨")
        for alert in alerts:
            print(alert)
        print("-" * 50)
