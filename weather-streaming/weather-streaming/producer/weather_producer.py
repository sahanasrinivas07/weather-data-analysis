import requests
import json
import time
from kafka import KafkaProducer


API_KEY = "19beda62b8f556ed2457ec34ea60f132"        
CITY = "Bangalore"
KAFKA_TOPIC = "weather"
KAFKA_SERVER = "localhost:9092"
INTERVAL = 60  

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def get_weather_data():
    """Fetch live weather data for the given city."""
    url = f"http://api.openweathermap.org/data/2.5/weather?q={CITY}&appid={API_KEY}&units=metric"
    response = requests.get(url)
    if response.status_code == 200:
        data = response.json()
        weather_info = {
            "city": CITY,
            "temperature": data["main"]["temp"],
            "humidity": data["main"]["humidity"],
            "pressure": data["main"]["pressure"],
            "weather": data["weather"][0]["main"]
        }
        return weather_info
    else:
        print("Error fetching data:", response.status_code)
        return None

def send_to_kafka():
    """Fetch data and send to Kafka topic in intervals."""
    while True:
        weather_data = get_weather_data()
        if weather_data:
            producer.send(KAFKA_TOPIC, value=weather_data)
            print(f"Sent data: {weather_data}")
        else:
            print("No data sent this cycle.")
        time.sleep(INTERVAL)

if __name__ == "__main__":
    print(f"Starting Weather Producer for {CITY} ...")
    send_to_kafka()
