import time
import requests
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer

# Configuración
API_KEY = "112bb863875e6df02b91cbb5a4f5bab7"
CITIES = ["Madrid", "Ourense", "Benidorm"]
KAFKA_TOPIC = "weather_api"
SCHEMA_PATH = "src/schemas/weather_reading.avsc"
INTERVAL = 30  # segundos entre cada llamada a la API

# Cargar esquema Avro
value_schema = avro.load(SCHEMA_PATH)

producer_config = {
    'bootstrap.servers': 'localhost:9092',
    'schema.registry.url': 'http://localhost:8081'
}

producer = AvroProducer(producer_config, default_value_schema=value_schema)

def get_weather(city):
    url = f"https://api.openweathermap.org/data/2.5/weather?q={city}&appid={API_KEY}&units=metric"
    response = requests.get(url)
    response.raise_for_status()
    return response.json()

def build_message(data, city):
    return {
        "city": city,
        "temperature": data["main"]["temp"],
        "feels_like": data["main"]["feels_like"],
        "humidity": data["main"]["humidity"],
        "pressure": data["main"]["pressure"],
        "latitude": data["coord"]["lat"],
        "longitude": data["coord"]["lon"],
        "description": data["weather"][0]["description"],
        "event_time": int(time.time() * 1000),
        "wind_speed": data["wind"].get("speed", None)
    }

print("Producer iniciado. Enviando datos meteorológicos a Kafka...")

while True:
    for city in CITIES:
        try:
            data = get_weather(city)
            message = build_message(data, city)
            producer.produce(topic=KAFKA_TOPIC, value=message)
            producer.flush()
            print(f"✅ [{city}] Temp: {message['temperature']}°C | "
                  f"Humedad: {message['humidity']}% | "
                  f"Sensación: {message['feels_like']}°C")
        except Exception as e:
            print(f"❌ Error con {city}: {e}")

    time.sleep(INTERVAL)