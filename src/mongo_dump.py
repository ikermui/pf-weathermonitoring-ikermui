import time
import pymongo
import requests

# Configuración
ELASTIC_HOST = "http://localhost:9200"
MONGO_URI = "mongodb://localhost:27017/?directConnection=true"
MONGO_DB = "weather"
MONGO_COLLECTION = "readings"
INTERVAL = 60

# Conexión a MongoDB
mongo_client = pymongo.MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB]
collection = db[MONGO_COLLECTION]

print("mongo_dump.py iniciado. Volcando datos a MongoDB periódicamente...")

while True:
    try:
        response = requests.get(f"{ELASTIC_HOST}/weather_api/_search?size=100&sort=event_time:desc")
        data = response.json()
        
        hits = data.get("hits", {}).get("hits", [])
        
        if hits:
            for hit in hits:
                doc = hit["_source"]
                collection.update_one(
                    {"event_time": doc["event_time"], "city": doc["city"]},
                    {"$set": doc},
                    upsert=True
                )
            print(f"✅ Volcados {len(hits)} documentos a MongoDB")
        else:
            print("⚠️ No hay datos en Elasticsearch todavía")

    except Exception as e:
        print(f"❌ Error: {e}")

    time.sleep(INTERVAL)