import requests
import pandas as pd
import joblib
from sklearn.linear_model import LinearRegression
from sklearn.metrics import r2_score, mean_squared_error
import numpy as np

# Exportar datos de Elasticsearch a CSV
print("Exportando datos de Elasticsearch...")
response = requests.get(
    "http://localhost:9200/weather_api/_search?size=1000",
    headers={"Content-Type": "application/json"},
    json={"query": {"match_all": {}}}
)

hits = response.json()["hits"]["hits"]
records = []
for hit in hits:
    source = hit["_source"]
    records.append({
        "temperature": source["temperature"],
        "humidity": source["humidity"],
        "feels_like": source["feels_like"]
    })

df = pd.DataFrame(records)
df.to_csv("data/training/training_data.csv", index=False)
print(f"✅ {len(df)} registros exportados a data/training/training_data.csv")

# Entrenar modelo
print("Entrenando modelo...")
X = df[["temperature", "humidity"]].values
y = df["feels_like"].values

model = LinearRegression()
model.fit(X, y)

# Métricas
y_pred = model.predict(X)
r2 = r2_score(y, y_pred)
mse = mean_squared_error(y, y_pred)

print(f"✅ Modelo entrenado")
print(f"   R²:  {r2:.4f}")
print(f"   MSE: {mse:.4f}")

# Guardar modelo
joblib.dump(model, "flink-usrlib/temp_model.joblib")
print("✅ Modelo guardado en flink-usrlib/temp_model.joblib")