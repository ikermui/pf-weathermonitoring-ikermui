# Introducción

Este proyecto implementa un pipeline completo de ingesta y procesamiento de datos meteorológicos en tiempo real, utilizando Apache Kafka como núcleo de comunicación entre los distintos sistemas.
La idea es que cada 30 segundos se consulte la API de OpenWeatherMap para obtener datos de temperatura, humedad, presión y otros parámetros de tres ciudades (en mi caso elegí Madrid, Ourense y Benidorm). Esos datos viajan a través de un ecosistema de herramientas y terminan almacenados y procesados en multiples sistemas, pasando por un modelo de Machine Learning que predice la sensación térmica en tiempo real.
El sistema se divide en cuatro bloques principales:
**Ingesta**: Un productor Python (src/producer.py) recoge los datos de OpenWeatherMap y los publica en Kafka serializados con Avro, garantizando que el formato de los mensajes está siempre validado contra un contrato definido en Schema Registry.
**Almacenamiento intermedio**: Kafka Connect mueve automáticamente esos datos hacia Elasticsearch (que es donde se almacenan para consulta y análisis) y desde MongoDB hacia Kafka de vuelta, creando el ciclo que alimenta a Apache Flink.
**Procesamiento en streaming**: ksqlDB aplica filtros y agregaciones sobre el stream en tiempo real (alertas de temperatura extrema, medias por ventanas temporales). Luego Apache Flink aplica un modelo de regresión lineal para predecir la sensación térmica de cada evento.
**Almacenamiento final**: Los resultados del modelo de Flink llegan a ClickHouse, una base de datos analítica especialmente diseñada para este tipo de datos de series temporales.

![Arquitectura](images/arquitectura.png)

## Sobre la elección de bases de datos

Elegí **Elasticsearch** como DynamicDB por varios motivos: esta diseñado para indexar y buscar documentos JSON de forma muy eficiente y es una tecnología ampliamente usada en entornos de monitorizacion y observabilidad. Su conector se instala con `confluent-hub install confluentinc/kafka-connect-elasticsearch:latest`.
Elegí **ClickHouse** como BD Tabular porque es una base de datos analítica columnar de código abierto, optimizada para consultas analíticas sobre grandes volúmenes de datos de series temporales, que justamente es el tipo de datos que genera este sistema. A diferencia de la mayoría de bases de datos relacionales, ClickHouse está diseñado para ingerir millones de filas por segundo y consultarlas con muy baja latencia. Su conectar está disponible en Confluent Hub como `clickhouse/clickhouse-kafka-connect:latest`. Intenté implementar MySQL para la BD Tabular pero el conector JDBC que había en Confluent Hub solo estaba disponible en modalidad Confluent Cloud, sin opción de instalación self-managed mediante confluent-hub install.

## Enlaces

- Elasticsearch: https://www.confluent.io/hub/confluentinc/kafka-connect-elasticsearch
- ClickHouse: https://www.confluent.io/hub/clickhouse/clickhouse-kafka-connect

# Despliegue

## Prerequisitos

- Docker Desktop instalado y corriendo
- Python 3.10+ con **UV** instalado
- API Key de OpenWeatherMap

## 1. Clonar el repositorio e instalar dependencias

```bash
git clone
cd proyectofinal_weather-monitoring_IkerMuinos
uv install
```

## 2. Levantar el entorno Docker

```bash
cd orchestration
docker compose up -d --build
```
El `--build` es necesario para construir las imágenes de Kafka Connect y Flink con los plugins y dependencias instaladas la primera vez, puede tardar varios minutos.

## 3. Inicializar el Replica Set de MongoDB

MongoDB debe iniciarse en modo Replica Set para que el Source Connector pueda usar Change Streams.

```bash
docker exec -it mongodb mongosh --eval "rs.initiate({_id: 'rs0', members: [{_id: 0, host: 'mongodb:27017'}]})"
```

## 4. Registrar los conectores de Kafka Connect

Espera a que los servicios estén listos (30-60 segundos aprox) y registra los 3 conectores.

Si usas Windows (Powershell):

```powershell
# Elasticsearch Sink Connector
Invoke-RestMethod -Method Post -Uri http://localhost:8083/connectors `
  -ContentType "application/json" `
  -InFile "orchestration/dockerfiles/dynamicdb_connector/dynamicdb-sink.json"

# MongoDB Source Connector
Invoke-RestMethod -Method Post -Uri http://localhost:8083/connectors `
  -ContentType "application/json" `
  -InFile "orchestration/dockerfiles/mongodb_connector/mongo-source.json"

# ClickHouse Sink Connector
Invoke-RestMethod -Method Post -Uri http://localhost:8083/connectors `
  -ContentType "application/json" `
  -InFile "orchestration/dockerfiles/tabular_connector/tabular-sink.json"
```

El Linux/Mac usar los scripts .sh:

```bash
bash orchestration/dockerfiles/dynamicdb_connector/register-dynamic-connector.sh
bash orchestration/dockerfiles/mongodb_connector/register-mongo-connector.sh
bash orchestration/dockerfiles/tabular_connector/register-tabular-connector.sh
```

## 5. Iniciar el productor

```bash
uv run src/producer.py
```

## 6. Iniciar el volcado a MongoDB

En otra terminal:

```bash
uv run src/mongo_dump.py
```

## 7. Configurar Apache Flink

Dar permisos y copiar ficheros necesarios:

```bash
docker exec -u root -it flink-taskmanager chmod 777 /opt/flink/usrlib
docker exec -u root -it flink-sql-client chmod 777 /opt/flink/usrlib

docker cp flink-usrlib/heat_index_udf.py flink-sql-client:/opt/flink/usrlib/heat_index_udf.py
docker cp flink-usrlib/heat_index_udf.py flink-taskmanager:/opt/flink/usrlib/heat_index_udf.py
docker cp data/training/training_data.csv flink-sql-client:/opt/flink/usrlib/training_data.csv
docker cp data/training/training_data.csv flink-taskmanager:/opt/flink/usrlib/training_data.csv
```

Entrenar el modelo en ambos contenedores:

```bash
docker exec -it flink-taskmanager python3 -c "
import pandas as pd, joblib
from sklearn.linear_model import LinearRegression
df = pd.read_csv('/opt/flink/usrlib/training_data.csv')
model = LinearRegression().fit(df[['temperature','humidity']].values, df['feels_like'].values)
joblib.dump(model, '/opt/flink/usrlib/heat_model.joblib')
print('Modelo guardado en taskmanager')
"

docker exec -it flink-sql-client python3 -c "
import pandas as pd, joblib
from sklearn.linear_model import LinearRegression
df = pd.read_csv('/opt/flink/usrlib/training_data.csv')
model = LinearRegression().fit(df[['temperature','humidity']].values, df['feels_like'].values)
joblib.dump(model, '/opt/flink/usrlib/heat_model.joblib')
print('Modelo guardado en sql-client')
"
```

## 8. Lanzar el pipeline de Flink

```bash
docker exec -it flink-sql-client bash

/opt/flink/bin/sql-client.sh
```

Una vez dentro del terminal de flink ejecutar en orden:

```sql
CREATE TABLE weather_events (
  city STRING, temperature DOUBLE, feels_like DOUBLE,
  humidity INT, pressure INT, latitude DOUBLE, longitude DOUBLE,
  description STRING, event_time BIGINT,
  event_ts AS TO_TIMESTAMP_LTZ(event_time, 3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka', 'topic' = 'mongo.weather.readings',
  'properties.bootstrap.servers' = 'broker:29092',
  'properties.group.id' = 'flink-weather-group',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json', 'json.ignore-parse-errors' = 'true'
);

CREATE TABLE weather_tabular (
  city STRING, temperature DOUBLE,
  feels_like_predicted DOUBLE, difference DOUBLE, event_time BIGINT
) WITH (
  'connector' = 'kafka', 'topic' = 'weather_tabular',
  'properties.bootstrap.servers' = 'broker:29092',
  'format' = 'avro-confluent',
  'avro-confluent.url' = 'http://schema-registry:8081',
  'avro-confluent.subject' = 'weather_tabular-value'
);

CREATE TEMPORARY SYSTEM FUNCTION heat_index
  AS 'heat_index_udf.heat_index' LANGUAGE PYTHON;

INSERT INTO weather_tabular
SELECT city, temperature,
  heat_index(temperature, humidity) AS feels_like_predicted,
  (feels_like - heat_index(temperature, humidity)) AS difference,
  event_time
FROM weather_events;
```

## 9. Verificación

| Servicio | URL | Qué verificar |
|----------|-----|---------------|
| Control Center | http://localhost:9021 | Topics con mensajes |
| Flink UI | http://localhost:9081 | Job en RUNNING |
| MongoDB | - | `docker exec -it mongodb mongosh --eval "db.getSiblingDB('weather').readings.countDocuments()"` |
| ClickHouse | - | `SELECT count() FROM weather.predictions` |

# Schema Registry y Avro

## Esquema Avro

Todos los mensajes del topic **weather_api** están serializados con Avro y validados contra Schema Registry. El esquema está definido en `src/schemas/weather_reading.avsc`:

```json
{
  "type": "record",
  "name": "WeatherReading",
  "namespace": "com.example.weather",
  "fields": [
    { "name": "city", "type": "string" },
    { "name": "temperature", "type": "double" },
    { "name": "feels_like", "type": "double" },
    { "name": "humidity", "type": "int" },
    { "name": "pressure", "type": "int" },
    { "name": "latitude", "type": "double" },
    { "name": "longitude", "type": "double" },
    { "name": "description", "type": "string" },
    { "name": "event_time", "type": "long" },
    { "name": "wind_speed", "type": ["null", "double"], "default": null }
  ]
}
```

**Justificación de tipos:**

| Campo | Tipo | Motivo |
|-------|------|--------|
| `city` | `string` | Nombre de la ciudad en texto |
| `temperature` | `double` | Temperatura con decimales |
| `feels_like` | `double` | Sensación térmica con decimales |
| `humidity` | `int` | Porcentaje entero (0-100) |
| `pressure` | `int` | Presión en hPa, siempre entero |
| `latitude` | `double` | Coordenada con decimales |
| `longitude` | `double` | Coordenada con decimales |
| `description` | `string` | Descripción del tiempo en texto |
| `event_time` | `long` | Timestamp Unix en milisegundos |
| `wind_speed` | `["null", "double"]` | Opcional, puede no estar disponible |

## Demo de Compatibilidad BACKWARD

El campo `wind_speed` fue añadido posteriormente al esquema original como campo opcional con valor por defecto `null`. Esto es un cambio compatible BACKWARD porque los consumidores con el esquema nuevo pueden leer mensajes antiguos que no tienen ese campo (usarán el valor por defecto `null`).

Al reiniciar el producer con el nuevo esquema, Schema Registry lo acepta y registra una nueva versión:

```bash
curl http://localhost:8081/subjects/weather_api-value/versions
# Resultado: [1, 2]
```

![Versiones Schema Registry](images/versiones-schemaregistry.png)

## Cambio Incompatible

Para demostrar la protección de Schema Registry, intentamos registrar un esquema que cambia el tipo de **temperature** de **double** a **string**. Schema Registry lo rechaza con error 409:

![Versiones Schema Registry](images/schema-incompatible.png)

El mensaje de error indica exactamente por qué es incompatible: un consumidor con el esquema nuevo no podría leer mensajes antiguos donde **temperature** es un **double**.

# ksqlDB

Todas las queries están guardadas en **ksql/queries.sql** y se ejecutan desde la CLI de ksqlDB

```bash
docker exec -it ksqldb-cli ksql http://ksqldb-server:8088
```

## Query 1 - Stream base

Crea un stream sobre el topic **weather_api** con formato Avro, usando **event_time** como timestamp de evento para trabajar en Event Time en vez de Processing Time:

```sql
CREATE STREAM weather_stream (
    city VARCHAR,
    temperature DOUBLE,
    feels_like DOUBLE,
    humidity INT,
    pressure INT,
    latitude DOUBLE,
    longitude DOUBLE,
    description VARCHAR,
    event_time BIGINT
) WITH (
    KAFKA_TOPIC = 'weather_api',
    VALUE_FORMAT = 'AVRO',
    KEY_FORMAT = 'KAFKA',
    TIMESTAMP = 'event_time'
);
```


## Query 2 - Filtrado de alertas

Crea un stream derivado que filtra los eventos con temperatura extrema (superior a 35 ºC o inferior a -5ºC) y los publica en el topic **weather_alerts**

```sql
CREATE STREAM weather_alerts AS
SELECT city, temperature, feels_like, humidity, description, event_time
FROM weather_stream
WHERE temperature > 35.0 OR temperature < -5.0
EMIT CHANGES;
```

![Streams creados](images/ksql-showstreams.png)

## Query 3 - Tumbling Window

Calcula la temperatura media y el número de eventos por ciudad en ventanas fijas de 30 segundos. Cada ventana es independiente y no se solapa con la siguiente, por lo que los resultados se emiten cada 30 segundos:

```sql
CREATE TABLE weather_avg_tumbling AS
SELECT city, WINDOWSTART AS window_start, WINDOWEND AS window_end,
    AVG(temperature) AS avg_temp, COUNT(*) AS event_count
FROM weather_stream
WINDOW TUMBLING (SIZE 30 SECONDS)
GROUP BY city
EMIT CHANGES;
```

![Tumbling Window resultados](images/ksql-tumblingwindow.png)

## Query 4 — Hopping Window

Ventana deslizante de 30 segundos que avanza cada 10 segundos. A diferencia de la Tumbling Window, las ventanas se solapan, por lo que un mismo evento puede pertenecer a hasta 3 ventanas simultáneamente (30/10 = 3). Esto produce resultados con más frecuencia (cada 10 segundos en este caso) a costa de mayor uso de recursos:

```sql
CREATE TABLE weather_avg_hopping AS
SELECT city, WINDOWSTART AS window_start, WINDOWEND AS window_end,
    AVG(temperature) AS avg_temp, COUNT(*) AS event_count
FROM weather_stream
WINDOW HOPPING (SIZE 30 SECONDS, ADVANCE BY 10 SECONDS)
GROUP BY city
EMIT CHANGES;
```

![Tablas creados](images/ksql-showtables.png)

## Query 5 — Grace Period

Añade un Grace Period de 5 minutos a una ventana Tumbling. Esto significa que ksqlDB mantiene las ventanas abiertas 5 minutos extra para aceptar eventos tardíos que lleguen con retraso. Sin Grace Period, un evento tardío sería ignorado una vez cerrada su ventana:

```sql
CREATE TABLE weather_avg_grace AS
SELECT city, WINDOWSTART AS window_start, WINDOWEND AS window_end,
    AVG(temperature) AS avg_temp, COUNT(*) AS event_count
FROM weather_stream
WINDOW TUMBLING (SIZE 30 SECONDS, GRACE PERIOD 5 MINUTES)
GROUP BY city
EMIT CHANGES;
```

Para verificar el Grace Period se simuló un evento tardío con timestamp de hace 2 minutos y temperatura de 999°C. ksqlDB lo procesó correctamente y lo incluyó en su ventana correspondiente del pasado:

![Grace Period evento tardío 1](images/ksql-graceperiod1.png)
![Grace Period evento tardío 2](images/ksql-graceperiod2.png)

# Apache Flink

Apache Flink lee del topic **mongo.weather.readings** (publicado por el source connector de MongoDB), aplica el modelo de predicción mediante una UDF de Python y escribe los resultados en el topic **weather_tabular** en formato Avro, donde el ClickHouse Sink Connector los persiste en la base de datos final.

## Tabla Source

Lee del topic **mongo.weather.readings** con formato JSON y declaro un Watermark de 5 segundos sobre **event_time** para trabajar en Event Time:

**NOTA**: **El topic mongo.weather.readings** es el que el enunciado se refiere como **weather_mongo**.

```sql
CREATE TABLE weather_events (
  city STRING, temperature DOUBLE, feels_like DOUBLE,
  humidity INT, pressure INT, latitude DOUBLE, longitude DOUBLE,
  description STRING, event_time BIGINT,
  event_ts AS TO_TIMESTAMP_LTZ(event_time, 3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'mongo.weather.readings',
  'properties.bootstrap.servers' = 'broker:29092',
  'properties.group.id' = 'flink-weather-group',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);
```

## Comparación DDL Flink vs ksqlDB

| Aspecto | ksqlDB (CREATE STREAM) | Flink (CREATE TABLE) |
|---------|----------------------|---------------------|
| Formato | `VALUE_FORMAT = 'AVRO'` | `'format' = 'avro-confluent'` |
| Watermark | No se define en el DDL, se usa `TIMESTAMP = 'event_time'` | Se define directamente en el DDL con `WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND` |
| Timestamp | Campo existente como `BIGINT` | Se crea una columna calculada `event_ts` a partir del `BIGINT` |
| Tipo de objeto | Siempre STREAM (append-only) | TABLE, que puede ser source o sink |
| Flexibilidad | Solo SQL, no permite lógica personalizada | Permite UDFs en Python, Java o Scala |
| Schema Registry | URL implícita en la configuración del servidor | URL explícita en el WITH |

La diferencia principal es que Flink requiere definir el WATERMARK explícitamente en el DDL y necesita una columna de tipo `TIMESTAMP` derivada del `BIGINT`, mientras que ksqlDB acepta directamente el campo `BIGINT` como timestamp con `TIMESTAMP = 'event_time'`. Esto hace que el DDL de Flink sea más verbose pero también más flexible y explícito sobre cómo se gestiona el tiempo de evento.

## Modelo ML

Se acumularon 944 registros reales de OpenWeatherMap en Elasticsearch y se exportaron a **data/training/training_data.csv**. Con esos datos se entrenó un modelo de regresión lineal con **temperature** y **humidity** como predictores y **feels_like** como variable objetivo.

**Métricas del modelo:**
| Métrica | Valor |
|---------|-------|
| R2 | 1.0000 |
| MSE | 0.0313 |

El R2 cercano a 1.0 se debe a que **feels_like** es una variable calculada directamente por OpenWeatherMap a partir de **temperature** y **humidity**, por lo que el modelo aprende la fórmula casi perfectamente.

El modelo se entrena con **flink-usrlib/train_and_save.py** y se guarda en formato **.joblib**.

## UDF de Python

La UDF **heat_index** está implementada en **flink-usrlib/heat_index_udf.py** como una **ScalarFunction** de PyFlink. Carga el modelo en **open()** y realiza la predicción en **eval()**:

```python
class HeatIndex(ScalarFunction):
    def open(self, function_context):
        import joblib, os
        model_path = os.path.join(os.path.dirname(__file__), 'heat_model.joblib')
        self.model = joblib.load(model_path)

    def eval(self, temperature, humidity):
        if temperature is None or humidity is None:
            return None
        prediction = self.model.predict([[temperature, humidity]])
        return float(prediction[0])
```

Se registra en Flink SQL con:

```sql
CREATE TEMPORARY SYSTEM FUNCTION heat_index
  AS 'heat_index_udf.heat_index'
  LANGUAGE PYTHON;
```

## Tabla Sink y Pipeline

La tabla sink escribe en el topic **weather_tabular** en formato Avro con Schema Registry:

```sql
CREATE TABLE weather_tabular (
  city STRING, temperature DOUBLE,
  feels_like_predicted DOUBLE, difference DOUBLE, event_time BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'weather_tabular',
  'properties.bootstrap.servers' = 'broker:29092',
  'format' = 'avro-confluent',
  'avro-confluent.url' = 'http://schema-registry:8081',
  'avro-confluent.subject' = 'weather_tabular-value'
);
```

El pipeline completo se lanza con:

```sql
INSERT INTO weather_tabular
SELECT
  city,
  temperature,
  heat_index(temperature, humidity) AS feels_like_predicted,
  (feels_like - heat_index(temperature, humidity)) AS difference,
  event_time
FROM weather_events;
```

## Verificación

![Flink UI RUNNING](images/flink-jobrunning.png)

![ClickHouse con datos](images/clickhouse-select.png)

# Kafka Connect

Kafka Connect gestiona el movimiento de datos entre Kafka y los sistemas externos sin necesidad de escribir código. Los 3 conectores se instalan automáticamente durante el **docker compose build** mediante el **Dockerfile** de Connect:

```dockerfile
FROM confluentinc/cp-kafka-connect:7.5.0

RUN confluent-hub install --no-prompt confluentinc/kafka-connect-elasticsearch:latest
RUN confluent-hub install --no-prompt mongodb/kafka-connect-mongodb:latest
RUN confluent-hub install --no-prompt clickhouse/clickhouse-kafka-connect:latest
```
## Conector 1 — Elasticsearch Sink

Lee del topic **weather_api** y escribe los datos en Elasticsearch como documentos JSON:

```json
{
  "name": "elasticsearch-sink",
  "config": {
    "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
    "tasks.max": "1",
    "topics": "weather_api",
    "connection.url": "http://elasticsearch:9200",
    "type.name": "_doc",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "key.ignore": "true",
    "schema.ignore": "false",
    "auto.create.indices.at.start": "true"
  }
}
```

![Elasticsearch Sink RUNNING](images/elasticsearch-status.png)

## Conector 2 - MongoDB Source

Lee documentos de la colección **weather.readings** de MongoDB y los publica en el topic **mongo.weather.readings**:

```json
{
  "name": "mongodb-source",
  "config": {
    "connector.class": "com.mongodb.kafka.connect.MongoSourceConnector",
    "tasks.max": "1",
    "connection.uri": "mongodb://mongodb:27017",
    "database": "weather",
    "collection": "readings",
    "topic.prefix": "mongo",
    "startup.mode": "copy_existing",
    "publish.full.document.only": "true",
    "output.format.value": "json",
    "output.json.formatter": "com.mongodb.kafka.connect.source.json.formatter.SimplifiedJson",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.storage.StringConverter"
  }
}
```

![MongoDB Source RUNNING](images/mongodb-status.png)

## Conector 3 - ClickHouse Sink

Lee del topic **weather_tabular** y escribe los resultados de Flink en la tabla **weather.predictions** de ClickHouse:

```json
{
  "name": "clickhouse-sink",
  "config": {
    "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
    "tasks.max": "1",
    "topics": "weather_tabular",
    "hostname": "clickhouse",
    "port": "8123",
    "database": "weather",
    "username": "default",
    "password": "",
    "ssl": "false",
    "exactlyOnce": "false",
    "bypassSchemaValidation": "true",
    "client_version": "V1",
    "topic2TableMap": "weather_tabular=predictions",
    "consumer.override.auto.offset.reset": "latest",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }
}
```

![ClickHouse Sink RUNNING](images/clickhouse-status.png)

## Todos los conectores

Verificamos los 3 conectores mirando en localhost:8083/connectors

![Todos los conectores RUNNING](images/kafka-conectores.png)

# Reflexión Final — ksqlDB vs Apache Flink

Tras haber trabajado con ambas herramientas en este proyecto, la conclusión principal a la que llego es que no son competidoras sino complementarias, cada una brilla en cosas distintas.

**ksqlDB** es la herramienta ideal cuando el equipo no es necesariamente de ingeniería de datos pura y se necesita resultados rápidos. Si lo que quieres es filtrar eventos, calcular medias por ventanas temporales o generar alertas en tiempo real, ksqlDB te permite hacerlo en minutos escribiendo SQL que cualquier persona con conocimientos básicos de bases de datos puede entender. En este proyecto fue perfecto para las alertas de temperatura extrema y las agregaciones por ventanas: escribí 5 queries y el sistema estaba funcionando, no tuve que pensar en serialización, estado, tolerancia a fallos ni nada por el estilo, ksqlDB lo gestiona todo internamente.
Sin embargo, **ksqlDB se queda corto** en cuanto necesitas hacer algo que no encaja limpiamente en SQL. En este proyecto, llamar a un modelo de Machine Learning desde una query es algo que ksqlDB no puede hacer. Tampoco podría hacer joins complejos entre múltiples streams con lógica de negocio avanzada, procesamiento de datos no estructurados o integraciones con sistemas externos que requieran lógica personalizada.
Ahi es donde entra **Apache Flink**. Flink es mucho más potente y flexible: puedes escribir código Python, Java o Scala, integrar modelos de ML, implementar lógica de negocio arbitrariamente compleja y tener un control total sobre el estado y las garantías de procesamiento. En este proyecto, la UDF de Python que llama al modelo de scikit-learn sería imposible de implementar en ksqlDB y en Flink fue relativamente sencillo una vez entendida la arquitectura.
El precio de esa flexibilidad es la complejidad. Flink requiere más configuración, más conocimiento técnico y más esfuerzo de mantenimiento. Los problemas que tuve con la memoria del taskmanager, la incompatibilidad de versiones de numpy o la configuración del Watermark son ejemplos de esa complejidad adicional.

En resumen: **usaría ksqlDB** para casos de uso de monitorización, alertas y agregaciones simples donde la velocidad de desarrollo importa más que la flexibilidad. **Usaría Flink** cuando necesito integrar ML, lógica compleja o procesamiento que no se puede expresar en SQL puro. En un sistema real como este de monitorización meteorológica, ambas herramientas conviven perfectamente y se complementan.