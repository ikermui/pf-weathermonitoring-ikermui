-- Query 1: Stream base sobre weather_api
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

-- Query 2: Filtrado de alertas (T > 35°C o T < -5°C)
CREATE STREAM weather_alerts AS
SELECT
    city,
    temperature,
    feels_like,
    humidity,
    description,
    event_time
FROM weather_stream
WHERE temperature > 35.0 OR temperature < -5.0
EMIT CHANGES;

-- Query 3: Tumbling Window (30 segundos)
CREATE TABLE weather_avg_tumbling AS
SELECT
    city,
    WINDOWSTART AS window_start,
    WINDOWEND AS window_end,
    AVG(temperature) AS avg_temp,
    COUNT(*) AS event_count
FROM weather_stream
WINDOW TUMBLING (SIZE 30 SECONDS)
GROUP BY city
EMIT CHANGES;

-- Query 4: Hopping Window (30 segundos, avance 10 segundos)
CREATE TABLE weather_avg_hopping AS
SELECT
    city,
    WINDOWSTART AS window_start,
    WINDOWEND AS window_end,
    AVG(temperature) AS avg_temp,
    COUNT(*) AS event_count
FROM weather_stream
WINDOW HOPPING (SIZE 30 SECONDS, ADVANCE BY 10 SECONDS)
GROUP BY city
EMIT CHANGES;

-- Query 5: Grace Period (5 minutos)
CREATE TABLE weather_avg_grace AS
SELECT
    city,
    WINDOWSTART AS window_start,
    WINDOWEND AS window_end,
    AVG(temperature) AS avg_temp,
    COUNT(*) AS event_count
FROM weather_stream
WINDOW TUMBLING (SIZE 30 SECONDS, GRACE PERIOD 5 MINUTES)
GROUP BY city
EMIT CHANGES;