# Evaluacion Kafka - Forma B - Citybikes Bicing

**Estudiante:** Ernesto Martinez - Big Data INACAP

## Flujo
API (https://api.citybik.es/gbfs/2/bicing/station_status.json) -> productor_citybikes.py -> Kafka (topico bicing_abastecimiento_martinezcaroe7-dev, 3 particiones) -> procesamiento_spark.py (Structured Streaming + checkpoint) -> resultados/indicadores.json -> Google Sheets -> Looker Studio

## Indicadores (Forma B)
Estaciones sin bicicletas y porcentaje de estaciones sin bicicletas (observacion mas reciente de cada estacion segun last_reported).

## Ejecucion
1. Topico: kafka-topics --create --topic bicing_abastecimiento_martinezcaroe7-dev --partitions 3 --replication-factor 1
2. Spark: spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 procesamiento_spark.py streaming
3. Productor: python productor_citybikes.py (3 consultas cada 60 s)
4. Indicadores: spark-submit procesamiento_spark.py indicadores

## Dashboard
https://datastudio.google.com/reporting/f297e19e-0893-41e9-89e9-99c7c78c0ae6

