# Evaluación Final Big Data - Forma C

## Identificación

- Estudiante: Víctor Sepúlveda
- Institución: INACAP
- Asignatura: Big Data
- Fecha: 3 de diciembre de 2026

## Objetivo

Implementar un flujo de procesamiento Near Real-Time
para identificar la saturación de las estaciones
del sistema Bicing de Barcelona.

## Arquitectura

Citybikes API REST -> Python -> Apache Kafka ->
Spark Structured Streaming -> JSON ->
Google Sheets -> Looker Studio.

## Fuente de datos

https://api.citybik.es/gbfs/2/bicing/station_status.json

## Configuración Kafka

- Tópico: bicing_saturacion_VictorSepulveda13
- Particiones: 3
- Factor de replicación: 1
- Intervalo de consulta: 30 segundos
- Clave del mensaje: station_id

## Ejecución

Crear el tópico:

    sudo docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic bicing_saturacion_VictorSepulveda13 --partitions 3 --replication-factor 1

Ejecutar el productor desde Ubuntu:

    ~/kafka_usgs/.venv/bin/python -u ~/Evaluacion_Kafka_C/productor_citybikes.py

Copiar el programa Spark al contenedor:

    sudo docker cp ~/Evaluacion_Kafka_C/procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py

Ejecutar Spark en una segunda terminal:

    sudo docker exec -e PYSPARK_PYTHON=python3 -e PYSPARK_DRIVER_PYTHON=python3 spark-master /spark/bin/spark-submit --master 'local[2]' --conf spark.sql.parquet.compression.codec=uncompressed --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py

El procesamiento utiliza un esquema JSON explícito,
microbatches, persistencia Parquet sin compresión
y un checkpoint independiente.

Para cada estación se conserva la observación
más reciente según last_reported, utilizando
la partición y el offset como criterios de desempate.

El análisis posterior calcula los indicadores
mediante Apache Spark.

## Resultados

Corte analítico: 2026-12-03T22:02:16Z

| Indicador | Resultado |
|---|---:|
| Microbatches procesados | 2 |
| Observaciones procesadas | 8752 |
| Total de estaciones únicas | 547 |
| Estaciones sin espacios libres | 17 |
| Estaciones con espacios libres | 530 |
| Porcentaje de saturación | 3.11 % |

Validación: 17 + 530 = 547 estaciones.

El archivo original generado por Spark se encuentra
en resultados/indicadores.json.

## Dashboard público

https://datastudio.google.com/reporting/816b520e-4027-4090-88ea-fb292e817797/page/FLwEG

## Evidencias

- evidencias/kafka.png
- evidencias/spark.png

El dashboard corresponde al corte analítico publicado,
sin actualización automática.

