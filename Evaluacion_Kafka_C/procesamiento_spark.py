import json
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType
)
from pyspark.sql.window import Window

TOPIC = "bicing_saturacion_VictorSepulveda13"
BROKER = "172.27.1.16:9092"

DATOS = "file:///tmp/bicing_forma_c_v2/eventos"
CHECKPOINT = "file:///tmp/bicing_forma_c_v2/checkpoint"
RESULTADOS = "file:///tmp/bicing_forma_c_v2/indicadores"

spark = (
    SparkSession.builder
    .appName("Evaluacion_Final_Bicing_Forma_C")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("last_reported", LongType(), True)
])

# ETAPA 1: SPARK STRUCTURED STREAMING

entrada = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

estaciones = (
    entrada.select(
        F.from_json(
            F.col("value").cast("string"), schema
        ).alias("datos"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp")
    )
    .select("datos.*", "partition", "offset", "kafka_timestamp")
    .filter(
        F.col("station_id").isNotNull() &
        F.col("last_reported").isNotNull() &
        F.col("num_docks_available").isNotNull() &
        (F.col("num_docks_available") >= 0)
    )
)

print("\n" + "=" * 65)
print("EVALUACION FINAL BIG DATA - FORMA C")
print("ETAPA 1: SPARK STRUCTURED STREAMING")
print("TOPICO:", TOPIC)
print("IS STREAMING:", estaciones.isStreaming)
print("CHECKPOINT:", CHECKPOINT)
print("=" * 65, flush=True)

query = (
    estaciones.writeStream
    .format("parquet")
    .option("compression", "uncompressed")
    .outputMode("append")
    .option("path", DATOS)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="10 seconds")
    .start()
)

batches = set()
inicio = time.time()

try:
    while len(batches) < 2 and time.time() - inicio < 180:

        query.awaitTermination(5)

        for progreso in query.recentProgress:

            batch_id = progreso["batchId"]
            cantidad = progreso["numInputRows"]

            if cantidad > 0 and batch_id not in batches:

                batches.add(batch_id)

                print("\nSTREAMING - BATCH:", batch_id)
                print("Fecha UTC:", progreso["timestamp"])
                print("Eventos recibidos:", cantidad)
                print(
                    "Offsets finales:",
                    progreso["sources"][0]["endOffset"]
                )
                print(
                    "Microbatches con datos:", len(batches),
                    flush=True
                )

finally:
    query.stop()

if not batches:
    spark.stop()
    raise RuntimeError("No se procesaron nuevos eventos en streaming.")

print("\nSTREAMING FINALIZADO")
print("Microbatches procesados:", len(batches), flush=True)

# ETAPA 2: CALCULO ANALITICO MEDIANTE SPARK

print("\n" + "=" * 65)
print("ETAPA 2: CALCULO ANALITICO POR LOTES")
print("=" * 65, flush=True)

historico = spark.read.parquet(DATOS)

print("Total observaciones recibidas:", historico.count())

# Seleccion de la observacion mas reciente por estacion.
# Ante igualdad de last_reported, se utiliza el offset
# como criterio consistente de desempate.

ventana = Window.partitionBy("station_id").orderBy(
    F.col("last_reported").desc(),
    F.col("partition").desc(),
    F.col("offset").desc()
)

ultimas = (
    historico
    .withColumn("orden", F.row_number().over(ventana))
    .filter(F.col("orden") == 1)
    .drop("orden")
    .cache()
)

print("\nUltimas observaciones por estacion:")

ultimas.select(
    "station_id",
    "num_bikes_available",
    "num_docks_available",
    "last_reported"
).show(5, truncate=False)

resumen = ultimas.agg(
    F.count("*").alias("total_estaciones"),

    F.count(
        F.when(F.col("num_docks_available") == 0, 1)
    ).alias("estaciones_sin_espacios_libres"),

    F.count(
        F.when(F.col("num_docks_available") > 0, 1)
    ).alias("estaciones_con_espacios_libres")
)

indicadores = (
    resumen.withColumn(
        "porcentaje_estaciones_sin_espacios_libres",
        F.when(
            F.col("total_estaciones") > 0,
            F.round(
                F.col("estaciones_sin_espacios_libres")
                * 100.0 / F.col("total_estaciones"),
                2
            )
        ).otherwise(F.lit(None).cast("double"))
    )
    .withColumn(
        "fecha_calculo",
        F.date_format(
            F.current_timestamp(),
            "yyyy-MM-dd'T'HH:mm:ss'Z'"
        )
    )
    .select(
        "fecha_calculo",
        "total_estaciones",
        "estaciones_sin_espacios_libres",
        "estaciones_con_espacios_libres",
        "porcentaje_estaciones_sin_espacios_libres"
    )
    .cache()
)

resultado = indicadores.first()

if resultado.total_estaciones == 0:
    spark.stop()
    raise RuntimeError("Sin estaciones validas. No hay porcentaje calculable.")

assert (
    resultado.total_estaciones ==
    resultado.estaciones_sin_espacios_libres +
    resultado.estaciones_con_espacios_libres
)

print("\nINDICADORES FINALES - FORMA C")

print(json.dumps(resultado.asDict(), indent=2))

indicadores.coalesce(1).write.mode("overwrite").json(RESULTADOS)

print("\nVALIDACION: CORRECTA")
print("JSON GENERADO POR SPARK:", RESULTADOS)
print("=" * 65, flush=True)

spark.stop()
