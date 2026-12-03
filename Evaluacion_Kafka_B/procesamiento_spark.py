import sys
from datetime import datetime
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, from_json, row_number, count, sum, round, max, from_unixtime, lit, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType

spark = SparkSession.builder.appName("bicing_forma_b").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Esquema explicito de cada mensaje publicado por el productor
esquema = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType()),
    StructField("fecha_captura", LongType())])

if sys.argv[1] == "streaming":
    # Structured Streaming: lee el topico Kafka a medida que llegan mensajes
    datos = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "bicing_abastecimiento_martinezcaroe7-dev")
        .option("startingOffsets", "earliest").load()
        .select(col("partition"), col("offset"),
                from_json(col("value").cast("string"), esquema).alias("e"))
        .select("partition", "offset", "e.*")
        .filter(col("station_id").isNotNull()))
    # Guarda cada micro-lote en JSON (checkpoint propio de la Forma B)
    archivo = (datos.writeStream.format("json")
        .option("path", "/tmp/bicing_b_eventos")
        .option("checkpointLocation", "/tmp/checkpoint_bicing_b")
        .start())
    # Muestra los micro-lotes en pantalla (evidencia del streaming)
    pantalla = (datos.writeStream.format("console")
        .option("truncate", "false").option("numRows", 5)
        .option("checkpointLocation", "/tmp/checkpoint_bicing_b_consola")
        .start())
    spark.streams.awaitAnyTermination()
else:
    # Calculo analitico por lotes sobre los registros capturados por streaming
    esquema_eventos = StructType(esquema.fields + [
        StructField("partition", IntegerType()), StructField("offset", LongType())])
    datos = spark.read.schema(esquema_eventos).json("/tmp/bicing_b_eventos")
    print("Registros leidos (con repeticiones):", datos.count())
    # Observacion mas reciente de cada estacion segun last_reported;
    # empates: se conserva una sola de forma consistente (captura y offset mas recientes)
    v = Window.partitionBy("station_id").orderBy(col("last_reported").desc(),
        col("fecha_captura").desc(), col("partition").desc(), col("offset").desc())
    recientes = datos.withColumn("n", row_number().over(v)).filter(col("n") == 1)
    print("Estaciones unicas analizadas:", recientes.count())
    r = (recientes.agg(
            count("station_id").alias("total_estaciones"),
            sum(when(col("num_bikes_available") == 0, 1).otherwise(0)).alias("sin"),
            max("last_reported").alias("ultimo"))
        .withColumn("estaciones_sin_bicicletas", when(col("sin").isNull(), 0).otherwise(col("sin")))
        .withColumn("estaciones_con_bicicletas", col("total_estaciones") - col("estaciones_sin_bicicletas"))
        # Si no hay estaciones, el porcentaje queda nulo (no se informa como valido)
        .withColumn("porcentaje_estaciones_sin_bicicletas",
            when(col("total_estaciones") > 0,
                 round(col("estaciones_sin_bicicletas") * 100.0 / col("total_estaciones"), 2)))
        .withColumn("fecha_calculo", lit(datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
        .withColumn("fecha_corte", from_unixtime(col("ultimo")))
        .withColumn("ciudad", lit("Barcelona (Bicing)"))
        .select("fecha_calculo", "fecha_corte", "ciudad", "total_estaciones",
                "estaciones_sin_bicicletas", "estaciones_con_bicicletas",
                "porcentaje_estaciones_sin_bicicletas"))
    r.show(truncate=False)
    r.coalesce(1).write.mode("overwrite").json("/tmp/bicing_b_indicadores")
