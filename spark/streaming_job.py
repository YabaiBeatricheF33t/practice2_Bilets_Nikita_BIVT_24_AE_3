from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, sum as _sum, count, to_timestamp
from pyspark.sql.types import *

spark = SparkSession.builder.appName("speed-layer").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([StructField("event_id", StringType()), StructField("user_id", IntegerType()),
                     StructField("amount", DoubleType()), StructField("event_time", StringType())])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "events").option("startingOffsets", "earliest").load()
       .select(from_json(col("value").cast("string"), schema).alias("e")).select("e.*")
       .withColumn("event_time", to_timestamp("event_time")))

# 1) сырые события (с дублями) -> архив для batch-слоя
(raw.writeStream.format("parquet").option("path", "/data/raw")
 .option("checkpointLocation", "/data/chk/raw").outputMode("append").start())

# 2) speed layer: watermark + дедупликация + оконная агрегация по event-time
agg = (raw.withWatermark("event_time", "10 minutes")
       .dropDuplicates(["event_id", "event_time"])
       .groupBy(window("event_time", "1 minute"))
       .agg(count("*").alias("events"), _sum("amount").alias("total")))
q = (agg.writeStream.format("parquet").option("path", "/data/stream_agg")
     .option("checkpointLocation", "/data/chk/agg").outputMode("append").start())
q.awaitTermination()
