from pyspark.sql import SparkSession
from pyspark.sql.functions import window, sum as _sum, count, col

spark = SparkSession.builder.appName("batch-layer").getOrCreate()
raw = spark.read.parquet("/data/raw").dropDuplicates(["event_id"])   # точная дедупликация, без watermark
batch = (raw.groupBy(window("event_time", "1 minute"))
         .agg(count("*").alias("events"), _sum("amount").alias("total")))
batch.write.mode("overwrite").parquet("/data/batch_agg")

stream = spark.read.parquet("/data/stream_agg")
cmp = (batch.alias("b").join(stream.alias("s"), "window", "left")
       .select("window", col("b.events").alias("batch_events"), col("s.events").alias("stream_events"))
       .withColumn("diff", col("batch_events") - col("stream_events")))
cmp.orderBy("window").show(50, False)
print("raw events:", spark.read.parquet("/data/raw").count(), "| after dedup:", raw.count())
