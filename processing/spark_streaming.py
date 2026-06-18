from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

schema = StructType([
    StructField("event_id", StringType()),
    StructField("match_id", IntegerType()),
    StructField("player_id", IntegerType()),
    StructField("type", StringType()),
    StructField("minute", IntegerType()),
    StructField("ts", StringType()),
])

spark = SparkSession.builder.appName("LiveEvents").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "kafka:9092")
      .option("subscribe", "bundesliga.live.events")
      .option("startingOffsets", "latest")
      .load())

parsed = (df.select(from_json(col("value").cast("string"), schema).alias("d"))
            .select("d.*")
            .withColumn("ts", to_timestamp("ts")))

PG_URL = "jdbc:postgresql://host.docker.internal:5432/scouting"
PG_PROPS = {"user": "scouting", "password": "scouting", "driver": "org.postgresql.Driver"}

def write_pg(batch_df, batch_id):
    n = batch_df.count()
    if n == 0:
        return
    batch_df.write.jdbc(url=PG_URL, table="live_events", mode="append", properties=PG_PROPS)
    print(f"Batch {batch_id}: {n} Events nach PostgreSQL geschrieben")

(parsed.writeStream
   .foreachBatch(write_pg)
   .option("checkpointLocation", "/tmp/chk_live_events")
   .outputMode("append")
   .start()
   .awaitTermination())
