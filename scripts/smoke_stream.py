"""Spark Structured Streaming smoke test: Kafka topic -> parse JSON -> Elasticsearch index.

Reads everything currently in the topic, writes it to Elasticsearch, then stops.
Run:  docker compose exec spark-master bash scripts/submit.sh scripts/smoke_stream.py
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

TOPIC = "smoke-readings"
INDEX = "smoke-readings"

schema = StructType([
    StructField("reading_id", StringType()),
    StructField("meter_id", StringType()),
    StructField("timestamp", TimestampType()),
    StructField("kwh", DoubleType()),
    StructField("voltage", DoubleType()),
    StructField("district", StringType()),
])

spark = SparkSession.builder.appName("smoke-kafka-to-es").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

readings = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
    .select(from_json(col("value").cast("string"), schema).alias("r"))
    .select("r.*")
    .filter(col("reading_id").isNotNull())
)

ES_OPTIONS = {
    "es.nodes": "es01",
    "es.port": "9200",
    "es.nodes.wan.only": "true",
    "es.mapping.id": "reading_id",              # re-running never creates duplicates
}


def write_batch(batch_df, _batch_id):
    # ES-Hadoop 9.x is built against Spark 3.4: its *streaming* sink (writeStream.format("es"))
    # fails on Spark 3.5 with NoSuchMethodError RowEncoder.apply. Its *batch* writer works,
    # so every micro-batch is written with a batch write inside foreachBatch.
    batch_df.write.format("es").options(**ES_OPTIONS).mode("append").save(INDEX)


query = (
    readings.writeStream
    .option("checkpointLocation", "/tmp/checkpoints/smoke")
    .foreachBatch(write_batch)
    .trigger(availableNow=True)                 # process what is there, then stop
    .start()
)
query.awaitTermination()
print(f"OK: stream finished, data written to index '{INDEX}'")
spark.stop()
