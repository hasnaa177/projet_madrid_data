from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# Debezium envoie les colonnes en minuscules
schema = StructType([
    StructField("date",       LongType(),   True),
    StructField("ben",        DoubleType(), True),
    StructField("ch4",        DoubleType(), True),
    StructField("co",         DoubleType(), True),
    StructField("ebe",        DoubleType(), True),
    StructField("nmhc",       DoubleType(), True),
    StructField("no",         DoubleType(), True),
    StructField("no2",        DoubleType(), True),
    StructField("nox",        DoubleType(), True),
    StructField("o3",         DoubleType(), True),
    StructField("pm10",       DoubleType(), True),
    StructField("pm25",       DoubleType(), True),
    StructField("so2",        DoubleType(), True),
    StructField("tch",        DoubleType(), True),
    StructField("tol",        DoubleType(), True),
    StructField("station_id", LongType(),   True),
])

debezium_schema = StructType([
    StructField("payload", StructType([
        StructField("after", schema, True)
    ]), True)
])

spark = SparkSession.builder \
    .appName("AirQuality-Kafka-to-MinIO") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.hadoop.fs.s3a.endpoint",          "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key",        "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key",        "minioadmin123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("kafka.metadata.broker.list", "kafka:29092") \
    .option("subscribe", "madrid.public.air_quality_raw") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()


    
parsed_df = kafka_df \
    .selectExpr("CAST(value AS STRING) as json_value") \
    .select(from_json(col("json_value"), debezium_schema).alias("data")) \
    .select("data.payload.after.*") \
    .withColumn("date", (col("date") / 1000000).cast("timestamp"))

query = parsed_df.writeStream \
    .format("parquet") \
    .option("path",               "s3a://madrid-lakehouse/raw/") \
    .option("checkpointLocation", "s3a://madrid-lakehouse/checkpoints/raw/") \
    .outputMode("append") \
    .trigger(processingTime="10 seconds") \
    .start()

print("✅ Spark Streaming démarré — écriture vers madrid-lakehouse toutes les 10s")
query.awaitTermination()