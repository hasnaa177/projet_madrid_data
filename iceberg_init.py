from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Iceberg-Init") \
    .config("spark.jars.packages",
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,"
            "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.76.0,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions") \
    .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog") \
    .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v1") \
    .config("spark.sql.catalog.nessie.ref", "main") \
    .config("spark.sql.catalog.nessie.authentication.type", "NONE") \
    .config("spark.sql.catalog.nessie.warehouse", "s3a://madrid-lakehouse/iceberg") \
    .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Lire les données Parquet existantes
print("📖 Lecture des données Parquet depuis MinIO...")
df = spark.read.parquet("s3a://madrid-lakehouse/raw/")
print(f"✅ {df.count()} lignes lues")

# Créer le namespace et la table Iceberg
print("🏗️ Création de la table Iceberg...")
spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.madrid")

spark.sql("""
    CREATE TABLE IF NOT EXISTS nessie.madrid.air_quality (
        date        TIMESTAMP,
        ben         DOUBLE,
        ch4         DOUBLE,
        co          DOUBLE,
        ebe         DOUBLE,
        nmhc        DOUBLE,
        no          DOUBLE,
        no2         DOUBLE,
        nox         DOUBLE,
        o3          DOUBLE,
        pm10        DOUBLE,
        pm25        DOUBLE,
        so2         DOUBLE,
        tch         DOUBLE,
        tol         DOUBLE,
        station_id  BIGINT
    )
    USING iceberg
    PARTITIONED BY (days(date))
    TBLPROPERTIES (
        'write.format.default' = 'parquet',
        'write.parquet.compression-codec' = 'snappy'
    )
""")

# Écrire les données dans la table Iceberg
print("✍️ Écriture dans la table Iceberg...")
df.writeTo("nessie.madrid.air_quality").createOrReplace()

count = spark.sql("SELECT COUNT(*) FROM nessie.madrid.air_quality").collect()[0][0]
print(f"✅ Table Iceberg créée avec {count} lignes")

print("\n🔍 Test requête SQL sur Iceberg:")
spark.sql("""
    SELECT station_id, COUNT(*) as nb_mesures, ROUND(AVG(no2), 2) as avg_no2
    FROM nessie.madrid.air_quality
    WHERE no2 IS NOT NULL
    GROUP BY station_id
    ORDER BY avg_no2 DESC
    LIMIT 5
""").show()

print("🎉 Iceberg configuré avec succès!")