from pyspark.sql import SparkSession

# Configuration de la session Spark pour lire MinIO
spark = SparkSession.builder \
    .appName("Read-Lakehouse-Data") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Chemin vers les données brutes
path = "s3a://madrid-lakehouse/raw/"

try:
    # Lecture des fichiers Parquet
    # L'option recursiveFileLookup permet de scanner tous les sous-dossiers créés par Spark Streaming
    df = spark.read.option("recursiveFileLookup", "true").parquet(path)

    print("\n" + "="*50)
    print(f"📊 ANALYSE DU LAKEHOUSE (Bucket: madrid-lakehouse)")
    print("="*50)
    
    # Affichage du nombre total de lignes
    count = df.count()
    print(f"✅ Nombre total de lignes : {count}")
    
    # Affichage du schéma
    print("\n📋 Schéma des données :")
    df.printSchema()
    
    # Aperçu des 10 dernières lignes
    print("\n🔍 Aperçu des données (10 dernières lignes) :")
    df.orderBy("date", ascending=False).show(10)
    print("="*50 + "\n")

except Exception as e:
    print(f"❌ Erreur lors de la lecture : {e}")
    print("Assure-toi que le job de streaming a bien écrit ses premiers fichiers.")

finally:
    spark.stop()