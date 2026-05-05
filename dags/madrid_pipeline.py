from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests

default_args = {
    'owner': 'madrid-data',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

SPARK_MASTER = "spark://spark-master:7077"
PACKAGES_STREAMING = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)
PACKAGES_ICEBERG = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,"
    "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.76.0,"
    "org.apache.iceberg:iceberg-aws-bundle:1.4.3,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)

CONNECTOR_CONFIG = {
    "name": "madrid-air-connector",
    "config": {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": "admin",
        "database.password": "admin123",
        "database.dbname": "source_db",
        "topic.prefix": "madrid",
        "table.include.list": "public.air_quality_raw",
        "plugin.name": "pgoutput",
        "snapshot.mode": "never"
    }
}

def ensure_debezium_connector():
    """Vérifie si le connecteur existe, le crée si absent, vérifie qu'il est RUNNING"""
    base_url = "http://connect:8083/connectors"
    connector_name = "madrid-air-connector"

    # Vérifier si le connecteur existe
    response = requests.get(f"{base_url}/{connector_name}/status")

    if response.status_code == 404:
        print("⚠️ Connecteur absent — création en cours...")
        create_response = requests.post(
            base_url,
            json=CONNECTOR_CONFIG,
            headers={"Content-Type": "application/json"}
        )
        if create_response.status_code not in [200, 201]:
            raise Exception(f"Erreur création connecteur: {create_response.text}")
        print("✅ Connecteur créé avec succès")
        return

    # Connecteur existe — vérifier son état
    status = response.json()
    state = status["connector"]["state"]

    if state == "RUNNING":
        print(f"✅ Connecteur Debezium: {state}")
    elif state == "FAILED":
        print("⚠️ Connecteur en erreur — redémarrage...")
        requests.post(f"{base_url}/{connector_name}/restart")
        print("✅ Connecteur redémarré")
    else:
        raise Exception(f"Connecteur en état inattendu: {state}")

with DAG(
    dag_id="madrid_air_quality_pipeline",
    default_args=default_args,
    description="Pipeline qualité air Madrid : Kafka → MinIO → Iceberg",
    schedule_interval="0 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["madrid", "air-quality", "iceberg"],
) as dag:

    # Task 1 : Vérifier/créer le connecteur Debezium
    ensure_connector = PythonOperator(
        task_id="ensure_debezium_connector",
        python_callable=ensure_debezium_connector,
    )

    # Task 2 : Lancer Spark Streaming (60 secondes)
    spark_streaming = BashOperator(
        task_id="spark_streaming_kafka_to_minio",
        bash_command=f"""
        docker exec spark-master timeout 60 \
        /opt/spark/bin/spark-submit --master {SPARK_MASTER} \
        --packages "{PACKAGES_STREAMING}" \
        /opt/spark/spark_job.py || true
        """,
    )

    # Task 3 : Mettre à jour la table Iceberg
    update_iceberg = BashOperator(
        task_id="update_iceberg_table",
        bash_command=f"""
        docker exec spark-master \
        /opt/spark/bin/spark-submit --master {SPARK_MASTER} \
        --packages "{PACKAGES_ICEBERG}" \
        /opt/spark/iceberg_init.py
        """,
    )

    ensure_connector >> spark_streaming >> update_iceberg
