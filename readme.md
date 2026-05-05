#  Madrid Smart City - Real-Time Air Quality Lakehouse

Ce projet implémente une architecture **Data Lakehouse moderne** et **Event-Driven** pour le monitoring de la qualité de l'air à Madrid. L'objectif est de capturer en temps réel chaque modification de la base de données source et de l'intégrer de manière structurée pour l'analyse Big Data.

## 🏗️ Architecture du Pipeline
Le flux de données traverse une stack "End-to-End" complète :
1.  **Source** : Base de données PostgreSQL contenant les mesures brutes.
2.  **CDC (Change Data Capture)** : Debezium surveille les logs de transaction de PostgreSQL.
3.  **Ingestion** : Apache Kafka transporte les événements capturés.
4.  **Traitement** : Apache Spark (Structured Streaming) traite les messages JSON et applique le schéma.
5.  **Stockage** : MinIO servant de stockage objet avec le format de table **Apache Iceberg**.
6.  **Orchestration** : Apache Airflow gère le cycle de vie et la planification des tâches.

