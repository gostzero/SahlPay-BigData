# SahlPay.ma — Plateforme Big Data (Suivi des Paiements & Détection de Fraude)

**Binôme :** Abdelmoughit CHGOURI & Safae GHAMRI (5ème année EMSI — 2026/2027)  
**Dépôt GitHub :** https://github.com/gostzero/SahlPay-BigData

## 1. Architecture & Versions
* **Apache Spark :** `3.5.0` (1 Master + 2 Workers en mode Standalone)
* **Apache Kafka :** `7.5.0` (mode KRaft sans ZooKeeper)
* **Stockage Objet S3 :** MinIO / Silo (`s3a://lake`)
* **Connecteurs Spark :** `org.apache.hadoop:hadoop-aws:3.3.4`, `com.amazonaws:aws-java-sdk-bundle:1.12.262`
* **Environnement interactif :** `jupyter/pyspark-notebook:spark-3.5.0`

## 2. Démarrage de l'infrastructure (Jalon 1)

1. **Lancer les conteneurs Docker :**
   ```bash
   docker compose up -d