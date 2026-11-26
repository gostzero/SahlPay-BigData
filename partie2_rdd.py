import json
import time
from pyspark.sql import SparkSession

t0 = time.time()

spark = (
    SparkSession.builder
    .appName("SahlPay-Partie2-RDD")
    .master("spark://spark-master:7077")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "password123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    )
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("ERROR")

# 1. Chargement RDD + parsing JSON (Transformations lazy)
rdd_raw = sc.textFile("s3a://lake/bronze/history/transactions_history.jsonl")
rdd_parsed = rdd_raw.map(lambda line: json.loads(line))

# 2. Filtrage uniquement sur les transactions COMPLETED (Transformation lazy)
rdd_completed = rdd_parsed.filter(lambda tx: tx.get("status") == "COMPLETED")

# 3 & 4. Montant total et montant moyen par ville en UN SEUL PASSAGE avec aggregateByKey
# Valeur accumulée = (somme_montants, nombre_transactions)
rdd_city_stats = (
    rdd_completed
    .map(lambda tx: (tx["city"], float(tx["amount_mad"])))
    .aggregateByKey(
        (0.0, 0),
        lambda acc, val: (acc[0] + val, acc[1] + 1),
        lambda acc1, acc2: (acc1[0] + acc2[0], acc1[1] + acc2[1])
    )
    .mapValues(lambda acc: (round(acc[0], 2), acc[1], round(acc[0] / acc[1], 2)))
)

# 5. Top 5 des commerçants (P2M) par nombre de paiements validés
rdd_top_merchants = (
    rdd_completed
    .filter(lambda tx: tx.get("type") == "P2M")
    .map(lambda tx: (tx["payee_id"], 1))
    .reduceByKey(lambda a, b: a + b)
)

# 6. Affichage du Lineage AVANT exécution des actions
print("\n=== LINEAGE RDD (toDebugString) ===")
print(rdd_city_stats.toDebugString().decode("utf-8"))

# Exécution des ACTIONS
city_results = sorted(rdd_city_stats.collect(), key=lambda x: x[1][0], reverse=True)
top5_merchants = rdd_top_merchants.takeOrdered(5, key=lambda x: -x[1])

elapsed = round(time.time() - t0, 2)

print("\n=== RÉSULTATS PARTIE 2 (RDD) : TOTAL & MOYENNE PAR VILLE ===")
print(f"{'Ville':<15} | {'Nb Tx':<8} | {'Total (MAD)':<15} | {'Moyenne (MAD)':<15}")
print("-" * 60)
for city, (total, cnt, avg) in city_results:
    print(f"{city:<15} | {cnt:<8} | {total:<15.2f} | {avg:<15.2f}")

print("\n=== TOP 5 COMMERÇANTS PAR NOMBRE DE PAIEMENTS VALIDÉS ===")
for merchant_id, count in top5_merchants:
    print(f"Commerçant {merchant_id} : {count} paiements validés")

print(f"\nTemps d'exécution total Partie 2 (RDD) : {elapsed} secondes")

# Pause de 20 secondes pour capturer le DAG sur http://localhost:4040
print("\n[INFO] Ouvre http://localhost:4040 (Jobs / Stages / DAG) pendant 20 secondes pour la capture...")
time.sleep(20)

spark.stop()