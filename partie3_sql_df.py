import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)

spark = (
    SparkSession.builder
    .appName("SahlPay-Partie3-SQL-DataFrames")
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

spark.sparkContext.setLogLevel("ERROR")

t0 = time.time()

# 1. Schémas explicites (StructType) sans inférence
tx_schema = StructType([
    StructField("tx_id", StringType(), True),
    StructField("type", StringType(), True),
    StructField("payer_wallet", StringType(), True),
    StructField("payee_id", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount_mad", DoubleType(), True),
    StructField("event_time", StringType(), True),
])

merchants_schema = StructType([
    StructField("merchant_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

df_tx = spark.read.schema(tx_schema).json("s3a://lake/bronze/history/transactions_history.jsonl")
df_merchants = (
    spark.read.option("multiline", "true")
    .schema(merchants_schema)
    .json("s3a://lake/bronze/history/merchants.json")
)

# 2a. Agrégation par ville via l'API DataFrame
df_completed = df_tx.filter(F.col("status") == "COMPLETED")

df_city_stats = (
    df_completed.groupBy("city")
    .agg(
        F.count("tx_id").alias("nb_tx"),
        F.round(F.sum("amount_mad"), 2).alias("total_mad"),
        F.round(F.avg("amount_mad"), 2).alias("moyenne_mad"),
    )
    .orderBy(F.desc("total_mad"))
)

print("\n=== RÉSULTATS PARTIE 3 (DATAFRAME) : TOTAL & MOYENNE PAR VILLE ===")
df_city_stats.show(truncate=False)

elapsed_df = round(time.time() - t0, 2)
print(f"Temps d'exécution équivalent Partie 2 avec DataFrame : {elapsed_df} secondes")

# 2b. Même calcul en Spark SQL
df_tx.createOrReplaceTempView("transactions")
df_merchants.createOrReplaceTempView("merchants")

print("\n=== RÉSULTATS PARTIE 3 (SPARK SQL) : TOTAL & MOYENNE PAR VILLE ===")
spark.sql("""
    SELECT
        city,
        COUNT(tx_id) AS nb_tx,
        ROUND(SUM(amount_mad), 2) AS total_mad,
        ROUND(AVG(amount_mad), 2) AS moyenne_mad
    FROM transactions
    WHERE status = 'COMPLETED'
    GROUP BY city
    ORDER BY total_mad DESC
""").show(truncate=False)

# 3. Jointure des paiements P2M au référentiel merchants -> montant par catégorie et par ville
df_p2m_joined = (
    df_completed.filter(F.col("type") == "P2M")
    .join(
        df_merchants.select(
            F.col("merchant_id").alias("payee_id"),
            F.col("name").alias("merchant_name"),
            F.col("category"),
        ),
        on="payee_id",
        how="inner",
    )
)

print("\n=== MONTANT P2M VALIDÉ PAR VILLE ET CATÉGORIE ===")
(
    df_p2m_joined.groupBy("city", "category")
    .agg(
        F.count("tx_id").alias("nb_tx_p2m"),
        F.round(F.sum("amount_mad"), 2).alias("total_p2m_mad"),
    )
    .orderBy("city", F.desc("total_p2m_mad"))
    .show(15, truncate=False)
)

# 6. Plan d'exécution détaillé explain(True) sur la jointure
print("\n=== EXPLAIN(TRUE) SUR LA JOINTURE P2M x MERCHANTS ===")
df_p2m_joined.explain(True)

# 4. Comparaison UDF Python vs expression native when/otherwise
@F.udf(returnType=StringType())
def amount_band_udf(amount):
    if amount is None:
        return "inconnu"
    if amount < 50.0:
        return "micro"
    elif amount <= 2000.0:
        return "standard"
    return "eleve"

t_udf_start = time.time()
df_with_udf = df_completed.withColumn("amount_band", amount_band_udf(F.col("amount_mad")))
df_with_udf.groupBy("amount_band").count().collect()
t_udf = round(time.time() - t_udf_start, 3)

t_nat_start = time.time()
df_clean = (
    df_completed.dropDuplicates(["tx_id", "status"])
    .join(
        df_merchants.select(
            F.col("merchant_id").alias("payee_id"),
            F.col("name").alias("merchant_name"),
            F.col("category"),
        ),
        on="payee_id",
        how="left",
    )
    .withColumn(
        "amount_band",
        F.when(F.col("amount_mad") < 50.0, "micro")
        .when(F.col("amount_mad") <= 2000.0, "standard")
        .otherwise("eleve"),
    )
)
df_clean.groupBy("amount_band").count().collect()
t_nat = round(time.time() - t_nat_start, 3)

print("\n=== BENCHMARK UDF vs NATIVE (when/otherwise) ===")
print(f"Temps avec UDF Python       : {t_udf} s")
print(f"Temps avec when/otherwise   : {t_nat} s")
df_clean.groupBy("amount_band").count().show()

# 5. Écriture en Parquet partitionné par city dans lake/silver/transactions_history/
output_path = "s3a://lake/silver/transactions_history/"
df_clean.write.mode("overwrite").partitionBy("city").parquet(output_path)
print(f"\n[OK] Données nettoyées écrites en Parquet partitionné par city dans {output_path}")

input("\n[INFO] Ouvre http://localhost:4040 (SQL / DAG) pour tes captures, puis appuie sur Entrée pour fermer...")

spark.stop()