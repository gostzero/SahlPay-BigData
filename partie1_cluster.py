from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SahlPay-Partie1-Cluster")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("ERROR")

print("\n" + "=" * 50)
print("VALIDATION PARTIE 1 : CLUSTER SPARK SAHLPAY")
print("=" * 50)
print(f"Version de Spark       : {spark.version}")
print(f"Master URL             : {sc.master}")
print(f"Application Name       : {sc.appName}")
print(f"Cœurs disponibles      : {sc.defaultParallelism}")
print("=" * 50 + "\n")

spark.stop()