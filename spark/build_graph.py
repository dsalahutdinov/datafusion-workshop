import os

from pyspark.sql import SparkSession
from pyspark.storagelevel import StorageLevel

TX_ROOT = "s3a://workshop/transactions_by_txdate"
GRAPH_ROOT = "s3a://workshop/spark/graph"

spark = SparkSession.builder.appName("00-spark-graph").getOrCreate()

hconf = spark.sparkContext._jsc.hadoopConfiguration()
hconf.set("fs.s3a.endpoint", os.environ["AWS_ENDPOINT"])
hconf.set("fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
hconf.set("fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
hconf.set("fs.s3a.path.style.access", "true")
hconf.set("fs.s3a.connection.ssl.enabled", "false")
hconf.set("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")

spark.read.parquet(TX_ROOT).createOrReplaceTempView("transactions_by_txdate")

vertices = spark.sql("""
    SELECT DISTINCT id, substr(md5(id), 1, 1) AS bkt
    FROM (
        SELECT from_account AS id FROM transactions_by_txdate
        UNION ALL
        SELECT to_account AS id FROM transactions_by_txdate
    )
""") #.persist(StorageLevel.MEMORY_AND_DISK)
vertices.repartition("bkt").write.mode("overwrite").partitionBy("bkt").parquet(f"{GRAPH_ROOT}/vertices")

edges = spark.sql("""
    SELECT src, dst, total, txs, substr(md5(src), 1, 1) AS bkt
    FROM (
        SELECT from_account AS src,
               to_account AS dst,
               sum(amount_paid) AS total,
               count(*) AS txs
        FROM transactions_by_txdate
        GROUP BY src, dst
    )
""") #.persist(StorageLevel.MEMORY_AND_DISK)
edges.repartition("bkt").write.mode("overwrite").partitionBy("bkt").parquet(f"{GRAPH_ROOT}/edges")

print(f"Граф записан: {vertices.count()} вершин, {edges.count()} рёбер — {GRAPH_ROOT}")

spark.stop()
