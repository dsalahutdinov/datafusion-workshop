import os

from graphframes import GraphFrame
from pyspark.sql import SparkSession

GRAPH_ROOT = "s3a://workshop/spark/graph"

spark = SparkSession.builder.appName("00-spark-pagerank").getOrCreate()

hconf = spark.sparkContext._jsc.hadoopConfiguration()
hconf.set("fs.s3a.endpoint", os.environ["AWS_ENDPOINT"])
hconf.set("fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
hconf.set("fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
hconf.set("fs.s3a.path.style.access", "true")
hconf.set("fs.s3a.connection.ssl.enabled", "false")

vertices = spark.read.parquet(f"{GRAPH_ROOT}/vertices")
edges = spark.read.parquet(f"{GRAPH_ROOT}/edges")
directed = edges.select("src", "dst").filter("src <> dst").distinct()
g = GraphFrame(vertices, directed)
pagerank = g.pageRank(resetProbability=0.15, maxIter=50).vertices
pagerank.write.mode("overwrite").parquet(f"{GRAPH_ROOT}/pageranks")

print(f"PageRank записан: {pagerank.count()} вершин — {GRAPH_ROOT}/pageranks")

spark.stop()
