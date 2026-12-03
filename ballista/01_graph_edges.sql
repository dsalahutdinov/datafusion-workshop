COPY (
    SELECT DISTINCT src, dst
    FROM    graph_edges
    WHERE src <> dst
) TO 's3://workshop/graph/ballista/cache/cached_edges/' STORED AS PARQUET;
