COPY (
    SELECT      src, count(*) AS deg
    FROM        cached_edges
    GROUP BY    src
) TO 's3://workshop/graph/ballista/cache/cached_vertice_degrees/' STORED AS PARQUET;
