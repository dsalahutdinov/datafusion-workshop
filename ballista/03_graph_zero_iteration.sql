COPY (
    SELECT  account AS id,
            1.0 AS rank
    FROM    graph_vertices
) TO 's3://workshop/graph/ballista/cache/pageranks_iteration_0/' STORED AS PARQUET;
