COPY (
    SELECT  id,
            rank * (count(*) OVER () / sum(rank) OVER ()) AS rank
    FROM    pageranks_iteration_50
) TO 's3://workshop/graph/ballista/pageranks/' STORED AS PARQUET
