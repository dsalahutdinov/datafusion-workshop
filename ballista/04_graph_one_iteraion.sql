COPY (WITH agg AS (
    SELECT     e.dst AS id,
               sum(r.rank / d.deg) AS in_sum
    FROM       cached_edges e
    JOIN       pageranks_iteration_0 r ON r.id = e.src
    JOIN       cached_vertice_degrees d ON d.src = e.src
    GROUP BY   e.dst
)
SELECT     v.account AS id,
           0.15 + 0.85 * coalesce(a.in_sum, 0.0) AS rank
FROM       graph_vertices v
LEFT JOIN  agg a ON a.id = v.account) TO 's3://workshop/graph/ballista/cache/pageranks_iteration_1/' STORED AS PARQUET;
