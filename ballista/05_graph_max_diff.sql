SELECT max(abs(cur.rank - prev.rank)) AS max_diff
FROM   pageranks_iteration_1 cur
JOIN   pageranks_iteration_0 prev ON prev.id = cur.id
