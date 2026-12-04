CREATE EXTERNAL TABLE transactions_by_txdate
STORED AS PARQUET
LOCATION 's3://workshop/transactions_by_txdate/'
PARTITIONED BY (tx_date);

COPY (
    SELECT account, substr(md5(account), 1, 1) AS bkt
    FROM (
        SELECT from_account AS account FROM transactions_by_txdate
        UNION ALL
        SELECT to_account AS account FROM transactions_by_txdate
    )
    GROUP BY account
) TO 's3://workshop/graph/ballista/vertices/' STORED AS PARQUET PARTITIONED BY (bkt);

COPY (
    SELECT src, dst,
           sum(amount_paid) AS total,
           count(*) AS txs,
           substr(md5(src), 1, 1) AS bkt
    FROM (
        SELECT from_account AS src,
               to_account AS dst,
               amount_paid
        FROM transactions_by_txdate
    )
    GROUP BY src, dst
) TO 's3://workshop/graph/ballista/edges/' STORED AS PARQUET PARTITIONED BY (bkt);

CREATE EXTERNAL TABLE graph_vertices
STORED AS PARQUET
LOCATION 's3://workshop/graph/ballista/vertices/'
PARTITIONED BY (bkt);

SELECT count(*) AS vertices FROM graph_vertices;

CREATE EXTERNAL TABLE graph_edges
STORED AS PARQUET
LOCATION 's3://workshop/graph/ballista/edges/'
PARTITIONED BY (bkt);

SELECT count(*) AS edges FROM graph_edges;

SELECT src, count(*) AS out_transfers
FROM graph_edges
GROUP BY src
ORDER BY out_transfers DESC
LIMIT 5;

EXPLAIN COPY (
    SELECT account, substr(md5(account), 1, 1) AS bkt
    FROM (
        SELECT from_account AS account FROM transactions_by_txdate
        UNION ALL
        SELECT to_account AS account FROM transactions_by_txdate
    )
    GROUP BY account
) TO 's3://workshop/graph/ballista/vertices/' STORED AS PARQUET PARTITIONED BY (bkt);
