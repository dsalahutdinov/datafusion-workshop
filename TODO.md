


```
make provision
make build

# данные изучить данные о транзакциях
cargo run --release --bin datafusion-cli -- -c "
                      SELECT  tx_date, from_account, to_account
                      FROM    transactions_by_txdate
                      LIMIT   3"

# посмотреть EXPLAIN
cargo run --release --bin datafusion-cli -- -c "
                      EXPLAIN SELECT  tx_date, from_account, to_account
                      FROM    transactions_by_txdate
                      LIMIT   3"

# Пример фичи "кол-во платежей за 180 дней"
cargo run --release --bin datafusion-cli -- -c "
                      SELECT   from_account, count(*) AS count \
                      FROM     transactions_by_txdate \
                      WHERE    ts >=TIMESTAMP '2022-09-18'
                                  - INTERVAL '180 DAYS' \
                      GROUP BY from_account \
                      ORDER BY count DESC LIMIT 3"






# Запустить вычисления на spark
make spark-provision
make spark-build_graph
make spark-pagerank


# Определить вершины с min/max pagerank
cargo run --release --bin datafusion-cli -- \
                 -c "
                   CREATE EXTERNAL TABLE pageranks
                   STORED AS PARQUET
                   LOCATION 's3://workshop/spark/graph/pageranks/';" \
                   \
                 -c "SELECT id, pagerank FROM pageranks ORDER BY
               pagerank ASC LIMIT 1" \
                 -c "SELECT id, pagerank FROM pageranks ORDER BY              
               pagerank DESC LIMIT 1"


cargo run --release --bin datafusion-cli -- \
  -c "
      EXPLAIN SELECT DISTINCT id, substr(md5(id), 1, 1) AS bkt
      FROM (
          SELECT from_account AS id FROM transactions_by_txdate
          UNION ALL
          SELECT to_account AS id FROM transactions_by_txdate
      )
  "

cargo run --release --bin datafusion-cli -- \
  -c "
      SELECT src, dst, total, txs, substr(md5(src), 1, 1) AS bkt
      FROM ( SELECT from_account AS src,
                    to_account AS dst,
                    sum(amount_paid) AS total,
                    count(*) AS txs
             FROM transactions_by_txdate
             GROUP BY src, dst
           )
  "

#  посмотреть explain
cargo run --release --bin datafusion-cli -- \
  -c "
      EXPLAIN SELECT DISTINCT id, substr(md5(id), 1, 1) AS bkt
      FROM (
          SELECT from_account AS id FROM transactions_by_txdate
          UNION ALL
          SELECT to_account AS id FROM transactions_by_txdate
      )
  "

# запустить distributed workers
make distributed-up

cargo run --release --bin datafusion-distributed-cli --   -c "
      SELECT src, dst, total, txs, substr(md5(src), 1, 1) AS bkt
      FROM ( SELECT from_account AS src,
                    to_account AS dst,
                    sum(amount_paid) AS total,
                    count(*) AS txs
             FROM transactions_by_txdate
             GROUP BY src, dst
           )
  "

cargo run --release --bin datafusion-distributed-cli --   -c "
      EXPLAIN SELECT src, dst, total, txs, substr(md5(src), 1, 1) AS bkt
      FROM ( SELECT from_account AS src,
                    to_account AS dst,
                    sum(amount_paid) AS total,
                    count(*) AS txs
             FROM transactions_by_txdate
             GROUP BY src, dst
           )
  "
# сохранить вершины
cargo run --release --bin datafusion-distributed-cli -- \
  -c "COPY (
        SELECT account, substr(md5(account), 1, 1) AS bkt
        FROM (
          SELECT from_account AS account FROM transactions_by_txdate
          UNION ALL
          SELECT to_account AS account FROM transactions_by_txdate
        )
        GROUP BY account
      ) TO 's3://workshop/distributed/graph/vertices/' STORED AS PARQUET PARTITIONED BY (bkt)"

 # посмотреть сколько их
cargo run --release --bin datafusion-distributed-cli -- \
  -c "CREATE EXTERNAL TABLE distributed_graph_vertices
      STORED AS PARQUET
      LOCATION 's3://workshop/distributed/graph/vertices/'
      PARTITIONED BY (bkt)" \
  -c "SELECT count(*) AS accounts FROM distributed_graph_vertices"

cargo run --release --bin datafusion-distributed-cli -- \
  -c "COPY (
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
      ) TO 's3://workshop/distributed/graph/edges/' STORED AS PARQUET PARTITIONED BY (bkt)"

# Посмотреть сколько их
cargo run --release --bin datafusion-distributed-cli -- \
  -c "CREATE EXTERNAL TABLE distributed_graph_edges
      STORED AS PARQUET
      LOCATION 's3://workshop/distributed/graph/edges/'
      PARTITIONED BY (bkt)" \
  -c "SELECT count(*) AS edges FROM distributed_graph_edges"

make down


make ballista-up

# ознакомится с примером построения графа
cargo run --release --example 01_dataframe_query
```
