use datafusion::arrow::array::Int64Array;
use datafusion::error::Result;
use datafusion::prelude::*;

use datafusion_workshop::common::{
    aml_parquet_url, clear_s3_prefix, count_partitions, load_dotenv, register_bounded_s3_store,
    written_rows,
};
use datafusion_workshop::common_distributed::coordinator_context;

const GRAPH_BASE: &str = "s3://workshop/graph";

const MAX_CONCURRENT_PUTS: usize = 8;

const VERTICES_SQL: &str = "SELECT account, \
     substr(md5(account), 1, 1) AS bkt \
     FROM ( \
         SELECT from_account AS account FROM aml \
         UNION ALL \
         SELECT to_account AS account FROM aml \
     ) \
     GROUP BY account";

const EDGES_SQL: &str = "SELECT src, dst, \
     sum(amount_paid) AS total, \
     count(*) AS txs, \
     count(*) FILTER (WHERE is_laundering = 1) AS fraud_txs, \
     max(is_laundering) AS is_laundering, \
     substr(md5(src), 1, 1) AS bkt \
     FROM ( \
         SELECT from_account AS src, \
                to_account AS dst, \
                amount_paid, is_laundering \
         FROM aml \
     ) \
     GROUP BY src, dst";

async fn count_of(ctx: &SessionContext, sql: &str) -> Result<u64> {
    let batches = ctx.sql(sql).await?.collect().await?;
    let counts = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count — Int64");
    Ok(counts.value(0) as u64)
}

#[tokio::main]
async fn main() -> Result<()> {
    load_dotenv();

    let ctx = coordinator_context()?;

    let store = register_bounded_s3_store(&ctx, MAX_CONCURRENT_PUTS)?;
    clear_s3_prefix(store.as_ref(), "graph").await?;

    ctx.register_parquet("aml", &aml_parquet_url(), ParquetReadOptions::default())
        .await?;

    println!("=== 1. Вершины: счета, GROUP BY на воркерах, запись в parquet ===");
    let copy_sql = format!(
        "COPY ({VERTICES_SQL}) TO '{GRAPH_BASE}/vertices/' \
         STORED AS PARQUET PARTITIONED BY (bkt)"
    );
    let batches = ctx.sql(&copy_sql).await?.collect().await?;
    let vertex_buckets = count_partitions(&store, "graph/vertices").await?;
    println!(
        "Записано вершин: {} в {} бакетов -> {GRAPH_BASE}/vertices/\n",
        written_rows(&batches),
        vertex_buckets
    );

    println!("=== 2. Рёбра: агрегированные переводы, GROUP BY на воркерах, запись в parquet ===");
    let copy_sql = format!(
        "COPY ({EDGES_SQL}) TO '{GRAPH_BASE}/edges/' \
         STORED AS PARQUET PARTITIONED BY (bkt)"
    );
    let batches = ctx.sql(&copy_sql).await?.collect().await?;
    let edge_buckets = count_partitions(&store, "graph/edges").await?;
    println!(
        "Записано рёбер: {} в {} бакетов -> {GRAPH_BASE}/edges/\n",
        written_rows(&batches),
        edge_buckets
    );

    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE graph_vertices STORED AS PARQUET LOCATION '{GRAPH_BASE}/vertices/'"
    ))
    .await?
    .collect()
    .await?;
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE graph_edges STORED AS PARQUET LOCATION '{GRAPH_BASE}/edges/'"
    ))
    .await?
    .collect()
    .await?;

    println!("=== 3. Сводка ===");
    let total_vertices = count_of(&ctx, "SELECT count(*) FROM graph_vertices").await?;
    let total_edges = count_of(&ctx, "SELECT count(*) FROM graph_edges").await?;
    println!("graph_vertices: {total_vertices}, graph_edges: {total_edges}\n");

    Ok(())
}
