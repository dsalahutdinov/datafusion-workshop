use std::time::Instant;

use ballista::prelude::SessionContextExt;
use ballista_core::object_store::{session_config_with_s3_support, session_state_with_s3_support};
use datafusion::arrow::array::{Array, Float64Array, Int64Array, RecordBatch};
use datafusion::error::Result;
use datafusion::prelude::*;
use datafusion_datasource::ListingTableUrl;
use futures::StreamExt;
use object_store::path::Path;
use object_store::ObjectStoreExt;

use datafusion_workshop::common::{env_usize, load_dotenv};

fn scheduler() -> String {
    std::env::var("BALLISTA_SCHEDULER").unwrap_or_else(|_| "df://localhost:50050".into())
}

const ALPHA: f64 = 0.15;

const DAMP: f64 = 0.85;

const MAX_ITER: usize = 50;

const CONVERGENCE: f64 = 1e-4;

const GRAPH_VERTICES_URL: &str = "s3://workshop/graph/ballista/vertices/";

const GRAPH_EDGES_URL: &str = "s3://workshop/graph/ballista/edges/";

const CACHE_URL: &str = "s3://workshop/graph/ballista/cache/";

const PAGERANKS_URL: &str = "s3://workshop/graph/ballista/pageranks/";


#[tokio::main]
async fn main() -> Result<()> {
    load_dotenv();

    let ctx = remote_context().await?;
    register_source_graph_tables(&ctx).await?;
    println!("Connected to {}", scheduler());
    println!(
        "Data: {GRAPH_VERTICES_URL} и {GRAPH_EDGES_URL}\n\
         Materialized tables: {CACHE_URL}<name>\n"
    );

    set_job_name(&ctx, "09-materialize-edges").await?;
    let started = Instant::now();
    materialize(
        &ctx,
        "cached_edges",
        "
            SELECT DISTINCT src, dst
            FROM    graph_edges
            WHERE src <> dst
        ",
    )
    .await?;
    let edges = ctx.table("cached_edges").await?.count().await?;

    println!("{edges} edges materialized, time: {:?}\n", started.elapsed());

    set_job_name(&ctx, "09-materialize-vertex-degrees").await?;
    let started = Instant::now();
    materialize(
        &ctx,
        "cached_vertice_degrees",
        "
            SELECT      src, count(*) AS deg
            FROM        cached_edges
            GROUP BY    src
        ",
    )
    .await?;

    println!("Vertex degrees materialized, time: {:?}\n", started.elapsed());

    set_job_name(&ctx, "09-initialize-pagerank").await?;
    materialize(
        &ctx,
        "pageranks_iteration_0",
        "
            SELECT  account AS id,
                    1.0 AS rank
            FROM    graph_vertices
        ",
    )
    .await?;
    println!("Initial ranks materialized (pageranks_iteration_0), time: {:?}\n", started.elapsed());

    let mut converged_at = None;
    for k in 1..=MAX_ITER {
        let started = Instant::now();

        set_job_name(&ctx, &format!("09-pagerank-iteration-{k}")).await?;
        let prev = format!("pageranks_iteration_{}", k - 1);
        let cur = format!("pageranks_iteration_{k}");

        materialize(
            &ctx,
            &cur,
            &format!(
                "WITH agg AS (
                     SELECT     e.dst AS id,
                                sum(r.rank / d.deg) AS in_sum
                     FROM       cached_edges e
                     JOIN       {prev} r ON r.id = e.src
                     JOIN       cached_vertice_degrees d ON d.src = e.src
                     GROUP BY   e.dst
                 )
                 SELECT     v.account AS id,
                            {ALPHA} + {DAMP} * coalesce(a.in_sum, 0.0) AS rank
                 FROM       graph_vertices v
                 LEFT JOIN  agg a ON a.id = v.account"
            ),
        )
        .await?;

        let max_diff = max_diff_of(&ctx, &cur, &prev).await?;
        println!(
            "Iteration {k}: max_diff = {max_diff:.3e}, time: {:?}",
            started.elapsed()
        );
        if max_diff < CONVERGENCE {
            converged_at = Some(k);
            break;
        }
    }
    let iterations = converged_at.unwrap_or(MAX_ITER);
    match converged_at {
        Some(k) => println!("Converged at {k} (max_diff < {CONVERGENCE})\n"),
        None => println!(
            "WARNING: {MAX_ITER} iteration did not converged\n"
        ),
    }

    set_job_name(&ctx, "09-metrics").await?;
    let iterations_table = format!("pageranks_iteration_{iterations}");
    let batches = ctx
        .sql(&format!(
            "
                SELECT  count(*) AS vertices,
                        sum(rank) AS rank_sum
                FROM    {iterations_table}
            "
        ))
        .await?
        .collect()
        .await?;
    let (vertices, rank_sum) = metrics_of(&batches);
    let factor = vertices as f64 / rank_sum;
    println!("Метрики итераций (кеш {iterations_table})");
    println!(
        "Вершины: {vertices}, сумма до нормализации: {rank_sum:.3} \
         (меньше n: масса теряется на dangling-вершинах)"
    );
    println!("SPARK-18847: множитель n / сумма = {factor:.6}\n");

    set_job_name(&ctx, "09-6-normalize").await?;
    let started = Instant::now();
    delete_prefix(&ctx, PAGERANKS_URL).await?;
    ctx.sql(&format!(
        "
            COPY (
                SELECT  id,
                        rank * {factor} AS rank
                FROM {iterations_table}
            ) TO '{PAGERANKS_URL}' STORED AS PARQUET
        "
    ))
    .await?
    .collect()
    .await?;
    register_table(&ctx, "ballista_pageranks", PAGERANKS_URL).await?;

    println!(
        "Ранги записаны в {PAGERANKS_URL}, время: {:?}\n",
        started.elapsed()
    );

    set_job_name(&ctx, "09-top").await?;
    ctx
        .sql(
            "
                SELECT      id,
                            round(rank, 6) AS rank
                FROM        ballista_pageranks
                ORDER BY    rank DESC, id ASC
                LIMIT       5
            ",
        )
        .await?
        .show()
        .await?;

    println!(
        "Финал: {PAGERANKS_URL} — сравнение со Spark: datafusion-cli, \
         FULL JOIN spark_graph_pageranks"
    );
    println!("Джобы и стадии: curl http://localhost:50050/api/jobs (порт 50050 проброшен на хост)");
    Ok(())
}


async fn register_table(ctx: &SessionContext, name: &str, url: &str) -> Result<()> {
    ctx.sql(&format!(
        "
            CREATE EXTERNAL TABLE {name}
            STORED AS PARQUET LOCATION '{url}'
        "
    ))
    .await?
    .collect()
    .await?;
    Ok(())
}

async fn register_source_graph_tables(ctx: &SessionContext) -> Result<()> {
    for (name, url) in [
        ("graph_vertices", GRAPH_VERTICES_URL),
        ("graph_edges", GRAPH_EDGES_URL),
    ] {
        register_table(ctx, name, url).await?;
    }
    Ok(())
}

async fn max_diff_of(ctx: &SessionContext, cur: &str, prev: &str) -> Result<f64> {
    let batches = ctx
        .sql(&format!(
            "SELECT max(abs(cur.rank - prev.rank)) AS max_diff
             FROM   {cur} cur
             JOIN   {prev} prev ON prev.id = cur.id"
        ))
        .await?
        .collect()
        .await?;
    let batch = batches.first().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution("max_diff: empty".into())
    })?;
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("max_diff — Float64 колонка");
    Ok(col.value(0))
}

async fn remote_context() -> Result<SessionContext> {
    let mut config = session_config_with_s3_support().set_bool(
        "datafusion.execution.parquet.schema_force_view_types",
        false,
    );
    if let Some(partitions) = env_usize("DF_TARGET_PARTITIONS") {
        config = config.with_target_partitions(partitions);
    }
    let state = session_state_with_s3_support(config)?;
    SessionContext::remote_with_state(&scheduler(), state).await
}

async fn set_job_name(ctx: &SessionContext, name: &str) -> Result<()> {
    ctx.sql(&format!("SET ballista.job.name = '{name}'"))
        .await?
        .collect()
        .await?;
    Ok(())
}

async fn materialize(ctx: &SessionContext, name: &str, sql: &str) -> Result<()> {
    let url = format!("{CACHE_URL}{name}/");
    delete_prefix(ctx, &url).await?;
    let query = format!("COPY ({sql}) TO '{url}' STORED AS PARQUET");
    ctx.sql(&query).await?.collect().await?;
    register_table(ctx, name, &url).await?;
    Ok(())
}

// delete previous files hack
async fn delete_prefix(ctx: &SessionContext, url: &str) -> Result<()> {
    let store = ctx
        .runtime_env()
        .object_store(&ListingTableUrl::parse(url)?)?;
    let prefix = Path::from(url.trim_start_matches("s3://workshop/"));
    let mut files = store.list(Some(&prefix));
    while let Some(meta) = files.next().await {
        let meta = meta?;
        store.delete(&meta.location).await?;
    }
    Ok(())
}

fn metrics_of(batches: &[RecordBatch]) -> (u64, f64) {
    let batch = batches.first().expect("метрики: строка есть");
    let vertices = batch
        .column_by_name("vertices")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .expect("vertices — Int64 колонка")
        .value(0) as u64;
    let rank_sum = batch
        .column_by_name("rank_sum")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .expect("rank_sum — Float64 колонка")
        .value(0);
    (vertices, rank_sum)
}
