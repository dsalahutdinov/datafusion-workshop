use std::collections::HashSet;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::get;
use ballista::prelude::SessionContextExt;
use ballista_core::object_store::{session_config_with_s3_support, session_state_with_s3_support};
use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::*;
use serde_json::{Value, json};

use datafusion_workshop::common::env_usize;

const SPARK_GRAPH_ROOT: &str = "s3://workshop/spark/graph";

const SCHEDULER_DEFAULT: &str = "df://ballista-scheduler:50050";

const EDGE_LIMIT_DEFAULT: usize = 1000;

const BIND_DEFAULT: &str = "0.0.0.0:8787";

#[derive(Clone)]
struct AppState {
    ctx: Arc<tokio::sync::OnceCell<SessionContext>>,
    edge_limit: usize,
}

struct AppError {
    status: StatusCode,
    message: String,
}

impl From<DataFusionError> for AppError {
    fn from(e: DataFusionError) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: e.to_string(),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.message }))).into_response()
    }
}

impl AppError {
    fn not_found(id: &str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: format!("vertex not found: {id}"),
        }
    }
}

fn scheduler_url() -> String {
    std::env::var("BALLISTA_SCHEDULER_URL").unwrap_or_else(|_| SCHEDULER_DEFAULT.into())
}

async fn remote_context() -> Result<SessionContext> {
    let scheduler = scheduler_url();
    let mut config = session_config_with_s3_support().set_bool(
        "datafusion.execution.parquet.schema_force_view_types",
        false,
    );
    if let Some(partitions) = env_usize("DF_TARGET_PARTITIONS") {
        config = config.with_target_partitions(partitions);
    }
    let state = session_state_with_s3_support(config)?;
    let ctx = SessionContext::remote_with_state(&scheduler, state).await?;
    register_spark_graph(&ctx).await?;
    Ok(ctx)
}

async fn set_job_name(ctx: &SessionContext, name: &str) -> Result<()> {
    ctx.sql(&format!("SET ballista.job.name = '{name}'"))
        .await?
        .collect()
        .await?;
    Ok(())
}

async fn register_spark_graph(ctx: &SessionContext) -> Result<()> {
    for (name, dir) in [("edges", "edges"), ("pageranks", "pageranks")] {
        ctx.sql(&format!(
            "CREATE EXTERNAL TABLE spark_graph_{name} STORED AS PARQUET \
             LOCATION '{SPARK_GRAPH_ROOT}/{dir}/'"
        ))
        .await?
        .collect()
        .await?;
    }
    Ok(())
}

fn sql_quote(value: &str) -> String {
    value.replace('\'', "''")
}

fn edges_json(batches: &[RecordBatch]) -> Vec<Value> {
    batches
        .iter()
        .flat_map(|batch| {
            let src = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let dst = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let total = batch
                .column(2)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            let txs = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..batch.num_rows())
                .map(|i| {
                    json!({
                        "src": src.value(i),
                        "dst": dst.value(i),
                        "total": total.value(i),
                        "txs": txs.value(i),
                    })
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn features_json(batches: &[RecordBatch]) -> Vec<Value> {
    batches
        .iter()
        .flat_map(|batch| {
            let id = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let pr = batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            (0..batch.num_rows())
                .map(|i| {
                    json!({
                        "id": id.value(i),
                        "pagerank": pr.value(i),
                    })
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

async fn vertex(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, AppError> {
    let ctx = state.ctx.get_or_try_init(remote_context).await?.clone();

    set_job_name(&ctx, "gv-edges").await?;
    let id_sql = sql_quote(&id);
    let limit = state.edge_limit;
    let batches = ctx
        .sql(&format!(
            "SELECT src, dst, total, txs \
             FROM spark_graph_edges \
             WHERE src = '{id_sql}' OR dst = '{id_sql}' \
             ORDER BY total DESC LIMIT {}",
            limit + 1
        ))
        .await?
        .collect()
        .await?;
    let mut edges = edges_json(&batches);
    let truncated = edges.len() > limit;
    if truncated {
        edges.truncate(limit);
    }

    let mut seen: HashSet<String> = HashSet::new();
    let mut ids: Vec<String> = Vec::new();
    let mut push = |v: &str| {
        if seen.insert(v.to_string()) {
            ids.push(v.to_string());
        }
    };
    for edge in &edges {
        push(edge["src"].as_str().unwrap_or_default());
        push(edge["dst"].as_str().unwrap_or_default());
    }
    push(&id);

    set_job_name(&ctx, "gv-features").await?;
    let ids_sql = ids
        .iter()
        .map(|v| format!("'{}'", sql_quote(v)))
        .collect::<Vec<_>>()
        .join(", ");
    let batches = ctx
        .sql(&format!(
            "SELECT id, pagerank \
             FROM spark_graph_pageranks \
             WHERE id IN ({ids_sql})"
        ))
        .await?
        .collect()
        .await?;
    let nodes = features_json(&batches);

    let vertex = nodes
        .iter()
        .find(|n| n["id"] == json!(id))
        .cloned()
        .ok_or_else(|| AppError::not_found(&id))?;

    Ok(Json(json!({
        "vertex": vertex,
        "nodes": nodes,
        "edges": edges,
        "truncated": truncated,
    })))
}

#[tokio::main]
async fn main() {
    env_logger::init();
    let bind = std::env::var("GV_BIND").unwrap_or_else(|_| BIND_DEFAULT.into());
    let edge_limit = env_usize("GV_EDGE_LIMIT").unwrap_or(EDGE_LIMIT_DEFAULT);
    let state = AppState {
        ctx: Arc::new(tokio::sync::OnceCell::new()),
        edge_limit,
    };
    let app = Router::new()
        .route("/api/health", get(health))
        .route("/api/vertex/{id}", get(vertex))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .unwrap_or_else(|e| panic!("не удалось занять {bind}: {e}"));
    println!(
        "API визуализатора: http://{bind} (ballista: {})",
        scheduler_url()
    );
    println!("Вершина: curl 'http://<host>/api/vertex/070:100428810'");
    axum::serve(listener, app).await.unwrap();
}
