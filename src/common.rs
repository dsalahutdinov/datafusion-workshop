use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, Float64Array, Int64Array, RecordBatch, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::error::Result;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::object_store::aws::AmazonS3Builder;
use datafusion::object_store::path::Path as ObjectStorePath;
use datafusion::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use datafusion::prelude::SessionContext;
use futures::stream::BoxStream;
use tokio::sync::Semaphore;

pub const S3_BUCKET: &str = "workshop";

pub fn workshop_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

pub fn data_dir() -> PathBuf {
    workshop_root().join("data")
}

pub fn load_dotenv() {
    const ADDRESS_KEYS: [&str; 5] = [
        "AWS_ENDPOINT",
        "DF_WORKERS",
        "BALLISTA_SCHEDULER",
        "BALLISTA_SCHEDULER_HOST",
        "DF_FLIGHT_SERVER_URL",
    ];

    let Ok(content) = std::fs::read_to_string(workshop_root().join(".env")) else {
        return;
    };
    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let (key, value) = (key.trim(), value.trim());
        if ADDRESS_KEYS.contains(&key) || std::env::var_os(key).is_some() {
            continue;
        }
        unsafe { std::env::set_var(key, value) };
    }

    if std::env::var_os("AWS_ENDPOINT").is_none() {
        unsafe { std::env::set_var("AWS_ENDPOINT", "http://localhost:9000") };
    }
}

pub fn aml_csv_gz_path() -> PathBuf {
    data_dir().join("hi_small_trans.csv.gz")
}

pub fn aml_parquet_url() -> String {
    format!("s3://{S3_BUCKET}/transactions_by_txdate/")
}

pub fn aml_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Utf8, true),
        Field::new("from_bank", DataType::Utf8, true),
        Field::new("from_account", DataType::Utf8, true),
        Field::new("to_bank", DataType::Utf8, true),
        Field::new("to_account", DataType::Utf8, true),
        Field::new("amount_received", DataType::Float64, true),
        Field::new("receiving_currency", DataType::Utf8, true),
        Field::new("amount_paid", DataType::Float64, true),
        Field::new("payment_currency", DataType::Utf8, true),
        Field::new("payment_format", DataType::Utf8, true),
        Field::new("is_laundering", DataType::Int64, true),
    ]))
}

pub fn register_s3_store(ctx: &SessionContext) -> Result<()> {
    let url = ObjectStoreUrl::parse(format!("s3://{S3_BUCKET}/"))?;
    let _ = ctx.register_object_store(url.as_ref(), build_s3_store(S3_BUCKET)?);
    Ok(())
}

pub const SPARK_GRAPH_ROOT: &str = "s3://workshop/spark/graph";

pub async fn register_workshop_tables(ctx: &SessionContext) -> Result<bool> {
    let ddl = format!(
        "CREATE EXTERNAL TABLE transactions_by_txdate \
             STORED AS PARQUET \
             LOCATION '{}' \
             PARTITIONED BY (tx_date)",
        aml_parquet_url()
    );
    ctx.sql(&ddl).await?.collect().await?;
    let mut spark_tables = true;
    for (name, dir, partitions) in [
        ("vertices", "vertices", "PARTITIONED BY (bkt)"),
        ("edges", "edges", "PARTITIONED BY (bkt)"),
        ("pageranks", "pageranks", ""),
    ] {
        let ddl = format!(
            "CREATE EXTERNAL TABLE spark_graph_{name} \
                 STORED AS PARQUET \
                 LOCATION '{SPARK_GRAPH_ROOT}/{dir}/' \
                 {partitions}"
        );
        let ok = match ctx.sql(&ddl).await {
            Ok(df) => df.collect().await.is_ok(),
            Err(_) => false,
        };
        spark_tables &= ok;
    }
    Ok(spark_tables)
}

pub fn register_bounded_s3_store(
    ctx: &SessionContext,
    max_concurrent_puts: usize,
) -> Result<Arc<dyn ObjectStore>> {
    let url = ObjectStoreUrl::parse(format!("s3://{S3_BUCKET}/"))?;
    let store: Arc<dyn ObjectStore> = Arc::new(BoundedStore::new(
        build_s3_store(S3_BUCKET)?,
        max_concurrent_puts,
    ));
    let _ = ctx.register_object_store(url.as_ref(), Arc::clone(&store));
    Ok(store)
}

pub fn path_to_str(path: &Path) -> Result<&str> {
    path.to_str().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(format!(
            "Path is not valid UTF-8: {}",
            path.display()
        ))
    })
}

pub fn written_rows(batches: &[RecordBatch]) -> usize {
    batches
        .iter()
        .flat_map(|batch| {
            let counts = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("count — UInt64 колонка");
            (0..counts.len()).map(|i| counts.value(i) as usize)
        })
        .sum()
}

pub async fn clear_s3_prefix(store: &dyn ObjectStore, root: &str) -> Result<()> {
    let mut dirs = VecDeque::from([ObjectStorePath::from(root)]);
    while let Some(dir) = dirs.pop_front() {
        let listing = store.list_with_delimiter(Some(&dir)).await?;
        for object in &listing.objects {
            store.delete(&object.location).await?;
        }
        dirs.extend(listing.common_prefixes);
    }
    Ok(())
}

pub async fn count_partitions(store: &Arc<dyn ObjectStore>, prefix: &str) -> Result<usize> {
    let listing = store
        .list_with_delimiter(Some(&ObjectStorePath::from(prefix)))
        .await?;
    Ok(listing.common_prefixes.len())
}

pub fn env_usize(name: &str) -> Option<usize> {
    let value = std::env::var(name).ok()?;
    Some(
        value
            .trim()
            .parse()
            .unwrap_or_else(|_| panic!("{name} должен быть целым числом, получено: {value:?}")),
    )
}

pub fn build_s3_store(bucket: &str) -> datafusion::object_store::Result<Arc<dyn ObjectStore>> {
    Ok(Arc::new(
        AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()?,
    ))
}

#[derive(Debug)]
pub struct BoundedStore {
    inner: Arc<dyn ObjectStore>,
    permits: Arc<Semaphore>,
}

impl BoundedStore {
    pub fn new(inner: Arc<dyn ObjectStore>, max_concurrent_puts: usize) -> Self {
        Self {
            inner,
            permits: Arc::new(Semaphore::new(max_concurrent_puts)),
        }
    }
}

impl std::fmt::Display for BoundedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BoundedStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for BoundedStore {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> datafusion::object_store::Result<PutResult> {
        let _permit = self
            .permits
            .acquire()
            .await
            .expect("семафор не закрывается");
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: PutMultipartOptions,
    ) -> datafusion::object_store::Result<Box<dyn MultipartUpload>> {
        let upload = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(BoundedUpload {
            inner: upload,
            permits: Arc::clone(&self.permits),
        }))
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: GetOptions,
    ) -> datafusion::object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, datafusion::object_store::Result<ObjectStorePath>>,
    ) -> BoxStream<'static, datafusion::object_store::Result<ObjectStorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> BoxStream<'static, datafusion::object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> datafusion::object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectStorePath,
        to: &ObjectStorePath,
        options: CopyOptions,
    ) -> datafusion::object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[derive(Debug)]
struct BoundedUpload {
    inner: Box<dyn MultipartUpload>,
    permits: Arc<Semaphore>,
}

#[async_trait]
impl MultipartUpload for BoundedUpload {
    fn put_part(
        &mut self,
        data: PutPayload,
    ) -> futures::future::BoxFuture<'static, datafusion::object_store::Result<()>> {
        let upload = self.inner.put_part(data);
        let permits = Arc::clone(&self.permits);
        Box::pin(async move {
            let _permit = permits.acquire().await.expect("семафор не закрывается");
            upload.await
        })
    }

    async fn complete(&mut self) -> datafusion::object_store::Result<PutResult> {
        self.inner.complete().await
    }

    async fn abort(&mut self) -> datafusion::object_store::Result<()> {
        self.inner.abort().await
    }
}

pub const GRAPH_VERTICES_URL: &str = "s3://workshop/graph/vertices/";
pub const GRAPH_EDGES_URL: &str = "s3://workshop/graph/edges/";

pub const CANON_SQL: &str = "SELECT DISTINCT
    least(src, dst) AS src, greatest(src, dst) AS dst
    FROM graph_edges
    WHERE src <> dst";

pub const NB_INNER_SQL: &str = "SELECT id, array_distinct(array_agg(n)) AS neighbors
    FROM (
        SELECT src AS id, dst AS n FROM canon
        UNION ALL
        SELECT dst AS id, src AS n FROM canon
    )
    GROUP BY id";

pub fn clustering_nb_ctas_sql() -> String {
    format!("CREATE TABLE graph_nb AS WITH canon AS ({CANON_SQL}) {NB_INNER_SQL}")
}

pub fn clustering_nb_copy_sql(root: &str) -> String {
    format!("COPY (WITH canon AS ({CANON_SQL}) {NB_INNER_SQL}) TO '{root}nb/' STORED AS PARQUET")
}

pub fn clustering_tri_ctas_sql() -> String {
    format!(
        "CREATE TABLE graph_tri AS
        WITH canon AS ({CANON_SQL})
        SELECT src, dst, tr FROM (
            SELECT e.src, e.dst,
                   cardinality(array_intersect(s.neighbors, d.neighbors)) AS tr
            FROM canon e
            JOIN graph_nb s ON s.id = e.src
            JOIN graph_nb d ON d.id = e.dst
        )
        WHERE tr > 0"
    )
}

pub fn clustering_tri_copy_sql(root: &str) -> String {
    format!(
        "COPY (
            WITH canon AS ({CANON_SQL})
            SELECT src, dst, tr FROM (
                SELECT e.src, e.dst,
                       cardinality(array_intersect(s.neighbors, d.neighbors)) AS tr
                FROM canon e
                JOIN graph_nb s ON s.id = e.src
                JOIN graph_nb d ON d.id = e.dst
            )
            WHERE tr > 0
        ) TO '{root}tri/' STORED AS PARQUET"
    )
}

pub fn clustering_sql(final_select: &str) -> String {
    format!(
        "WITH vtri AS (
            SELECT id, floor(sum(tr) / 2.0) AS triangles
            FROM (
                SELECT unnest([src, dst]) AS id, tr FROM graph_tri
            )
            GROUP BY id
        ),
        deg AS (
            SELECT id, cardinality(neighbors) AS deg FROM graph_nb
        ),
        vertex_cc AS (
            SELECT v.account AS id,
                   coalesce(d.deg, 0) AS deg,
                   coalesce(t.triangles, 0.0) AS triangles,
                   CASE WHEN coalesce(d.deg, 0) < 2 THEN 0.0
                        ELSE 2.0 * coalesce(t.triangles, 0.0) / (d.deg * (d.deg - 1))
                   END AS cc
            FROM graph_vertices v
            LEFT JOIN deg d ON d.id = v.account
            LEFT JOIN vtri t ON t.id = v.account
        )
        {final_select}"
    )
}

pub const CLUSTERING_METRICS_SQL: &str = "
    SELECT count(*) AS vertices,
           cast(sum(deg) / 2 AS bigint) AS edges,
           sum(triangles) / 3.0 AS triangles,
           count(*) FILTER (WHERE deg >= 2) AS vertices_deg2,
           avg(cc) FILTER (WHERE deg >= 2) AS avg_cc,
           coalesce(sum(triangles) / nullif(sum(deg * (deg - 1)) / 2.0, 0), 0.0) AS transitivity
    FROM vertex_cc";

pub const CLUSTERING_TOP_SQL: &str = "
    SELECT id, deg, triangles, round(cc, 4) AS cc
    FROM vertex_cc
    WHERE deg >= 5
    ORDER BY cc DESC, deg DESC
    LIMIT 5";

pub const CLUSTERING_FRAUD_SQL: &str = "
    , fraud_ends AS (
        SELECT DISTINCT id FROM (
            SELECT src AS id FROM graph_edges WHERE fraud_txs > 0
            UNION
            SELECT dst AS id FROM graph_edges WHERE fraud_txs > 0
        )
    )
    SELECT count(*) AS vertices,
           count(*) FILTER (WHERE f.id IS NOT NULL) AS fraud_end_vertices,
           avg(cc) FILTER (WHERE deg >= 2) AS avg_cc_all,
           avg(cc) FILTER (WHERE deg >= 2 AND f.id IS NOT NULL) AS avg_cc_fraud_ends
    FROM vertex_cc v
    LEFT JOIN fraud_ends f ON f.id = v.id";

#[derive(Debug, Clone)]
pub struct ClusteringMetrics {
    pub vertices: u64,
    pub edges: u64,
    pub triangles: f64,
    pub vertices_deg2: u64,
    pub avg_cc: f64,
    pub transitivity: f64,
}

impl std::fmt::Display for ClusteringMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "Вершины: {} (deg >= 2: {})",
            self.vertices, self.vertices_deg2
        )?;
        writeln!(f, "Рёбра после канонизации: {}", self.edges)?;
        writeln!(f, "Треугольники: {}", self.triangles)?;
        writeln!(f, "Средний CC (deg >= 2): {}", self.avg_cc)?;
        write!(f, "Transitivity: {}", self.transitivity)
    }
}

pub fn clustering_metrics(batches: &[RecordBatch]) -> Result<ClusteringMetrics> {
    let batch = batches.first().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution("clustering_metrics: пустой результат".into())
    })?;
    let as_u64 = |name: &str| -> u64 {
        batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .unwrap_or_else(|| panic!("{name} — Int64 колонка метрик"))
            .value(0) as u64
    };
    let as_f64 = |name: &str| -> f64 {
        let col = batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .unwrap_or_else(|| panic!("{name} — Float64 колонка метрик"));
        if col.is_null(0) { 0.0 } else { col.value(0) }
    };
    Ok(ClusteringMetrics {
        vertices: as_u64("vertices"),
        edges: as_u64("edges"),
        triangles: as_f64("triangles"),
        vertices_deg2: as_u64("vertices_deg2"),
        avg_cc: as_f64("avg_cc"),
        transitivity: as_f64("transitivity"),
    })
}
