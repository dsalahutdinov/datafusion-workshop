use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::error::Result;
use datafusion::object_store::ObjectStoreExt;
use datafusion::object_store::path::Path as ObjectStorePath;
use datafusion::prelude::{CsvReadOptions, SessionContext};

use datafusion_workshop::common::{
    aml_csv_gz_path, aml_parquet_url, aml_schema, clear_s3_prefix, load_dotenv, path_to_str,
    register_bounded_s3_store,
};

const LEGACY_PARQUET: &str = "hi_small_trans.parquet";

const MAX_CONCURRENT_PUTS: usize = 8;

#[tokio::main]
async fn main() -> Result<()> {
    load_dotenv();

    let ctx = SessionContext::new();
    let store = register_bounded_s3_store(&ctx, MAX_CONCURRENT_PUTS)?;

    let to = aml_parquet_url();
    println!("Covert data/hi_small_trans.csv.gz -> {to}");

    clear_s3_prefix(store.as_ref(), "transactions_by_txdate").await?;
    clear_s3_prefix(store.as_ref(), "raw_data").await?;

    let schema = aml_schema();
    let options = CsvReadOptions::new()
        .has_header(true)
        .schema(&schema)
        .file_compression_type(FileCompressionType::GZIP)
        .file_extension(".gz");
    ctx.register_csv("aml", path_to_str(&aml_csv_gz_path())?, options)
        .await?;

    ctx.sql(&format!(
        "COPY (SELECT
                arrow_cast(to_timestamp(ts, '%Y/%m/%d %H:%M'), 'Timestamp(Microsecond, None)') AS ts,
                cast(cast(to_timestamp(ts, '%Y/%m/%d %H:%M') AS DATE) AS VARCHAR) AS tx_date,
                from_bank || ':' || from_account AS from_account,
                to_bank || ':' || to_account AS to_account,
                amount_paid,
                is_laundering
             FROM aml)
         TO '{to}' STORED AS PARQUET PARTITIONED BY (tx_date)"
    ))
    .await?
    .collect()
    .await?;

    let legacy = ObjectStorePath::from(LEGACY_PARQUET);
    if store.head(&legacy).await.is_ok() {
        store.delete(&legacy).await?;
        println!("Удалён старый плоский parquet: {LEGACY_PARQUET}");
    }

    println!("Done: {to}");
    Ok(())
}
