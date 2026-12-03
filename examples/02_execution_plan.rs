use datafusion::arrow::datatypes::DataType;
use datafusion::error::Result;
use datafusion::physical_plan::displayable;
use datafusion::prelude::*;

use datafusion_workshop::common::{aml_parquet_url, env_usize, load_dotenv, register_s3_store};

#[tokio::main]
async fn main() -> Result<()> {
    load_dotenv();

    let mut config = SessionConfig::new();
    if let Some(partitions) = env_usize("DF_TARGET_PARTITIONS") {
        config = config.with_target_partitions(partitions);
    }
    let ctx = SessionContext::new_with_config(config);
    register_s3_store(&ctx)?;
    let parquet_url = aml_parquet_url();
    println!("Parquet: {parquet_url}");

    ctx.register_parquet(
        "transactions_by_txdate",
        &parquet_url,
        ParquetReadOptions::default()
            .table_partition_cols(vec![("tx_date".to_string(), DataType::Utf8)]),
    )
    .await?;

    let df = ctx
        .sql(
            "SELECT DISTINCT id, substr(md5(id), 1, 1) AS bkt \
             FROM ( \
                 SELECT from_account AS id FROM transactions_by_txdate \
                 UNION ALL \
                 SELECT to_account AS id FROM transactions_by_txdate \
             )",
        )
        .await?;
    // WHERE tx_date='2022-09-01'

    let plan = df.create_physical_plan().await?;
    println!("{}", displayable(plan.as_ref()).indent(false));

    Ok(())
}
