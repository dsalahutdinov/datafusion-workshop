use datafusion::arrow::datatypes::DataType;
use datafusion::error::Result;
use datafusion::prelude::*;
use datafusion_workshop::common::{aml_parquet_url, load_dotenv, register_s3_store};

#[tokio::main]
async fn main() -> Result<()> {
    load_dotenv();

    let ctx = SessionContext::new();

    register_s3_store(&ctx)?;
    let parquet_url = aml_parquet_url();
    println!("Parquet: {parquet_url}\n");

    let options = ParquetReadOptions::default()
        .table_partition_cols(vec![("tx_date".to_string(), DataType::Utf8)]);

    let df = ctx
        .read_parquet(parquet_url.clone(), options.clone())
        .await?;

    println!();
    println!("DataFrame API:");
    df.clone()
        .select_columns(&["tx_date", "from_account", "to_account", "amount_paid"])?
        .filter(col("amount_paid").gt(lit(1_000_000.0)))?
        .sort(vec![col("amount_paid").sort(false, false)])?
        .limit(0, Some(5))?
        .show()
        .await?;

    ctx.register_parquet("transactions", &parquet_url, options)
        .await?;

    println!();
    println!("SQL:");
    ctx.sql(
        "SELECT     tx_date, from_account, to_account, amount_paid \
         FROM       transactions WHERE amount_paid > 1000000 \
         ORDER BY   amount_paid DESC \
         LIMIT 5",
    )
    .await?
    .show()
    .await?;

    Ok(())
}
