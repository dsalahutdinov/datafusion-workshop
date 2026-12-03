use datafusion::arrow::datatypes::DataType;
use datafusion::error::Result;
use datafusion::physical_plan::displayable;
use datafusion::prelude::*;

use datafusion_workshop::common::{aml_parquet_url, load_dotenv, register_s3_store};
use datafusion_workshop::common_distributed::coordinator_context;

#[tokio::main]
async fn main() -> Result<()> {
    load_dotenv();

    let ctx = coordinator_context()?;

    register_s3_store(&ctx)?;
    let parquet_url = aml_parquet_url();
    let options = ParquetReadOptions::default()
        .table_partition_cols(vec![("tx_date".to_string(), DataType::Utf8)]);
    ctx.register_parquet("transactions", &parquet_url, options)
        .await?;

    let df = ctx
        .sql(
            "SELECT tx_date, from_account, to_account, amount_paid
             FROM transactions
             WHERE amount_paid > 1000000
             ORDER BY amount_paid DESC
             LIMIT 5",
        )
        .await?;

    let show_result = std::env::var("DF_SHOW_RESULT")
        .map(|v| v != "0")
        .unwrap_or(true);
    if show_result {
        println!("=== Результат: топ-5 крупнейших переводов ===");
        df.clone().show().await?;
    }

    println!("=== Распределённый физический план ===");
    let plan = df.create_physical_plan().await?;
    println!("{}", displayable(plan.as_ref()).indent(false));

    Ok(())
}
