use datafusion::error::Result;
use datafusion::physical_plan::displayable;
use datafusion::prelude::*;

use datafusion_workshop::common::{
    env_usize, load_dotenv, register_s3_store, register_workshop_tables,
};

#[tokio::main]
async fn main() -> Result<()> {
    load_dotenv();

    let mut config = SessionConfig::new();
    if let Some(partitions) = env_usize("DF_TARGET_PARTITIONS") {
        config = config.with_target_partitions(partitions);
    }
    let ctx = SessionContext::new_with_config(config);
    register_s3_store(&ctx)?;

    let spark = register_workshop_tables(&ctx).await?;
    if !spark {
        println!("spark_graph_* не зарегистрированы — запустите make spark-provision и make spark-pagerank");
        return Ok(());
    }

    ctx.sql(
        "CREATE EXTERNAL TABLE ballista_pageranks \
         STORED AS PARQUET \
         LOCATION 's3://workshop/graph/ballista/pageranks/'",
    )
    .await?
    .collect()
    .await?;

    println!("Болванка: замените запрос на сравнение spark_graph_pageranks и ballista_pageranks");
    let query = "SELECT 1 = 1";

    let df = ctx.sql(query).await?;
    df.clone().show().await?;

    println!("{}", df.logical_plan().display_indent());
    let plan = df.create_physical_plan().await?;
    println!("{}", displayable(plan.as_ref()).indent(false));

    Ok(())
}
