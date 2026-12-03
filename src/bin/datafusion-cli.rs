use std::sync::Arc;

use clap::Parser;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_cli::catalog::DynamicObjectStoreCatalog;
use datafusion_cli::exec;
use datafusion_cli::functions::ParquetMetadataFunc;
use datafusion_cli::object_storage::instrumented::InstrumentedObjectStoreRegistry;
use datafusion_cli::print_format::PrintFormat;
use datafusion_cli::print_options::{MaxRows, PrintOptions};

use datafusion_workshop::common::{
    env_usize, load_dotenv, register_s3_store, register_workshop_tables,
};

#[derive(Debug, Parser)]
#[clap(about = "Локальный SQL-REPL DataFusion поверх parquet на S3")]
struct Args {
    #[clap(short, long)]
    command: Vec<String>,

    #[clap(short, long, num_args = 0..)]
    file: Vec<String>,

    #[clap(long, value_enum, default_value_t = PrintFormat::Table)]
    format: PrintFormat,

    #[clap(long, default_value = "40")]
    maxrows: MaxRows,

    #[clap(short, long)]
    quiet: bool,

    #[clap(long)]
    color: bool,
}

async fn build_context(
    instrumented_registry: Arc<InstrumentedObjectStoreRegistry>,
) -> Result<SessionContext> {
    let mut config = SessionConfig::new().with_information_schema(true);
    if let Some(partitions) = env_usize("DF_TARGET_PARTITIONS") {
        config = config.with_target_partitions(partitions);
    }
    let runtime_env = RuntimeEnvBuilder::new()
        .with_object_store_registry(instrumented_registry.clone())
        .build_arc()?;
    let ctx = SessionContext::new_with_config_rt(config, runtime_env).enable_url_table();
    ctx.refresh_catalogs().await?;
    ctx.register_catalog_list(Arc::new(DynamicObjectStoreCatalog::new(
        ctx.state().catalog_list().clone(),
        ctx.state_weak_ref(),
    )));
    ctx.register_udtf("parquet_metadata", Arc::new(ParquetMetadataFunc {}));
    register_s3_store(&ctx)?;
    let spark_tables = register_workshop_tables(&ctx).await?;
    if !spark_tables {
        println!(
            "Таблицы spark_graph_* зарегистрированы не полностью — \
             запустите make spark-graph и spark-pagerank"
        );
    }
    Ok(ctx)
}

#[tokio::main]
async fn main() -> Result<()> {
    load_dotenv();

    let args = Args::parse();
    if !args.quiet {
        println!("DataFusion CLI (datafusion-workshop)");
    }

    let instrumented_registry = Arc::new(InstrumentedObjectStoreRegistry::new());
    let ctx = build_context(instrumented_registry.clone()).await?;

    let mut print_options = PrintOptions {
        format: args.format,
        quiet: args.quiet,
        maxrows: args.maxrows,
        color: args.color,
        instrumented_registry,
    };

    let repl_mode = args.file.is_empty() && args.command.is_empty();
    if !args.file.is_empty() {
        exec::exec_from_files(&ctx, args.file, &print_options).await?;
    }
    if !args.command.is_empty() {
        exec::exec_from_commands(&ctx, args.command, &print_options).await?;
    }
    if repl_mode {
        exec::exec_from_repl(&ctx, &mut print_options)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    }
    Ok(())
}
