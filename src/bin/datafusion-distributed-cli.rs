use std::sync::Arc;

use clap::Parser;
use datafusion::error::{DataFusionError, Result};
use datafusion_cli::exec;
use datafusion_cli::object_storage::instrumented::InstrumentedObjectStoreRegistry;
use datafusion_cli::print_format::PrintFormat;
use datafusion_cli::print_options::{MaxRows, PrintOptions};

use datafusion_workshop::common::{load_dotenv, register_s3_store, register_workshop_tables};
use datafusion_workshop::common_distributed::coordinator_context;

#[derive(Debug, Parser)]
#[clap(about = "SQL-REPL DataFusion поверх кластера datafusion-distributed")]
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

#[tokio::main]
async fn main() -> Result<()> {
    load_dotenv();

    let args = Args::parse();
    if !args.quiet {
        println!("DataFusion Distributed CLI (datafusion-workshop)");
        println!("Кластер поднимается отдельно: make distributed-up");
    }

    let ctx = coordinator_context()?;
    register_s3_store(&ctx)?;
    let spark_tables = register_workshop_tables(&ctx).await?;
    if !spark_tables {
        println!(
            "Таблицы spark_graph_* зарегистрированы не полностью — \
             запустите make spark-graph и spark-pagerank"
        );
    }

    let mut print_options = PrintOptions {
        format: args.format,
        quiet: args.quiet,
        maxrows: args.maxrows,
        color: args.color,
        instrumented_registry: Arc::new(InstrumentedObjectStoreRegistry::new()),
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
