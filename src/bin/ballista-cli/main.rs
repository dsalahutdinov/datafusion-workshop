use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use ballista::prelude::SessionContextExt;
use ballista_cli::BALLISTA_CLI_VERSION;
use ballista_cli::exec;
use ballista_cli::print_format::PrintFormat;
use ballista_cli::print_options::{MaxRows, PrintOptions};
use ballista_core::object_store::{session_config_with_s3_support, session_state_with_s3_support};
use clap::Parser;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use datafusion_cli::object_storage::instrumented::InstrumentedObjectStoreRegistry;

use datafusion_workshop::common::{env_usize, load_dotenv};

const DEFAULT_SCHEDULER_PORT: u16 = 50050;

#[derive(Debug, Parser)]
#[clap(author, version, about = "SQL-клиент к кластеру Ballista")]
struct Args {
    #[clap(long)]
    host: Option<String>,

    #[clap(long, default_value_t = DEFAULT_SCHEDULER_PORT)]
    port: u16,

    #[clap(short, long, num_args = 0..)]
    file: Vec<String>,

    #[clap(long, value_enum, default_value_t = PrintFormat::Table)]
    format: PrintFormat,

    #[clap(short, long)]
    quiet: bool,

    #[clap(long)]
    color: bool,
}

async fn build_context(args: &Args) -> Result<SessionContext> {
    let mut config = session_config_with_s3_support();
    if let Some(partitions) = env_usize("DF_TARGET_PARTITIONS") {
        config = config.with_target_partitions(partitions);
    }

    match args
        .host
        .clone()
        .or_else(|| std::env::var("BALLISTA_SCHEDULER_HOST").ok())
    {
        Some(host) => {
            let address = format!("df://{host}:{}", args.port);
            let state = session_state_with_s3_support(config)?;
            println!("Ballista remote: {address}");
            let ctx = SessionContext::remote_with_state(&address, state).await?;
            Ok(ctx)
        }
        None => {
            let state = session_state_with_s3_support(config)?;
            println!("Ballista standalone (в процессе)");
            let ctx = SessionContext::standalone_with_state(state).await?;
            Ok(ctx)
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    load_dotenv();

    env_logger::init();
    let args = Args::parse();

    if !args.quiet {
        println!("Ballista CLI v{BALLISTA_CLI_VERSION}");
    }

    let ctx = build_context(&args).await?;

    let mut print_options = PrintOptions {
        format: args.format,
        quiet: args.quiet,
        maxrows: MaxRows::Unlimited,
        color: args.color,
        instrumented_registry: Arc::new(InstrumentedObjectStoreRegistry::new()),
    };

    if args.file.is_empty() {
        exec::exec_from_repl(&ctx, &mut print_options, Arc::new(AtomicBool::new(false))).await;
    } else {
        for f in &args.file {
            let path = PathBuf::from(f);
            if !path.is_file() {
                return Err(DataFusionError::Execution(format!("файл не найден: {f}")));
            }
        }
        exec::exec_from_files(args.file.clone(), &ctx, &print_options).await;
    }
    Ok(())
}
