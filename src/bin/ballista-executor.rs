use std::sync::Arc;

use ballista_core::error::Result;
use ballista_core::object_store::{runtime_env_with_s3_support, session_config_with_s3_support};
use ballista_core::registry::BallistaFunctionRegistry;
use ballista_executor::executor_process::{ExecutorProcessConfig, start_executor_process};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::SessionConfig;

use datafusion_workshop::common::env_usize;

const DEFAULT_BIND_HOST: &str = "0.0.0.0";
const DEFAULT_EXTERNAL_HOST: &str = "ballista-executor";
const DEFAULT_SCHEDULER_HOST: &str = "ballista-scheduler";
const DEFAULT_VCORES: usize = 2;
const DEFAULT_MEMORY_POOL_SIZE: u64 = 2 * 1024 * 1024 * 1024;
const DEFAULT_FLIGHT_PORT: u16 = 50051;
const DEFAULT_GRPC_PORT: u16 = 50052;

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_u16_or(name: &str, default: u16) -> u16 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn workshop_config() -> SessionConfig {
    let mut config = session_config_with_s3_support().set_bool(
        "datafusion.execution.parquet.schema_force_view_types",
        false,
    );
    if let Some(partitions) = env_usize("DF_TARGET_PARTITIONS") {
        config = config.with_target_partitions(partitions);
    }
    config
}

fn workshop_function_registry() -> BallistaFunctionRegistry {
    let state = SessionStateBuilder::new().with_default_features().build();
    BallistaFunctionRegistry::from(&state)
}

fn advertised_host() -> String {
    if let Ok(host) = std::env::var("BALLISTA_EXTERNAL_HOST") {
        return host;
    }
    if let Ok(hostname) = std::fs::read_to_string("/etc/hostname") {
        let hostname = hostname.trim();
        if !hostname.is_empty() {
            return hostname.to_string();
        }
    }
    DEFAULT_EXTERNAL_HOST.to_string()
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();

    let vcores = env_usize("BALLISTA_VCORES").unwrap_or(DEFAULT_VCORES);
    let memory_pool_size =
        env_usize("BALLISTA_MEMORY_POOL_SIZE").unwrap_or(DEFAULT_MEMORY_POOL_SIZE as usize) as u64;

    let config = ExecutorProcessConfig {
        bind_host: env_or("BALLISTA_BIND_HOST", DEFAULT_BIND_HOST),
        external_host: Some(advertised_host()),
        port: env_u16_or("BALLISTA_PORT", DEFAULT_FLIGHT_PORT),
        grpc_port: env_u16_or("BALLISTA_GRPC_PORT", DEFAULT_GRPC_PORT),
        scheduler_host: env_or("BALLISTA_SCHEDULER_HOST", DEFAULT_SCHEDULER_HOST),
        vcores,
        memory_pool_size: Some(memory_pool_size),
        work_dir: Some(env_or("BALLISTA_WORK_DIR", "/tmp/ballista")),
        override_config_producer: Some(Arc::new(workshop_config)),
        override_runtime_producer: Some(Arc::new(runtime_env_with_s3_support)),
        override_function_registry: Some(Arc::new(workshop_function_registry())),
        ..Default::default()
    };

    println!(
        "ballista-executor: {}:{}, external: {}, scheduler: {}:{}, vcores: {vcores}",
        config.bind_host,
        config.port,
        config.external_host.as_deref().unwrap_or("<не задан>"),
        config.scheduler_host,
        config.scheduler_port,
    );
    start_executor_process(Arc::new(config)).await
}
