use std::net::SocketAddr;
use std::sync::Arc;

use ballista_core::error::Result;
use ballista_core::object_store::{session_config_with_s3_support, session_state_with_s3_support};
use ballista_scheduler::cluster::BallistaCluster;
use ballista_scheduler::config::SchedulerConfig;
use ballista_scheduler::scheduler_process::start_server;
use datafusion::prelude::SessionConfig;

use datafusion_workshop::common::env_usize;

const DEFAULT_BIND_HOST: &str = "0.0.0.0";
const DEFAULT_EXTERNAL_HOST: &str = "ballista-scheduler";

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

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();

    #[allow(deprecated)]
    let config = SchedulerConfig {
        bind_host: std::env::var("BALLISTA_BIND_HOST")
            .unwrap_or_else(|_| DEFAULT_BIND_HOST.to_string()),
        external_host: std::env::var("BALLISTA_EXTERNAL_HOST")
            .unwrap_or_else(|_| DEFAULT_EXTERNAL_HOST.to_string()),
        enable_embedded_flight_proxy: true,
        override_config_producer: Some(Arc::new(workshop_config)),
        override_session_builder: Some(Arc::new(session_state_with_s3_support)),
        ..Default::default()
    };

    let addr: SocketAddr = format!("{}:{}", config.bind_host, config.bind_port)
        .parse()
        .map_err(|e| {
            ballista_core::error::BallistaError::Configuration(format!(
                "неверный адрес планировщика: {e}"
            ))
        })?;

    println!(
        "ballista-scheduler: {addr} (external: {})",
        config.external_host
    );
    let cluster = BallistaCluster::new_from_config(&config).await?;
    start_server(cluster, addr, Arc::new(config)).await
}
