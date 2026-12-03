use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use datafusion::error::Result;
use datafusion::execution::session_state::SessionState;
use datafusion_distributed::{DistributedExt, Worker, WorkerQueryContext};
use url::Url;

use datafusion_workshop::common::{S3_BUCKET, build_s3_store};
use datafusion_workshop::common_distributed::PortMappedChannelResolver;

async fn build_session_state(ctx: WorkerQueryContext) -> Result<SessionState> {
    let mut builder = ctx.builder;
    let store = build_s3_store(S3_BUCKET)?;
    let url = Url::parse(&format!("s3://{S3_BUCKET}/")).expect("s3://workshop/ — валидный URL");
    builder
        .runtime_env()
        .get_or_insert_with(Arc::default)
        .register_object_store(&url, store);
    let config = builder.config().take().unwrap_or_default();
    let builder = builder.with_config(config.set_bool(
        "datafusion.execution.parquet.schema_force_view_types",
        false,
    ));
    let builder = builder.with_distributed_channel_resolver(PortMappedChannelResolver::default());
    Ok(builder.build())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let worker = Worker::from_session_builder(build_session_state);

    let port: u16 = std::env::var("WORKER_PORT")
        .unwrap_or_else(|_| "8000".to_string())
        .parse()?;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);

    println!("distributed-worker: gRPC на {addr}");
    tonic::transport::Server::builder()
        .add_service(worker.into_worker_server())
        .serve(addr)
        .await?;
    Ok(())
}
