use datafusion::catalog::Session;
use datafusion::common::display::ToStringifiedPlan;
use datafusion::error::Result;
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{ExplainFormat, LogicalPlan, PlanType, StringifiedPlan};
use datafusion::physical_plan::explain::ExplainExec;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_distributed::grpc::{DefaultChannelResolver, create_worker_client};
use datafusion_distributed::{
    ChannelResolver, DistributedConfig, DistributedExt, SessionStateBuilderExt, WorkerChannel,
    WorkerResolver, create_distributed_plan,
};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use url::Url;

use crate::common::env_usize;

pub fn workers() -> Vec<String> {
    match std::env::var("DF_WORKERS") {
        Ok(list) if !list.trim().is_empty() => list
            .split(',')
            .map(|w| w.trim().trim_end_matches('/').to_string())
            .filter(|w| !w.is_empty())
            .collect(),
        _ => [
            "http://localhost:8001",
            "http://localhost:8002",
            "http://localhost:8003",
            "http://localhost:8004",
        ]
        .iter()
        .map(|w| w.to_string())
        .collect(),
    }
}

pub struct FixedWorkers(Vec<Url>);

impl WorkerResolver for FixedWorkers {
    fn get_urls(&self) -> Result<Vec<Url>> {
        Ok(self.0.clone())
    }
}

#[derive(Debug)]
struct ExplainDistributedPlanner {
    prev: Option<Arc<dyn QueryPlanner + Send + Sync>>,
}

impl ExplainDistributedPlanner {
    async fn local_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match &self.prev {
            Some(prev) => prev.create_physical_plan(logical_plan, session).await,
            None => {
                DefaultPhysicalPlanner::default()
                    .create_physical_plan(logical_plan, session)
                    .await
            }
        }
    }
}

#[async_trait::async_trait]
impl QueryPlanner for ExplainDistributedPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let LogicalPlan::Explain(e) = logical_plan else {
            return self.local_plan(logical_plan, session).await;
        };
        if !e.logical_optimization_succeeded
            || matches!(
                e.explain_format,
                ExplainFormat::PostgresJSON | ExplainFormat::Graphviz
            )
        {
            return self.local_plan(logical_plan, session).await;
        }
        let config = &session.config_options().explain;
        let distributed =
            create_distributed_plan(self.local_plan(e.plan.as_ref(), session).await?, session)
                .await?;
        let mut stringified_plans = vec![];
        if !config.physical_plan_only {
            stringified_plans.clone_from(&e.stringified_plans);
            stringified_plans.push(e.plan.to_stringified(PlanType::FinalLogicalPlan));
        }
        if !config.logical_plan_only {
            let rendered = match e.explain_format {
                ExplainFormat::Tree => displayable(distributed.as_ref())
                    .set_tree_maximum_render_width(config.tree_maximum_render_width)
                    .tree_render()
                    .to_string(),
                _ => {
                    let show_statistics = e.show_statistics.unwrap_or(config.show_statistics);
                    displayable(distributed.as_ref())
                        .set_show_statistics(show_statistics)
                        .set_statistics_registry(
                            session.statistics_registry().cloned().unwrap_or_default(),
                        )
                        .set_show_schema(config.show_schema)
                        .indent(e.verbose)
                        .to_string()
                }
            };
            stringified_plans.push(StringifiedPlan::new(PlanType::FinalPhysicalPlan, rendered));
        }
        Ok(Arc::new(ExplainExec::new(
            Arc::clone(e.schema.inner()),
            stringified_plans,
            e.verbose,
        )))
    }
}

pub fn coordinator_context() -> Result<SessionContext> {
    let mut config = SessionConfig::new().with_information_schema(true).set_bool(
        "datafusion.execution.parquet.schema_force_view_types",
        false,
    );
    if let Some(partitions) = env_usize("DF_TARGET_PARTITIONS") {
        config = config.with_target_partitions(partitions);
    }
    let target_partitions = config.target_partitions();
    let scan_chunk_bytes = env_usize("DF_FILE_SCAN_BYTES_PER_PARTITION").unwrap_or(1 << 20);
    let mut d_cfg = DistributedConfig::default();
    d_cfg.file_scan_config_bytes_per_partition = scan_chunk_bytes;
    config.options_mut().extensions.insert(d_cfg);
    let workers = workers();
    let resolver = FixedWorkers(
        workers
            .iter()
            .map(|w| Url::parse(w).expect("адреса воркеров валидны"))
            .collect(),
    );
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(config)
        .with_query_planner(Arc::new(ExplainDistributedPlanner { prev: None }))
        .with_distributed_planner()
        .with_distributed_worker_resolver(resolver)
        .build();
    println!(
        "Координатор + {} воркеров: {:?}\n\
         Настройки: target_partitions={}, file_scan_config_bytes_per_partition={}\n",
        workers.len(),
        workers,
        target_partitions,
        scan_chunk_bytes
    );
    Ok(SessionContext::from(state))
}

static PORT_MAP: LazyLock<HashMap<u16, String>> = LazyLock::new(|| {
    std::env::var("DF_WORKER_PORT_MAP")
        .unwrap_or_default()
        .split(',')
        .filter_map(|pair| {
            let pair = pair.trim();
            let (port, addr) = pair.split_once('=')?;
            Some((port.parse().ok()?, addr.trim().to_string()))
        })
        .collect()
});

#[derive(Default)]
pub struct PortMappedChannelResolver {
    inner: DefaultChannelResolver,
}

#[async_trait::async_trait]
impl ChannelResolver for PortMappedChannelResolver {
    async fn get_worker_client_for_url(&self, url: &Url) -> Result<Box<dyn WorkerChannel>> {
        let mapped = match url.port().and_then(|p| PORT_MAP.get(&p)) {
            Some(addr) => Url::parse(&format!("{}://{}", url.scheme(), addr))
                .expect("адрес из DF_WORKER_PORT_MAP валиден"),
            None => url.clone(),
        };
        let channel = self.inner.get_channel(&mapped).await?;
        Ok(create_worker_client(channel))
    }
}
