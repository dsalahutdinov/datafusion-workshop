use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;

use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, CommandPreparedStatementQuery, CommandStatementQuery,
    DoPutPreparedStatementResult, ProstMessageExt as _, SqlInfo, TicketStatementQuery,
};
use arrow_flight::{
    Action, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse,
    IpcMessage, SchemaAsIpc, Ticket,
};
use bytes::Bytes;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::ipc::writer::IpcWriteOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::object_store::ObjectStore;
use datafusion::object_store::path::Path as ObjectStorePath;
use datafusion::prelude::SessionContext;
use futures::{Stream, StreamExt, TryStreamExt};
use prost::Message;
use tonic::{Request, Response, Status, Streaming};

use datafusion_workshop::common::{
    GRAPH_EDGES_URL, GRAPH_VERTICES_URL, S3_BUCKET, aml_parquet_url, register_s3_store,
};
use datafusion_workshop::common_distributed::coordinator_context;

fn internal(err: DataFusionError) -> Status {
    Status::internal(err.to_string())
}

fn sql_from_handle(handle: &Bytes) -> Result<String, Status> {
    String::from_utf8(handle.to_vec())
        .map_err(|e| Status::invalid_argument(format!("хендл не UTF-8: {e}")))
}

fn schema_ipc_bytes(schema: &Schema) -> Result<Bytes, Status> {
    let ipc: IpcMessage = SchemaAsIpc::new(schema, &IpcWriteOptions::default())
        .try_into()
        .map_err(|e: ArrowError| Status::internal(e.to_string()))?;
    Ok(ipc.0)
}

struct FlightSqlCoordinator {
    ctx: Arc<SessionContext>,
    advertise: String,
}

impl FlightSqlCoordinator {
    async fn build_flight_info(
        &self,
        sql: &str,
        ticket: Ticket,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let df = self.ctx.sql(sql).await.map_err(internal)?;
        let info = FlightInfo::new()
            .try_with_schema(df.schema().as_arrow())
            .map_err(|e| Status::internal(e.to_string()))?
            .with_descriptor(request.into_inner())
            .with_endpoint(
                FlightEndpoint::new()
                    .with_ticket(ticket)
                    .with_location(self.advertise.clone()),
            );
        Ok(Response::new(info))
    }

    async fn stream_results(
        &self,
        sql: &str,
    ) -> Result<Response<<FlightSqlCoordinator as FlightService>::DoGetStream>, Status> {
        let df = self.ctx.sql(sql).await.map_err(internal)?;
        let stream = df.execute_stream().await.map_err(internal)?;
        let encoded = FlightDataEncoderBuilder::new()
            .with_schema(stream.schema())
            .build(stream.map_err(|e| FlightError::from_external_error(Box::new(e))))
            .map(|item| item.map_err(Status::from));
        Ok(Response::new(Box::pin(encoded)))
    }
}

#[tonic::async_trait]
impl FlightSqlService for FlightSqlCoordinator {
    type FlightService = Self;

    async fn do_handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<
        Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>,
        Status,
    > {
        let response = HandshakeResponse {
            protocol_version: 0,
            payload: Bytes::from_static(b"workshop"),
        };
        let stream: Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>> =
            Box::pin(futures::stream::once(async move { Ok(response) }));
        let mut res = Response::new(stream);
        res.metadata_mut().insert(
            "authorization",
            "Bearer workshop"
                .parse()
                .map_err(|e| Status::internal(format!("битый заголовок токена: {e}")))?,
        );
        Ok(res)
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let sql = query.query;
        let ticket = Ticket::new(
            TicketStatementQuery {
                statement_handle: Bytes::from(sql.clone()),
            }
            .as_any()
            .encode_to_vec(),
        );
        self.build_flight_info(&sql, ticket, request).await
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let sql = sql_from_handle(&ticket.statement_handle)?;
        self.stream_results(&sql).await
    }

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let df = self.ctx.sql(&query.query).await.map_err(internal)?;
        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: Bytes::from(query.query),
            dataset_schema: schema_ipc_bytes(df.schema().as_arrow())?,
            parameter_schema: schema_ipc_bytes(&Schema::empty())?,
        })
    }

    async fn do_action_close_prepared_statement(
        &self,
        _query: ActionClosePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<(), Status> {
        Ok(())
    }

    async fn get_flight_info_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let sql = sql_from_handle(&query.prepared_statement_handle)?;
        let ticket = Ticket::new(query.as_any().encode_to_vec());
        self.build_flight_info(&sql, ticket, request).await
    }

    async fn do_put_prepared_statement_query(
        &self,
        query: CommandPreparedStatementQuery,
        _request: Request<PeekableFlightDataStream>,
    ) -> Result<DoPutPreparedStatementResult, Status> {
        Ok(DoPutPreparedStatementResult {
            prepared_statement_handle: Some(query.prepared_statement_handle),
        })
    }

    async fn do_get_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let sql = sql_from_handle(&query.prepared_statement_handle)?;
        self.stream_results(&sql).await
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

async fn graph_tables_available(ctx: &SessionContext) -> Result<bool> {
    let store_url = ObjectStoreUrl::parse(format!("s3://{S3_BUCKET}/"))?;
    let store = ctx.runtime_env().object_store(&store_url)?;
    let prefix = ObjectStorePath::from("graph/vertices");
    match store.list(Some(&prefix)).next().await {
        Some(Ok(_)) => Ok(true),
        Some(Err(e)) => Err(DataFusionError::from(e)),
        None => Ok(false),
    }
}

async fn register_graph_tables(ctx: &SessionContext) -> Result<()> {
    for (name, url) in [
        ("graph_vertices", GRAPH_VERTICES_URL),
        ("graph_edges", GRAPH_EDGES_URL),
    ] {
        ctx.sql(&format!(
            "CREATE EXTERNAL TABLE {name} STORED AS PARQUET LOCATION '{url}'"
        ))
        .await?
        .collect()
        .await?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctx = coordinator_context()?;
    register_s3_store(&ctx)?;

    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE transactions STORED AS PARQUET LOCATION '{}' \
         PARTITIONED BY (tx_date)",
        aml_parquet_url()
    ))
    .await?
    .collect()
    .await?;
    if graph_tables_available(&ctx).await? {
        register_graph_tables(&ctx).await?;
    } else {
        println!("Графа в S3 нет (его пишет make run-04) — таблицы graph_* не зарегистрированы\n");
    }

    let port: u16 = std::env::var("FLIGHT_SERVER_PORT")
        .unwrap_or_else(|_| "31337".to_string())
        .parse()?;
    let advertise = std::env::var("DF_FLIGHT_SERVER_URL")
        .unwrap_or_else(|_| "http://localhost:31337".to_string());

    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
    println!("distributed-flight-server: Flight SQL на {addr} (advertise: {advertise})\n");
    tonic::transport::Server::builder()
        .add_service(FlightServiceServer::new(FlightSqlCoordinator {
            ctx: Arc::new(ctx),
            advertise,
        }))
        .serve(addr)
        .await?;
    Ok(())
}
