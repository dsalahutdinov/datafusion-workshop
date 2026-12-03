use std::time::Instant;

use arrow_flight::sql::client::FlightSqlServiceClient;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::print_batches;
use futures::TryStreamExt;
use tonic::transport::Channel;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sql = std::env::args().nth(1).unwrap_or_else(|| {
        eprintln!(
            "Использование: cargo run --example 05_distributed_flight_client -- \"SELECT ...\""
        );
        eprintln!("Пример: SELECT count(*) AS transfers FROM transactions");
        std::process::exit(2);
    });
    let url = std::env::var("DF_FLIGHT_SERVER_URL")
        .unwrap_or_else(|_| "http://localhost:31337".to_string());

    let channel = Channel::from_shared(url.clone())?.connect().await?;
    let mut client = FlightSqlServiceClient::new(channel);

    let started = Instant::now();
    let info = client.execute(sql, None).await?;
    let ticket = info
        .endpoint
        .first()
        .and_then(|e| e.ticket.clone())
        .ok_or_else(|| format!("сервер {url} вернул endpoint без тикета"))?;
    let batches: Vec<RecordBatch> = client.do_get(ticket).await?.try_collect().await?;

    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    if rows == 0 {
        println!("(0 строк)");
    } else {
        print_batches(&batches)?;
    }
    println!("\n{} строк, время: {:?}", rows, started.elapsed());

    Ok(())
}
