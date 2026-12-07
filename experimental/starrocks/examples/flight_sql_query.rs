//! Runs SQL statements on a StarRocks FE over Arrow Flight SQL, as the integration scripts run
//! them with the `mysql` client: `;`-separated statements on standard input in one session. The
//! rows of the last statement go to standard output as tab-separated text, or are only counted
//! (`--rows count`), and a line `rows=<n> seconds=<s>` goes to standard error.
//!
//! The FE answers a query with a ticket and the address of the CN that holds the result, so the
//! rows are read from that CN's Arrow Flight server and not through the FE.

use std::{
    io::{Read, Write},
    time::Instant,
};

use anyhow::{Context, Result, anyhow};
use arrow_flight::{
    FlightInfo, flight_service_client::FlightServiceClient, sql::client::FlightSqlServiceClient,
};
use clap::{Parser, ValueEnum};
use futures::TryStreamExt;
use tonic::transport::{Channel, Endpoint};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    /// The FE's `arrow_flight_port`.
    #[arg(long)]
    port: u16,
    #[arg(long, default_value = "root")]
    user: String,
    #[arg(long, default_value = "")]
    password: String,
    #[arg(long, value_enum, default_value_t = Rows::Text)]
    rows: Rows,
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
enum Rows {
    Text,
    Count,
}

async fn connect(uri: &str) -> Result<FlightSqlServiceClient<Channel>> {
    let channel = Endpoint::from_shared(uri.to_string())?
        .connect()
        .await
        .with_context(|| format!("no Arrow Flight server at {uri}"))?;
    // A server may send a record batch as one message of any size.
    let inner = FlightServiceClient::new(channel).max_decoding_message_size(usize::MAX);
    Ok(FlightSqlServiceClient::new_from_inner(inner))
}

/// Reads every stream of `info` from where the FE says it is, and writes its rows to `out` when
/// there is one. Returns the number of rows.
async fn read(
    token: Option<&String>,
    info: FlightInfo,
    mut out: Option<&mut arrow_csv::Writer<std::io::StdoutLock<'static>>>,
) -> Result<usize> {
    let mut rows = 0;
    for endpoint in info.endpoint {
        let ticket = endpoint
            .ticket
            .ok_or_else(|| anyhow!("the FE sent an endpoint without a ticket"))?;
        let location = endpoint
            .location
            .first()
            .ok_or_else(|| anyhow!("the FE sent an endpoint without a location"))?;
        let uri = location.uri.replacen("grpc+tcp://", "http://", 1);
        let mut server = connect(&uri.replacen("grpc://", "http://", 1)).await?;
        // The FE wants its token for a result it holds itself; a CN ignores it.
        if let Some(token) = token {
            server.set_token(token.clone());
        }
        let mut stream = server.do_get(ticket).await?;
        while let Some(batch) = stream.try_next().await? {
            rows += batch.num_rows();
            if let Some(out) = out.as_deref_mut() {
                out.write(&batch)?;
            }
        }
    }
    Ok(rows)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let mut sql = String::new();
    std::io::stdin().read_to_string(&mut sql)?;
    let statements: Vec<&str> = sql
        .split(';')
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
        .collect();

    let mut fe = connect(&format!("http://{}:{}", args.host, args.port)).await?;
    fe.handshake(&args.user, &args.password).await?;
    let token = fe.token().cloned();

    let mut out = arrow_csv::WriterBuilder::new()
        .with_delimiter(b'\t')
        .with_null("NULL".to_string())
        .build(std::io::stdout().lock());
    let started = Instant::now();
    let mut rows = 0;
    for (index, statement) in statements.iter().enumerate() {
        let last = index + 1 == statements.len();
        let info = fe
            .execute(statement.to_string(), None)
            .await
            .with_context(|| format!("statement {} failed", index + 1))?;
        let out = (last && args.rows == Rows::Text).then_some(&mut out);
        let read = read(token.as_ref(), info, out).await?;
        if last {
            rows = read;
        }
    }
    std::io::stdout().flush()?;
    eprintln!("rows={rows} seconds={:.3}", started.elapsed().as_secs_f64());
    Ok(())
}
