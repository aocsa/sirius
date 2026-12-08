//! Runs SQL statements on a StarRocks FE over Arrow Flight SQL, as the integration scripts run
//! them with the `mysql` client: `;`-separated statements on standard input in one session. The
//! rows of the last statement go to standard output as tab-separated text, to a Parquet file
//! (`--parquet <path>`, which a large result is compared from far faster than from text), or are
//! only counted (`--rows count`). A line `rows=<n> seconds=<s>` goes to standard error.
//!
//! The FE answers a query with a ticket and the address of the CN that holds the result, so the
//! rows are read from that CN's Arrow Flight server and not through the FE.

use std::{
    fs::File,
    io::{BufWriter, Read, StdoutLock, Write},
    path::PathBuf,
    time::Instant,
};

use anyhow::{Context, Result, anyhow};
use arrow_array::RecordBatch;
use arrow_flight::{
    FlightInfo, flight_service_client::FlightServiceClient, sql::client::FlightSqlServiceClient,
};
use clap::{Parser, ValueEnum};
use futures::TryStreamExt;
use parquet::arrow::ArrowWriter;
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
    /// Writes the rows of the last statement to this Parquet file instead.
    #[arg(long)]
    parquet: Option<PathBuf>,
}

#[derive(Clone, Copy, ValueEnum)]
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

/// Where the rows of the last statement go.
enum Sink {
    Text(arrow_csv::Writer<BufWriter<StdoutLock<'static>>>),
    /// The file is made at the first batch, whose schema it takes.
    Parquet(PathBuf, Option<ArrowWriter<File>>),
    Count,
}

impl Sink {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        match self {
            Self::Text(out) => out.write(batch)?,
            Self::Parquet(path, writer) => {
                if writer.is_none() {
                    let file = File::create(&*path)
                        .with_context(|| format!("cannot write {}", path.display()))?;
                    *writer = Some(ArrowWriter::try_new(file, batch.schema(), None)?);
                }
                writer.as_mut().expect("made above").write(batch)?;
            }
            Self::Count => {}
        }
        Ok(())
    }

    fn finish(self) -> Result<()> {
        match self {
            Self::Text(out) => out.into_inner().flush()?,
            Self::Parquet(_, Some(writer)) => {
                writer.close()?;
            }
            Self::Parquet(_, None) | Self::Count => {}
        }
        Ok(())
    }
}

/// Reads every stream of `info` from where the FE says it is, and writes its rows to `out` when
/// there is one. Returns the number of rows.
async fn read(
    token: Option<&String>,
    info: FlightInfo,
    mut out: Option<&mut Sink>,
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

    let mut out = match (args.parquet, args.rows) {
        (Some(path), _) => Sink::Parquet(path, None),
        (None, Rows::Count) => Sink::Count,
        (None, Rows::Text) => Sink::Text(
            arrow_csv::WriterBuilder::new()
                .with_delimiter(b'\t')
                .with_null("NULL".to_string())
                .build(BufWriter::with_capacity(1 << 20, std::io::stdout().lock())),
        ),
    };
    let started = Instant::now();
    let mut rows = 0;
    for (index, statement) in statements.iter().enumerate() {
        let last = index + 1 == statements.len();
        let info = fe
            .execute(statement.to_string(), None)
            .await
            .with_context(|| format!("statement {} failed", index + 1))?;
        let read = read(token.as_ref(), info, last.then_some(&mut out)).await?;
        if last {
            rows = read;
        }
    }
    out.finish()?;
    eprintln!("rows={rows} seconds={:.3}", started.elapsed().as_secs_f64());
    Ok(())
}
