//! The CN's Arrow Flight server: a client reads a query's result here as Arrow record batches.
//!
//! On its Arrow Flight SQL port the FE plans a query's result sink as `ARROW_FLIGHT_PROTOCAL` and
//! sends no rows itself. It gives the client this CN's `arrow_flight_port` and a ticket
//! `<query id>:<result fragment instance id>`, each id as `hi-lo` in hex, and the client reads the
//! result with DoGet. The port takes no credentials, like a StarRocks BE's: the query id in the
//! ticket, which only the FE and its client know, stands for them.

use std::{future::Future, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::Context;
use arrow_flight::{
    Ticket,
    encode::FlightDataEncoderBuilder,
    flight_service_server::{FlightService, FlightServiceServer},
    sql::{SqlInfo, TicketStatementQuery, server::FlightSqlService},
};
use futures::{StreamExt, TryStreamExt};
use tonic::{Request, Response, Status};

use crate::result_store::{FragmentInstanceId, ResultStore};

/// Serves the Arrow results of `results` at `listen` until `shutdown` resolves. A stream waits up
/// to `wait` for a fragment that still runs.
pub(crate) async fn serve(
    results: Arc<ResultStore>,
    wait: Duration,
    listen: SocketAddr,
    shutdown: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    tonic::transport::Server::builder()
        .add_service(FlightServiceServer::new(ResultFlight { results, wait }))
        .serve_with_shutdown(listen, shutdown)
        .await
        .with_context(|| format!("the Arrow Flight server at {listen} failed"))
}

struct ResultFlight {
    results: Arc<ResultStore>,
    wait: Duration,
}

/// Ends the result's slot when the client's stream goes away, read to its end or not: the FE's
/// `fetch_data` poll waits for that to report the end of the query.
struct Delivery {
    results: Arc<ResultStore>,
    id: FragmentInstanceId,
}

impl Drop for Delivery {
    fn drop(&mut self) {
        self.results.finish_arrow(self.id);
    }
}

#[tonic::async_trait]
impl FlightSqlService for ResultFlight {
    type FlightService = Self;

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let (query, id) = ticket_ids(&ticket.statement_handle)
            .ok_or_else(|| Status::invalid_argument("the ticket is not <query id>:<result id>"))?;
        let (results, wait) = (self.results.clone(), self.wait);
        // The wait for a running fragment blocks, so it is off the runtime.
        let result = tokio::task::spawn_blocking(move || results.take_arrow(id, query, wait))
            .await
            .map_err(|err| Status::internal(format!("the wait for the result failed: {err}")))?
            .map_err(Status::failed_precondition)?;
        let delivery = Delivery {
            results: self.results.clone(),
            id,
        };
        let batches = futures::stream::iter(result.batches.into_iter().map(Ok));
        let stream = FlightDataEncoderBuilder::new()
            .with_schema(result.schema)
            .build(batches)
            .map_err(Status::from)
            .inspect(move |_| {
                // Owned by the stream, so it is dropped with it.
                let _ = &delivery;
            });
        Ok(Response::new(stream.boxed()))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

/// The query and the result fragment instance of a ticket.
fn ticket_ids(handle: &[u8]) -> Option<(FragmentInstanceId, FragmentInstanceId)> {
    let (query, instance) = std::str::from_utf8(handle).ok()?.split_once(':')?;
    Some((unique_id(query)?, unique_id(instance)?))
}

/// An id the FE wrote as `hi-lo`, each half in hex as an unsigned 64-bit number.
fn unique_id(text: &str) -> Option<FragmentInstanceId> {
    let (hi, lo) = text.split_once('-')?;
    let half = |hex| u64::from_str_radix(hex, 16).ok();
    Some(FragmentInstanceId::from_halves(
        half(hi)? as i64,
        half(lo)? as i64,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::result_store::ArrowResult;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use arrow_flight::{decode::FlightRecordBatchStream, error::FlightError};
    use arrow_schema::{DataType, Field, Schema};

    fn ticket(handle: &str) -> TicketStatementQuery {
        TicketStatementQuery {
            statement_handle: handle.as_bytes().to_vec().into(),
        }
    }

    #[test]
    fn reads_the_ids_of_a_ticket_as_unsigned_hex_halves() {
        let (query, instance) = ticket_ids(b"1a-ffffffffffffffff:1a-2b").unwrap();
        assert_eq!(query, FragmentInstanceId::from_halves(0x1a, -1));
        assert_eq!(instance, FragmentInstanceId::from_halves(0x1a, 0x2b));
        assert!(ticket_ids(b"1a-2b").is_none());
        assert!(ticket_ids(b"1a:2b").is_none());
    }

    #[tokio::test]
    async fn a_stream_delivers_the_result_once_and_ends_its_slot() {
        let results = Arc::new(ResultStore::default());
        let (query, id) = (
            FragmentInstanceId::from_halves(1, 2),
            FragmentInstanceId::from_halves(1, 3),
        );
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let column: ArrayRef = Arc::new(Int64Array::from(vec![7, 8, 9]));
        let batch = RecordBatch::try_new(schema, vec![column]).unwrap();
        let result = ArrowResult::named(&["total".to_string()], vec![batch]).unwrap();
        results.insert_arrow(id, query, result);
        let service = ResultFlight {
            results: results.clone(),
            wait: Duration::ZERO,
        };

        // A ticket of another query does not open the result.
        let other = service
            .do_get_statement(ticket("9-9:1-3"), Request::new(Ticket::new("")))
            .await;
        assert!(other.is_err());

        let stream = service
            .do_get_statement(ticket("1-2:1-3"), Request::new(Ticket::new("")))
            .await
            .unwrap()
            .into_inner();
        let read: Vec<RecordBatch> =
            FlightRecordBatchStream::new_from_flight_data(stream.map_err(FlightError::from))
                .try_collect()
                .await
                .unwrap();
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].schema().field(0).name(), "total");
        assert_eq!(read[0].num_rows(), 3);

        // The stream is gone: the FE's poll reads the end, and a second stream finds nothing.
        assert!(results.take_next(id, Duration::ZERO).unwrap().eos);
        let again = service
            .do_get_statement(ticket("1-2:1-3"), Request::new(Ticket::new("")))
            .await;
        assert!(again.is_err());
    }
}
