// New in taktlog. The sequence of the calls follows `run_do_get`, `get_flight_info`, and `do_action`
// in core/service_grpc_flight/src/lib.rs of influxdata/influxdb, tag v3.12.3 (MIT OR Apache-2.0).
//! FlightSQL commands as queries of the executor.
//!
//! The Flight service of upstream plans and runs its queries itself. Then the limits of a node
//! have no effect. Here, a command is a query as each other one.

use std::sync::Arc;

use arrow::array::{BinaryArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::memory::MemoryStream;
use flightsql::{BaseTableType, FlightSQLCommand, FlightSQLPlanner};
use influxdb3_internal_api::query_executor::{QueryExecutor, QueryExecutorError};
use iox_query_params::StatementParams;

use crate::QueryExecutorImpl;

/// What the client needs of a command.
#[derive(Debug, Clone, Copy)]
pub enum FlightCall {
    /// The rows (`DoGet`).
    Rows(BaseTableType),
    /// The schema of the rows (`GetFlightInfo`). The result has no rows.
    Schema,
    /// The answer of an action (`DoAction`): one row with one binary value.
    Action,
}

impl QueryExecutorImpl {
    /// Waits until the gate before a query opens. A call that reads only the catalog needs it.
    pub async fn wait_fresh(&self) -> Result<(), QueryExecutorError> {
        let Some(before_query) = &self.before_query else {
            return Ok(());
        };
        let fresh = before_query.call().await;
        fresh.map_err(|error| {
            QueryExecutorError::QueryPlanning(DataFusionError::External(Box::new(error)))
        })
    }

    pub async fn flight_sql(
        &self,
        db_name: &str,
        command: FlightSQLCommand,
        call: FlightCall,
    ) -> Result<SendableRecordBatchStream, QueryExecutorError> {
        let planning = |error: flightsql::Error| QueryExecutorError::QueryPlanning(error.into());
        let db = self.get_db_namespace(db_name, &None).await?;
        let ctx = db.new_query_context(None, None);
        let base_tables = match call {
            FlightCall::Rows(base_tables) => base_tables,
            FlightCall::Schema => {
                let schema = FlightSQLPlanner::get_schema(db_name, &command, &ctx).await;
                return Ok(one_batch(RecordBatch::new_empty(schema.map_err(planning)?)));
            }
            FlightCall::Action => {
                let answer = FlightSQLPlanner::do_action(db_name, db, command, &ctx).await;
                let answer = answer.map_err(planning)?;
                let fields = vec![Field::new("answer", DataType::Binary, false)];
                let column = Arc::new(BinaryArray::from_vec(vec![&answer]));
                let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), vec![column]);
                return Ok(one_batch(batch.expect("one column of this type")));
            }
        };
        let text = Box::new(command.to_string());
        let token = db.record_query(None, "flightsql", text, StatementParams::default(), None);
        let plan = async {
            let namespace = Arc::clone(&db);
            let planned = FlightSQLPlanner::do_get_logical_plan(
                db_name,
                namespace,
                command.clone(),
                &ctx,
                base_tables,
            );
            let logical = planned.await?;
            let physical =
                FlightSQLPlanner::do_get_physical_plan(db_name, command, &ctx, &logical).await?;
            Ok((logical, physical))
        };
        let (logical, physical) = match plan.await {
            Ok(plans) => plans,
            Err(error) => {
                token.fail();
                return Err(planning(error));
            }
        };
        let token = token.logically_planned(&ctx, &logical);
        let token = token.physically_planned(&ctx, Arc::clone(&physical));
        let token = token.execution_permit();
        match ctx.execute_stream(physical).await {
            Ok(rows) => {
                token.success();
                Ok(rows)
            }
            Err(error) => {
                token.fail();
                Err(QueryExecutorError::ExecuteStream(error))
            }
        }
    }
}

fn one_batch(batch: RecordBatch) -> SendableRecordBatchStream {
    let schema = batch.schema();
    Box::pin(MemoryStream::try_new(vec![batch], schema, None).expect("the schema of the batch"))
}
