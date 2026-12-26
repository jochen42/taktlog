//! An operator that calculates each partition in its own task, ahead of its reader.
//!
//! A small buffer holds the batches. When it is full, the task waits. Thus a small result is ready
//! before the reader asks for it, and a large one uses no more memory than the buffer.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::StreamExt;
use parking_lot::Mutex;
use tokio::sync::Semaphore;

/// The bytes that one partition keeps for its reader.
const BUFFER: usize = 4 << 20;
/// The number of batches has a limit too: many batches have only one row.
const BATCHES: usize = 4096;

#[derive(Debug)]
pub struct AheadExec {
    input: Arc<dyn ExecutionPlan>,
}

impl AheadExec {
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        Self { input }
    }
}

impl DisplayAs for AheadExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AheadExec")
    }
}

fn size(batch: &RecordBatch) -> usize {
    // A batch can be larger than the buffer. Then it is alone in it.
    batch.get_array_memory_size().min(BUFFER)
}

impl ExecutionPlan for AheadExec {
    fn name(&self) -> &str {
        "AheadExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &PlanProperties {
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(children.swap_remove(0))))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let reservation = MemoryConsumer::new(format!("AheadExec[{partition}]"));
        // The other operators see the memory of the buffer.
        let used = Arc::new(Mutex::new(reservation.register(context.memory_pool())));
        let mut input = self.input.execute(partition, context)?;
        let schema = self.schema();
        let free = Arc::new(Semaphore::new(BUFFER));

        // The end of the reader stops the task.
        let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&schema), BATCHES);
        let (sender, space, more) = (builder.tx(), Arc::clone(&free), Arc::clone(&used));
        builder.spawn(async move {
            while let Some(batch) = input.next().await {
                if let Ok(batch) = &batch {
                    let space = space.acquire_many(size(batch) as u32).await;
                    space
                        .map_err(|error| DataFusionError::External(error.into()))?
                        .forget();
                    more.lock().grow(size(batch));
                }
                let failed = batch.is_err();
                if sender.send(batch).await.is_err() || failed {
                    break;
                }
            }
            Ok(())
        });
        let batches = builder.build().inspect(move |batch| {
            if let Ok(batch) = batch {
                used.lock().shrink(size(batch));
                free.add_permits(size(batch));
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow::array::{AsArray, Int64Array};
    use arrow::datatypes::Int64Type;
    use datafusion::catalog::memory::MemorySourceConfig;
    use datafusion::prelude::SessionContext;

    use super::*;

    #[tokio::test]
    async fn the_buffer_has_a_limit_and_keeps_the_order() {
        // 40 batches of 800 kB, thus eight times the buffer.
        let batch = |i: i64| {
            let values = Int64Array::from_iter_values(i * 100_000..(i + 1) * 100_000);
            RecordBatch::try_from_iter([("a", Arc::new(values) as _)]).unwrap()
        };
        let batches: Vec<_> = (0..40).map(batch).collect();
        let schema = batches[0].schema();
        let input = MemorySourceConfig::try_new_exec(&[batches], schema, None).unwrap();
        let context = SessionContext::new().task_ctx();
        let pool = Arc::clone(context.memory_pool());
        let mut stream = AheadExec::new(input).execute(0, context).unwrap();

        // Nobody reads, and the task fills the buffer.
        while pool.reserved() < BUFFER / 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(pool.reserved() <= BUFFER, "{}", pool.reserved());

        let mut next = 0;
        while let Some(batch) = stream.next().await {
            for value in batch
                .unwrap()
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
            {
                assert_eq!(*value, next);
                next += 1;
            }
            assert!(pool.reserved() <= BUFFER);
        }
        assert_eq!(next, 4_000_000);
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }
}
