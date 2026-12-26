//! The WAL that the `WriteBuffer` trait of upstream asks for. taktlog has no such WAL: the Raft
//! log has this function. This WAL accepts no write and has no file.

use std::sync::Arc;

use async_trait::async_trait;
use influxdb3_wal::{
    Error, SnapshotDetails, SnapshotSequenceNumber, Wal, WalFileNotifier, WalFileSequenceNumber,
    WalOp,
};
use tokio::sync::{OwnedSemaphorePermit, oneshot};

#[derive(Debug, Default)]
pub struct NoWal;

fn no_writer() -> Error {
    Error::WriteError("this node has no writer".into())
}

#[async_trait]
impl Wal for NoWal {
    async fn write_ops_unconfirmed(&self, _ops: Vec<WalOp>) -> Result<(), Error> {
        Err(no_writer())
    }

    async fn write_ops(&self, _ops: Vec<WalOp>) -> Result<(), Error> {
        Err(no_writer())
    }

    async fn flush_buffer(
        &self,
    ) -> Option<(
        oneshot::Receiver<SnapshotDetails>,
        SnapshotDetails,
        OwnedSemaphorePermit,
    )> {
        None
    }

    async fn force_flush_buffer(
        &self,
    ) -> Option<(
        oneshot::Receiver<SnapshotDetails>,
        SnapshotDetails,
        OwnedSemaphorePermit,
    )> {
        None
    }

    async fn cleanup_snapshot(
        &self,
        _snapshot_details: SnapshotDetails,
        _snapshot_permit: OwnedSemaphorePermit,
    ) {
    }

    async fn last_wal_sequence_number(&self) -> WalFileSequenceNumber {
        WalFileSequenceNumber::new(0)
    }

    async fn last_snapshot_sequence_number(&self) -> SnapshotSequenceNumber {
        SnapshotSequenceNumber::new(0)
    }

    async fn shutdown(&self) {}

    fn add_file_notifier(&self, _notifier: Arc<dyn WalFileNotifier>) {}
}
