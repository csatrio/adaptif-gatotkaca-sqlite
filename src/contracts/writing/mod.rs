//! The way of a write: what `src/writing/` implements.

mod caller;
mod handle;
mod message;
mod queue;
mod reply;

pub use caller::{GkCaller, GkCallerId};
pub(crate) use handle::GkWriterShared;
pub use handle::{GkSqliteWriterHandle, GkWriterControl, GkWriterHandle};
pub use message::{
    CTL_CHECKPOINT, CTL_COMMIT, CTL_SET_AUTOBATCH, CTL_SET_AUTOCOMMIT, CTL_SET_BATCH, CTL_SHUTDOWN,
    GkInternalMsg, GkSavepointAction, GkSqliteMsg, GkSqliteReadCommand, GkSqliteWriteCommand,
    GkTransactionBody, GkWriterBody,
};
pub(crate) use message::{GkBeginTicket, GkCounterReply};
pub use queue::{
    DEFAULT_WRITER_QUEUE_CAPACITY, GkQueueConfiguration, GkQueueError, GkQueueReceiver,
    GkQueueSender, GkWriterQueueConfig, GkWriterRx, GkWriterTx, TREIBER_MAX_SLAB_NODES,
};
pub(crate) use reply::GkNoUnwind;
pub use reply::{GkReplyError, GkReplyReceive, GkReplyReceiver, GkReplySend, GkReplySender};
