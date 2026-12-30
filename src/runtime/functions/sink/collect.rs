use std::any::Any;
use std::fmt;
use std::sync::Arc;

use anyhow::Result;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use parking_lot::Mutex;

use crate::common::message::Message;
use crate::runtime::functions::function_trait::FunctionTrait;
use crate::runtime::functions::sink::sink_function::SinkFunctionTrait;


/// Intended for single-process tests (e.g. the sqllogictest runner): the handle is
/// cloned into the sink config and read back by the test after the pipeline finishes.
#[derive(Clone, Default)]
pub struct CollectSinkHandle {
    batches: Arc<Mutex<Vec<RecordBatch>>>,
}

impl CollectSinkHandle {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&self, batch: RecordBatch) {
        self.batches.lock().push(batch);
    }

    /// Snapshot of all batches collected so far.
    pub fn batches(&self) -> Vec<RecordBatch> {
        self.batches.lock().clone()
    }

    /// Take all batches collected so far, leaving the buffer empty.
    pub fn take(&self) -> Vec<RecordBatch> {
        std::mem::take(&mut *self.batches.lock())
    }
}

impl fmt::Debug for CollectSinkHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CollectSinkHandle")
            .field("num_batches", &self.batches.lock().len())
            .finish()
    }
}

/// Sink that appends every data batch to a shared [`CollectSinkHandle`].
#[derive(Debug)]
pub struct CollectSinkFunction {
    handle: CollectSinkHandle,
}

impl CollectSinkFunction {
    pub fn new(handle: CollectSinkHandle) -> Self {
        Self { handle }
    }
}

#[async_trait]
impl SinkFunctionTrait for CollectSinkFunction {
    async fn sink(&mut self, message: Message) -> Result<()> {
        if let Message::Regular(_) = &message {
            let batch = message.record_batch();
            if batch.num_rows() > 0 {
                self.handle.push(batch.clone());
            }
        }
        Ok(())
    }
}

#[async_trait]
impl FunctionTrait for CollectSinkFunction {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::WatermarkMessage;
    use crate::test_utils::common::create_test_string_batch;

    #[tokio::test]
    async fn collect_sink_keeps_data_batches_and_skips_watermarks() -> Result<()> {
        let handle = CollectSinkHandle::new();
        let mut sink = CollectSinkFunction::new(handle.clone());

        sink.sink(Message::new(
            None,
            create_test_string_batch(vec!["a".to_string(), "b".to_string()]),
            None,
            None,
        ))
        .await?;
        sink.sink(Message::Watermark(WatermarkMessage::new("src".to_string(), 1, None)))
            .await?;

        let batches = handle.take();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
        assert!(handle.batches().is_empty());
        Ok(())
    }
}
