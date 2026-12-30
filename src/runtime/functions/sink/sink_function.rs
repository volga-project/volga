use crate::common::message::Message;
use crate::runtime::functions::function_trait::FunctionTrait;
use crate::runtime::functions::sink::collect::CollectSinkFunction;
use crate::runtime::functions::sink::count::CountSinkFunction;
use crate::runtime::functions::sink::in_memory_storage_sink::InMemoryStorageSinkFunction;
use crate::runtime::functions::sink::parquet::ParquetSinkFunction;
use crate::runtime::functions::sink::request_sink::RequestSinkFunction;
use crate::runtime::operators::sink::sink_operator::SinkConfig;
use crate::runtime::runtime_context::RuntimeContext;
use anyhow::Result;
use async_trait::async_trait;
use std::any::Any;
use std::fmt;

#[async_trait]
pub trait SinkFunctionTrait: Send + Sync + fmt::Debug {
    async fn sink(&mut self, message: Message) -> Result<()>;

    /// Make buffered writes durable before a checkpoint barrier is considered aligned.
    async fn flush(&mut self) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
pub enum SinkFunction {
    InMemoryStorageGrpc(InMemoryStorageSinkFunction),
    Request(RequestSinkFunction),
    Parquet(ParquetSinkFunction),
    Count(CountSinkFunction),
    Collect(CollectSinkFunction),
}

impl fmt::Display for SinkFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SinkFunction::InMemoryStorageGrpc(_) => write!(f, "InMemoryStorageGrpc"),
            SinkFunction::Request(_) => write!(f, "Request"),
            SinkFunction::Parquet(_) => write!(f, "Parquet"),
            SinkFunction::Count(_) => write!(f, "Count"),
            SinkFunction::Collect(_) => write!(f, "Collect"),
        }
    }
}

#[async_trait]
impl SinkFunctionTrait for SinkFunction {
    async fn sink(&mut self, message: Message) -> Result<()> {
        match self {
            SinkFunction::InMemoryStorageGrpc(f) => f.sink(message).await,
            SinkFunction::Request(f) => f.sink(message).await,
            SinkFunction::Parquet(f) => f.sink(message).await,
            SinkFunction::Count(f) => f.sink(message).await,
            SinkFunction::Collect(f) => f.sink(message).await,
        }
    }

    async fn flush(&mut self) -> Result<()> {
        match self {
            SinkFunction::InMemoryStorageGrpc(f) => f.flush().await,
            SinkFunction::Request(f) => f.flush().await,
            SinkFunction::Parquet(f) => f.flush().await,
            SinkFunction::Count(f) => f.flush().await,
            SinkFunction::Collect(f) => f.flush().await,
        }
    }
}

#[async_trait]
impl FunctionTrait for SinkFunction {
    async fn open(&mut self, context: &RuntimeContext) -> Result<()> {
        match self {
            SinkFunction::InMemoryStorageGrpc(f) => f.open(context).await,
            SinkFunction::Request(f) => f.open(context).await,
            SinkFunction::Parquet(f) => f.open(context).await,
            SinkFunction::Count(f) => f.open(context).await,
            SinkFunction::Collect(f) => f.open(context).await,
        }
    }

    async fn close(&mut self) -> Result<()> {
        match self {
            SinkFunction::InMemoryStorageGrpc(f) => f.close().await,
            SinkFunction::Request(f) => f.close().await,
            SinkFunction::Parquet(f) => f.close().await,
            SinkFunction::Count(f) => f.close().await,
            SinkFunction::Collect(f) => f.close().await,
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

pub fn create_sink_function(config: SinkConfig) -> SinkFunction {
    match config {
        SinkConfig::InMemoryStorageGrpcSinkConfig {
            server_addr,
            upsert_key_columns,
        } => SinkFunction::InMemoryStorageGrpc(InMemoryStorageSinkFunction::new(
            server_addr,
            upsert_key_columns,
        )),
        SinkConfig::RequestSinkConfig => SinkFunction::Request(RequestSinkFunction::new()),
        SinkConfig::ParquetSinkConfig(config) => {
            SinkFunction::Parquet(ParquetSinkFunction::new(config))
        }
        SinkConfig::CountSinkConfig => SinkFunction::Count(CountSinkFunction::new()),
        SinkConfig::CollectSinkConfig(handle) => {
            SinkFunction::Collect(CollectSinkFunction::new(handle))
        }
    }
}
