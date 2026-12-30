use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::parser::Statement as DFStatement;
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
use sqllogictest::DBOutput;

use volga::api::{compile_logical_graph, ConnectorConfigs, ExecutionProfile, PipelineSpecBuilder};
use volga::common::{Message, WatermarkMessage, MAX_WATERMARK_VALUE};
use volga::runtime::functions::sink::CollectSinkHandle;
use volga::runtime::operators::sink::sink_operator::SinkConfig;
use volga::runtime::operators::source::source_operator::{SourceConfig, VectorSourceConfig};
use volga::test_utils::pipeline_exec;

use crate::conversion::{convert_batches, VolgaColumnType};

const SQL_DIALECT: &str = "generic";
const SOURCE_VERTEX_ID: &str = "source";
const NUM_THREADS_PER_TASK: usize = 4;

#[derive(Debug)]
pub struct VolgaSltError(String);

impl std::fmt::Display for VolgaSltError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for VolgaSltError {}

impl VolgaSltError {
    fn new(msg: impl Into<String>) -> Self {
        Self(msg.into())
    }
}

impl From<datafusion::error::DataFusionError> for VolgaSltError {
    fn from(e: datafusion::error::DataFusionError) -> Self {
        Self(format!("DataFusion error: {e}"))
    }
}

impl From<anyhow::Error> for VolgaSltError {
    fn from(e: anyhow::Error) -> Self {
        Self(format!("Volga error: {e:#}"))
    }
}

pub struct VolgaDb {
    /// Catalog for `CREATE TABLE` / `INSERT`; never used to answer queries.
    catalog: SessionContext,
    /// Relative `.slt` path, for error context.
    file_name: String,
}

impl VolgaDb {
    pub fn new(file_name: impl Into<String>) -> Self {
        // Volga sources / operators expect Utf8, not Utf8View.
        let config = SessionConfig::new()
            .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false);
        Self {
            catalog: SessionContext::new_with_config(config),
            file_name: file_name.into(),
        }
    }

    fn is_query(statement: &DFStatement) -> bool {
        matches!(statement, DFStatement::Statement(s) if matches!(**s, SqlStatement::Query(_)))
    }

    async fn run_catalog_statement(
        &self,
        sql: &str,
    ) -> Result<DBOutput<VolgaColumnType>, VolgaSltError> {
        let batches = self.catalog.sql(sql).await?.collect().await?;
        let count = batches
            .first()
            .filter(|b| b.num_rows() == 1 && b.num_columns() == 1)
            .and_then(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::UInt64Array>()
                    .map(|a| a.value(0))
            })
            .unwrap_or(0);
        Ok(DBOutput::StatementComplete(count))
    }

    async fn build_sources(
        &self,
        statement: &DFStatement,
    ) -> Result<ConnectorConfigs, VolgaSltError> {
        let state = self.catalog.state();
        let table_refs = state.resolve_table_references(statement)?;
        if table_refs.is_empty() {
            return Err(VolgaSltError::new(
                "Volga queries must read from at least one table",
            ));
        }

        let mut connector_configs = ConnectorConfigs::default();
        for table_ref in table_refs {
            let table_name = table_ref.table().to_string();
            if connector_configs.sources.contains_key(&table_name) {
                continue;
            }
            let df = self.catalog.table(table_ref.clone()).await?;
            let schema = Arc::new(df.schema().as_arrow().clone());
            let batches: Vec<RecordBatch> = df.collect().await?;

            let mut messages: Vec<Message> = batches
                .into_iter()
                .filter(|b| b.num_rows() > 0)
                .map(|b| Message::new(None, b, None, None))
                .collect();
            messages.push(Message::Watermark(WatermarkMessage::new(
                SOURCE_VERTEX_ID.to_string(),
                MAX_WATERMARK_VALUE,
                None,
            )));

            connector_configs.sources.insert(
                table_name,
                (
                    SourceConfig::VectorSourceConfig(VectorSourceConfig::new(messages)),
                    schema,
                ),
            );
        }
        Ok(connector_configs)
    }

    async fn run_volga_query(
        &self,
        sql: &str,
        statement: &DFStatement,
    ) -> Result<DBOutput<VolgaColumnType>, VolgaSltError> {
        let mut connector_configs = self.build_sources(statement).await?;
        let collect = CollectSinkHandle::new();
        connector_configs.sink = Some(SinkConfig::CollectSinkConfig(collect.clone()));

        let spec = PipelineSpecBuilder::new()
            .with_parallelism(1)
            .sql(sql)
            .with_execution_profile(ExecutionProfile::SingleWorker {
                num_threads_per_task: NUM_THREADS_PER_TASK,
            })
            .build();

        // unsupported SQL
        let logical_graph =
            catch_unwind(AssertUnwindSafe(|| compile_logical_graph(&spec, Some(&connector_configs))))
                .map_err(|p| VolgaSltError::new(format!("Volga planning error: {}", panic_message(&p))))?;

        pipeline_exec::execute(spec, logical_graph).await?;

        let batches = collect.take();
        let (types, rows) = convert_batches(&batches)?;
        Ok(DBOutput::Rows { types, rows })
    }
}

fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else {
        "unknown panic".to_string()
    }
}

#[async_trait]
impl sqllogictest::AsyncDB for VolgaDb {
    type Error = VolgaSltError;
    type ColumnType = VolgaColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>, Self::Error> {
        if std::env::var_os("VOLGA_SLT_DEBUG").is_some() {
            eprintln!("[{}] {sql}", self.file_name);
        }
        let statement = self.catalog.state().sql_to_statement(sql, SQL_DIALECT)?;
        if Self::is_query(&statement) {
            self.run_volga_query(sql, &statement).await
        } else {
            self.run_catalog_statement(sql).await
        }
    }

    async fn shutdown(&mut self) {}

    fn engine_name(&self) -> &str {
        "volga"
    }

    async fn sleep(dur: std::time::Duration) {
        tokio::time::sleep(dur).await;
    }
}
