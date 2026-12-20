use pipeline::{PipelineError, PipelineObserver, PipelineStage, QueryPipelineContext};
use types::QueryResult;

use crate::types::{ExecutionOutput, ExtractionOutput};

#[derive(Clone)]
pub struct ExtractionStage;

impl PipelineStage for ExtractionStage {
    type Input = ExecutionOutput;
    type Output = ExtractionOutput;

    async fn execute(
        &self,
        ctx: &mut QueryPipelineContext,
        obs: &mut dyn PipelineObserver,
    ) -> Result<Self::Output, PipelineError> {
        let input = ctx
            .phases
            .get::<ExecutionOutput>()
            .ok_or_else(|| PipelineError::Execution("ExecutionOutput not found in phases".into()))
            .inspect_err(|e| obs.record_error(e))?;
        let query_result = QueryResult::from_batches(&input.batches, &input.result_context)
            .map_err(|error| PipelineError::Authorization(error.to_string()))
            .inspect_err(|e| obs.record_error(e))?;
        Ok(ExtractionOutput { query_result })
    }
}
