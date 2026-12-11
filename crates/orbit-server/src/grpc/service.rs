use std::collections::BTreeSet;
use std::pin::Pin;
use std::slice;
use std::sync::Arc;
use std::time::Duration;

use clickhouse_client::ArrowClickHouseClient;
use ontology::Ontology;
use ontology::introspection::SchemaResponse;
use orbit_log_fields::{info, warn};
use orbit_server_config::{AnalyticsConfig, GrpcConfig};
use orbit_utils::traversal_path::TraversalPath;
use query_engine::compiler::Frontend;
use query_engine::pipeline::PipelineError;
use query_engine::shared::content::ColumnResolverRegistry;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::Instrument;

use super::auth::extract_request_context;
use crate::active_schema::ActiveSchema;
use crate::analytics::AnalyticsTracker;
use crate::auth::{Claims, JwtValidator, SourceType, build_security_context};
use crate::cluster_health::ClusterHealthChecker;
use crate::graph_status::GraphStatusService;
use crate::indexing_status::{IndexingStatusService, build_indexing_status_response};
use crate::item_counts::{ItemCountService, build_item_counts_response};
use crate::pipeline::{
    QueryPipelineService, QueryServiceOutput, RawQuery, ResultChunking, receive_query_request,
    result_messages, send_invalid_request_error, send_query_error,
};
use crate::proto::{
    ExecuteQueryMessage, ExecuteQueryResult, FormatName as ProtoFormatName,
    GetClusterHealthRequest, GetClusterHealthResponse, GetGraphSchemaRequest,
    GetGraphSchemaResponse, GetGraphStatusRequest, GetGraphStatusResponse,
    GetIndexingStatusRequest, GetIndexingStatusResponse, GetItemCountsRequest,
    GetItemCountsResponse, GetQueryDslRequest, GetQueryDslResponse, GetResponseFormatRequest,
    GetResponseFormatResponse, GetSkillRequest, GetSkillResponse, InvokeAgentCommandRequest,
    InvokeAgentCommandResponse, ListAgentCommandsRequest, ListAgentCommandsResponse,
    ListNamedQueriesRequest, ListNamedQueriesResponse, ListSkillsRequest, ListSkillsResponse,
    ListToolsRequest, ListToolsResponse, NamedQueryDefinition, QueryLanguage, QueryMetadata,
    QueryType, ResponseFormat, ResponseFormatSchema, SchemaDomain, SchemaEdge, SchemaEdgeVariant,
    SchemaNode, SchemaNodeStyle, SchemaProperty, SkillFile as ProtoSkillFile, SkillSummary,
    StructuredSchema, ToolDefinition as ProtoToolDefinition, get_graph_schema_response,
    get_query_dsl_response, get_response_format_response, invoke_agent_command_response,
};
use crate::skills::{get_skill, list_skills};
use crate::tools::{AgentCommand, CommandRegistry, ExecutorError, ToolRegistry, ToolService};
use orbit_billing::{BillingTracker, QuotaCheckInputs, QuotaService};
use query_engine::formatters::{
    FormatName, GqlFormatter, GraphFormatter, ResultFormatter, ToonFormatter,
};

fn query_frontend(language: i32) -> Result<Frontend, String> {
    match QueryLanguage::try_from(language) {
        Ok(QueryLanguage::Json) => Ok(Frontend::JsonDsl),
        Ok(QueryLanguage::Gql) => Ok(Frontend::Gql),
        Err(_) => Err(format!("Unknown language: {language}")),
    }
}

fn resolve_raw_query(
    query_type: i32,
    query: String,
    language: i32,
    named_queries: &named_queries::NamedQueries,
    values: &named_queries::BindingValues,
) -> Result<RawQuery, String> {
    let query_type =
        QueryType::try_from(query_type).map_err(|_| format!("Unknown query_type: {query_type}"))?;
    let frontend = query_frontend(language)?;
    let rendered = match query_type {
        QueryType::Json => named_queries::RenderedQuery {
            text: query,
            settings: Vec::new(),
        },
        QueryType::Named => named_queries
            .render_request_language(&query, named_language(frontend), values)
            .map_err(|e| e.to_string())?,
    };
    Ok(RawQuery {
        text: rendered.text,
        frontend,
        settings: rendered.settings,
    })
}

fn named_language(frontend: Frontend) -> named_queries::Language {
    match frontend {
        Frontend::JsonDsl => named_queries::Language::Json,
        Frontend::Gql => named_queries::Language::Gql,
    }
}

fn schema_query_result(
    response: &SchemaResponse,
    text_format: bool,
) -> Result<ExecuteQueryResult, PipelineError> {
    use crate::proto::execute_query_result::Content;

    let content = if text_format {
        ToolService::encode_schema_toon(response)
            .map(Content::FormattedText)
            .map_err(|error| PipelineError::custom(error.to_string()))?
    } else {
        serde_json::to_string(response)
            .map(Content::ResultJson)
            .map_err(|error| PipelineError::custom(error.to_string()))?
    };
    Ok(ExecuteQueryResult {
        content: Some(content),
        metadata: None,
    })
}

fn proto_format_name(name: FormatName) -> ProtoFormatName {
    match name {
        FormatName::Raw => ProtoFormatName::Raw,
        FormatName::Toon => ProtoFormatName::Toon,
        FormatName::Gql => ProtoFormatName::Gql,
    }
}

fn query_formatter(format: i32) -> Result<&'static dyn ResultFormatter, Status> {
    match ResponseFormat::try_from(format) {
        Ok(ResponseFormat::Llm) => Ok(&ToonFormatter),
        Ok(ResponseFormat::Gql) => Ok(&GqlFormatter),
        Ok(ResponseFormat::Raw) => Ok(&GraphFormatter),
        Err(_) => Err(Status::invalid_argument(format!(
            "Unknown response format: {format}"
        ))),
    }
}

fn query_result_content(
    formatted: serde_json::Value,
) -> crate::proto::execute_query_result::Content {
    use crate::proto::execute_query_result::Content;
    match formatted {
        serde_json::Value::String(text) => Content::FormattedText(text),
        json => Content::ResultJson(json.to_string()),
    }
}

fn proto_tool_definition(t: crate::tools::ToolDefinition) -> ProtoToolDefinition {
    ProtoToolDefinition {
        name: t.name,
        description: t.description,
        parameters_json_schema: t.parameters.to_string(),
    }
}

fn command_error_to_status(error: ExecutorError) -> Status {
    match error {
        ExecutorError::NotFound(_) => Status::not_found(error.to_string()),
        ExecutorError::InvalidArguments(_) => Status::invalid_argument(error.to_string()),
        ExecutorError::InterceptedCommand(_) => Status::failed_precondition(error.to_string()),
    }
}

pub struct OrbitServiceImpl {
    validator: Arc<JwtValidator>,
    active_schema: Arc<ActiveSchema>,
    tool_service: ToolService,
    pipeline: QueryPipelineService,
    cluster_health: Arc<ClusterHealthChecker>,
    graph_status: GraphStatusService,
    indexing_status: IndexingStatusService,
    item_counts: ItemCountService,
    quota: Arc<QuotaService>,
    result_chunking: ResultChunking,
    deployment_kind: orbit_server_config::DeploymentKind,
}

impl OrbitServiceImpl {
    pub fn new(
        validator: Arc<JwtValidator>,
        active_schema: Arc<ActiveSchema>,
        client: ArrowClickHouseClient,
        cluster_health: Arc<ClusterHealthChecker>,
        grpc: &GrpcConfig,
        analytics_config: Arc<AnalyticsConfig>,
    ) -> Self {
        let deployment_kind = analytics_config.deployment.kind;
        let client = Arc::new(client);
        let tool_service = ToolService::default();
        let pipeline = QueryPipelineService::new(
            Arc::clone(&client),
            analytics_config,
            Duration::from_secs(grpc.stream_timeout_secs),
        );
        let graph_status = GraphStatusService::new(Arc::clone(&client));
        let indexing_status = IndexingStatusService::new(Arc::clone(&client));
        let item_counts = ItemCountService::new(client);
        Self {
            validator,
            active_schema,
            tool_service,
            pipeline,
            cluster_health,
            graph_status,
            indexing_status,
            item_counts,
            quota: Arc::new(QuotaService::disabled()),
            result_chunking: ResultChunking::from(grpc),
            deployment_kind,
        }
    }

    fn normalize_claims(&self, claims: &mut Claims, schema: &crate::active_schema::SchemaSnapshot) {
        claims.internal_access = claims.internal_access
            && self.deployment_kind != orbit_server_config::DeploymentKind::Com
            && schema.path_visibility_dict_available;
    }

    pub fn with_quota(mut self, quota: Arc<QuotaService>) -> Self {
        self.quota = quota;
        self
    }

    pub fn with_resolver_registry(mut self, registry: Arc<ColumnResolverRegistry>) -> Self {
        self.pipeline = self.pipeline.with_resolver_registry(registry);
        self
    }

    pub fn with_billing(mut self, tracker: Arc<dyn BillingTracker>) -> Self {
        self.pipeline = self.pipeline.with_billing(tracker);
        self
    }

    pub fn with_analytics(mut self, tracker: Arc<dyn AnalyticsTracker>) -> Self {
        self.pipeline = self.pipeline.with_analytics(tracker);
        self
    }
}

type ExecuteQueryStream =
    Pin<Box<dyn futures::Stream<Item = Result<ExecuteQueryMessage, Status>> + Send>>;

#[tonic::async_trait]
impl crate::proto::orbit_service_server::OrbitService for OrbitServiceImpl {
    async fn list_tools(
        &self,
        request: Request<ListToolsRequest>,
    ) -> Result<Response<ListToolsResponse>, Status> {
        let ctx = extract_request_context(&request, &self.validator)?;

        info!("Listing tools for user");

        let frontend =
            query_frontend(request.get_ref().language).map_err(Status::invalid_argument)?;
        let inline_catalog = ctx.claims.source_type == SourceType::Dws;
        let schema = inline_catalog
            .then(|| {
                self.active_schema
                    .snapshot()
                    .inspect_err(|error| {
                        warn!(
                            safe(ERROR_TYPE) = "schema_unavailable",
                            expanded(ERROR_MESSAGE) = %error.message(),
                            "Inlining the command catalog without relationship patterns"
                        );
                    })
                    .ok()
            })
            .flatten();
        let tools = ToolRegistry::tools_with_catalog(
            frontend,
            inline_catalog,
            schema
                .as_ref()
                .map(|schema| schema.relationship_patterns.as_str()),
        )
        .into_iter()
        .map(proto_tool_definition)
        .collect();

        Ok(Response::new(ListToolsResponse { tools }))
    }

    async fn list_agent_commands(
        &self,
        request: Request<ListAgentCommandsRequest>,
    ) -> Result<Response<ListAgentCommandsResponse>, Status> {
        extract_request_context(&request, &self.validator)?;

        let req = request.get_ref();
        let requested = &req.command_names;
        info!(
            safe(COUNT) = requested.len(),
            safe(RESPONSE_FORMAT) = req.format,
            "Listing requested agent commands for user"
        );

        let all_commands = CommandRegistry::agent_commands_for(
            query_frontend(req.language).map_err(Status::invalid_argument)?,
        );
        let commands: Vec<_> = if requested.is_empty() {
            all_commands
        } else {
            let known: BTreeSet<&str> = all_commands
                .iter()
                .map(|command| command.name.as_str())
                .collect();
            let unknown: Vec<&str> = requested
                .iter()
                .map(String::as_str)
                .filter(|name| !known.contains(name))
                .collect();
            if !unknown.is_empty() {
                return Err(Status::not_found(format!(
                    "Unknown command(s): {}",
                    unknown.join(", ")
                )));
            }

            all_commands
                .into_iter()
                .filter(|command| requested.contains(&command.name))
                .collect()
        };

        let formatted_text = if req.format == ResponseFormat::Llm as i32 {
            ToolService::build_command_catalog_toon(&commands)
                .map_err(|e| Status::internal(e.to_string()))?
        } else {
            String::new()
        };

        let commands = commands.into_iter().map(proto_tool_definition).collect();

        Ok(Response::new(ListAgentCommandsResponse {
            commands,
            formatted_text,
        }))
    }

    async fn invoke_agent_command(
        &self,
        request: Request<InvokeAgentCommandRequest>,
    ) -> Result<Response<InvokeAgentCommandResponse>, Status> {
        extract_request_context(&request, &self.validator)?;

        let req = request.get_ref();
        let frontend = query_frontend(req.language).map_err(Status::invalid_argument)?;
        if req.command_name.trim().is_empty() {
            return Err(Status::invalid_argument("command_name is required"));
        }

        let parameters_json = if req.parameters_json.trim().is_empty() {
            "{}"
        } else {
            req.parameters_json.as_str()
        };

        info!(
            expanded(REQUESTED_NAME) = %req.command_name,
            "Invoking agent command for user"
        );

        let command = self
            .tool_service
            .parse_command(&req.command_name, parameters_json)
            .map_err(command_error_to_status)?;

        let result = match command {
            AgentCommand::GraphSchema {
                expand_nodes,
                format,
            } => {
                let schema = self.active_schema.snapshot()?;
                ToolService::render_graph_schema(&schema.ontology, &expand_nodes, format)
            }
            AgentCommand::QueryLanguage { .. } if frontend == Frontend::Gql => {
                Err(ExecutorError::NotFound(
                    "get_query_dsl is unavailable with GQL; run CALL db.schema()".into(),
                ))
            }
            AgentCommand::QueryLanguage { format } => ToolService::render_query_language(format),
            AgentCommand::ResponseFormat { format } => ToolService::render_response_format(format),
        }
        .map_err(command_error_to_status)?;

        let content = match result {
            serde_json::Value::String(text) => {
                Some(invoke_agent_command_response::Content::FormattedText(text))
            }
            value => {
                let json = serde_json::to_string(&value).map_err(|e| {
                    Status::internal(format!("Failed to encode command result: {e}"))
                })?;
                Some(invoke_agent_command_response::Content::ResultJson(json))
            }
        };

        Ok(Response::new(InvokeAgentCommandResponse { content }))
    }

    type ExecuteQueryStream = ExecuteQueryStream;

    async fn execute_query(
        &self,
        request: Request<Streaming<ExecuteQueryMessage>>,
    ) -> Result<Response<Self::ExecuteQueryStream>, Status> {
        let mut ctx = extract_request_context(&request, &self.validator)?;
        self.quota
            .check(&QuotaCheckInputs::from(&ctx.claims))
            .await?;

        let mut stream = request.into_inner();
        let (tx, rx) = mpsc::channel(4);

        let pipeline = self.pipeline.clone();
        let result_chunking = self.result_chunking;
        let schema = self.active_schema.snapshot()?;
        self.normalize_claims(&mut ctx.claims, &schema);
        let span = tracing::Span::current();

        tokio::spawn(
            async move {
                let req = match receive_query_request(&mut stream, &tx).await {
                    Some(r) => r,
                    None => return,
                };

                let formatter = match query_formatter(req.format) {
                    Ok(formatter) => formatter,
                    Err(error) => {
                        let _ = tx.send(Err(error)).await;
                        return;
                    }
                };
                let text_format = formatter.format_name() != FormatName::Raw;

                let resolved = resolve_raw_query(
                    req.query_type,
                    req.query,
                    req.language,
                    &schema.named_queries,
                    &named_queries::BindingValues {
                        current_user_id: ctx.claims.user_id,
                    },
                );
                let query = match resolved {
                    Ok(query) => query,
                    Err(message) => {
                        send_invalid_request_error(&tx, message).await;
                        return;
                    }
                };

                info!(safe(SIZE_BYTES) = query.text.len(), "Executing query");

                let render = |output| match output {
                    QueryServiceOutput::Schema(response) => {
                        schema_query_result(&response, text_format)
                    }
                    QueryServiceOutput::Graph(output) => {
                        let (formatted, format_version, format_name) =
                            formatter.format_stamped(&output);
                        let content = Some(query_result_content(formatted));

                        let metadata = Some(QueryMetadata {
                            query_type: output.query_type,
                            raw_query_strings: output.raw_query_strings,
                            row_count: i32::try_from(output.row_count).unwrap_or(i32::MAX),
                            format_version,
                            format_name: proto_format_name(format_name).into(),
                        });

                        Ok(ExecuteQueryResult { content, metadata })
                    }
                };
                let result = pipeline
                    .run_query(&schema, ctx, query, &tx, stream, |output| {
                        render(output).and_then(|result| {
                            result_messages(result, req.chunked_result.then_some(result_chunking))
                        })
                    })
                    .await;

                match result {
                    Ok(()) => {}
                    Err(e @ PipelineError::Streaming(_)) if tx.is_closed() => {
                        info!(
                            safe(ERROR_TYPE) = e.code(),
                            expanded(ERROR_MESSAGE) = %e,
                            "Client left before the query result"
                        );
                    }
                    Err(e @ PipelineError::Timeout) => {
                        send_query_error(&tx, e).await;
                        let _ = tx
                            .send(Err(Status::deadline_exceeded("Query stream timed out")))
                            .await;
                    }
                    Err(e) => {
                        send_query_error(&tx, e).await;
                    }
                }
            }
            .instrument(span),
        );

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn get_graph_schema(
        &self,
        request: Request<GetGraphSchemaRequest>,
    ) -> Result<Response<GetGraphSchemaResponse>, Status> {
        extract_request_context(&request, &self.validator)?;

        let req = request.get_ref();
        info!(
            safe(RESPONSE_FORMAT) = req.format,
            "Fetching graph schema for user"
        );
        let schema = self.active_schema.snapshot()?;

        let response = if req.format == ResponseFormat::Llm as i32 {
            let toon_text = ToolService::build_schema_toon(&schema.ontology, &req.expand_nodes)
                .map_err(command_error_to_status)?;
            GetGraphSchemaResponse {
                content: Some(get_graph_schema_response::Content::FormattedText(toon_text)),
            }
        } else {
            let structured = Self::build_structured_schema(&schema.ontology, &req.expand_nodes);
            GetGraphSchemaResponse {
                content: Some(get_graph_schema_response::Content::Structured(structured)),
            }
        };

        Ok(Response::new(response))
    }

    async fn get_response_format(
        &self,
        request: Request<GetResponseFormatRequest>,
    ) -> Result<Response<GetResponseFormatResponse>, Status> {
        extract_request_context(&request, &self.validator)?;

        let req = request.get_ref();
        info!(
            safe(RESPONSE_FORMAT) = req.format,
            "Fetching query response format for user"
        );

        let version = ToolService::build_response_format_version();
        let schema = ToolService::build_response_format_schema().to_string();

        let response = if req.format == ResponseFormat::Llm as i32 {
            let mut toon = String::with_capacity(schema.len() + 64);
            toon.push_str("ResponseFormat v");
            toon.push_str(&version);
            toon.push_str(" (JSON Schema):\n");
            toon.push_str(&schema);
            GetResponseFormatResponse {
                content: Some(get_response_format_response::Content::FormattedText(toon)),
            }
        } else {
            GetResponseFormatResponse {
                content: Some(get_response_format_response::Content::Structured(
                    ResponseFormatSchema { schema, version },
                )),
            }
        };

        Ok(Response::new(response))
    }

    async fn get_query_dsl(
        &self,
        request: Request<GetQueryDslRequest>,
    ) -> Result<Response<GetQueryDslResponse>, Status> {
        extract_request_context(&request, &self.validator)?;

        let req = request.get_ref();
        if query_frontend(req.language).map_err(Status::invalid_argument)? == Frontend::Gql {
            return Err(Status::not_found(
                "GQL has no query DSL document; run CALL db.schema() for the graph shape",
            ));
        }
        info!(
            safe(RESPONSE_FORMAT) = req.format,
            "Fetching query DSL grammar for user"
        );

        let response = if req.format == ResponseFormat::Llm as i32 {
            let toon =
                ToolService::build_query_dsl_toon().map_err(|e| Status::internal(e.to_string()))?;
            GetQueryDslResponse {
                version: ToolService::build_query_dsl_version().to_string(),
                content: Some(get_query_dsl_response::Content::FormattedText(toon)),
            }
        } else {
            GetQueryDslResponse {
                version: ToolService::build_query_dsl_version().to_string(),
                content: Some(get_query_dsl_response::Content::RawJsonSchema(
                    ToolService::build_query_dsl_raw().to_string(),
                )),
            }
        };

        Ok(Response::new(response))
    }

    async fn list_skills(
        &self,
        request: Request<ListSkillsRequest>,
    ) -> Result<Response<ListSkillsResponse>, Status> {
        extract_request_context(&request, &self.validator)?;
        let frontend =
            query_frontend(request.get_ref().language).map_err(Status::invalid_argument)?;

        let skills: Vec<SkillSummary> = list_skills(frontend)
            .into_iter()
            .map(|skill| SkillSummary {
                name: skill.name,
                version: skill.version,
                description: skill.description,
                compatibility: skill.compatibility,
            })
            .collect();

        info!(safe(COUNT) = skills.len(), "Listing embedded skills");
        Ok(Response::new(ListSkillsResponse {
            skills,
            server_version: orbit_utils::version::get().to_string(),
        }))
    }

    async fn get_skill(
        &self,
        request: Request<GetSkillRequest>,
    ) -> Result<Response<GetSkillResponse>, Status> {
        extract_request_context(&request, &self.validator)?;

        let req = request.get_ref();
        let frontend = query_frontend(req.language).map_err(Status::invalid_argument)?;
        info!(
            expanded(REQUESTED_NAME) = %req.name,
            safe(METADATA_ONLY) = req.metadata_only,
            safe(QUERY_FRONTEND) = <&str>::from(frontend),
            "Fetching embedded skill"
        );

        let skill = get_skill(&req.name, frontend, req.metadata_only)
            .map_err(|error| Status::not_found(error.to_string()))?;
        let files = skill
            .files
            .unwrap_or_default()
            .into_iter()
            .map(|file| ProtoSkillFile {
                path: file.path,
                sha256: file.sha256,
                content: file.content,
            })
            .collect();

        Ok(Response::new(GetSkillResponse {
            name: skill.metadata.name,
            version: skill.metadata.version,
            files,
            compatibility: skill.metadata.compatibility,
            server_version: orbit_utils::version::get().to_string(),
        }))
    }

    async fn list_named_queries(
        &self,
        request: Request<ListNamedQueriesRequest>,
    ) -> Result<Response<ListNamedQueriesResponse>, Status> {
        let ctx = extract_request_context(&request, &self.validator)?;

        let frontend =
            query_frontend(request.get_ref().language).map_err(Status::invalid_argument)?;
        let values = named_queries::BindingValues {
            current_user_id: ctx.claims.user_id,
        };
        let schema = self.active_schema.snapshot()?;
        let queries = named_query_definitions(&schema.named_queries, frontend, &values)
            .map_err(|e| Status::internal(e.to_string()))?;

        info!(safe(COUNT) = queries.len(), "Listing named queries");
        Ok(Response::new(ListNamedQueriesResponse { queries }))
    }

    async fn get_cluster_health(
        &self,
        request: Request<GetClusterHealthRequest>,
    ) -> Result<Response<GetClusterHealthResponse>, Status> {
        extract_request_context(&request, &self.validator)?;

        let req = request.get_ref();
        info!(
            safe(RESPONSE_FORMAT) = req.format,
            "Fetching cluster health for user"
        );

        let response = self.cluster_health.get_cluster_health(req.format).await;
        Ok(Response::new(response))
    }

    async fn get_graph_status(
        &self,
        request: Request<GetGraphStatusRequest>,
    ) -> Result<Response<GetGraphStatusResponse>, Status> {
        let mut ctx = extract_request_context(&request, &self.validator)?;
        let schema = self.active_schema.snapshot()?;
        self.normalize_claims(&mut ctx.claims, &schema);
        let claims = ctx.claims;

        let req = request.get_ref();
        let traversal_path = parse_authorized_path(&claims, &req.traversal_path)?;

        let security_context =
            build_security_context(&claims).map_err(|e| Status::unauthenticated(e.to_string()))?;

        info!(
            safe(TRAVERSAL_PATH) = traversal_path.as_str(),
            safe(RESPONSE_FORMAT) = req.format,
            "Fetching graph status for user"
        );

        let response = self
            .graph_status
            .get_status(&schema, &traversal_path, req.format, &security_context)
            .await?;
        Ok(Response::new(response))
    }

    async fn get_indexing_status(
        &self,
        request: Request<GetIndexingStatusRequest>,
    ) -> Result<Response<GetIndexingStatusResponse>, Status> {
        let mut ctx = extract_request_context(&request, &self.validator)?;
        let schema = self.active_schema.snapshot()?;
        self.normalize_claims(&mut ctx.claims, &schema);
        let paths = parse_authorized_paths(&ctx.claims, &request.get_ref().traversal_paths)?;
        let security_context = build_security_context(&ctx.claims)
            .map_err(|e| Status::unauthenticated(e.to_string()))?;

        info!(
            safe(COUNT) = paths.len(),
            "Fetching indexing status of traversal paths for user"
        );
        let statuses = self
            .indexing_status
            .read_scope_statuses(&schema, &security_context, &paths)
            .await;
        Ok(Response::new(build_indexing_status_response(&statuses)))
    }

    async fn get_item_counts(
        &self,
        request: Request<GetItemCountsRequest>,
    ) -> Result<Response<GetItemCountsResponse>, Status> {
        let mut ctx = extract_request_context(&request, &self.validator)?;
        let schema = self.active_schema.snapshot()?;
        self.normalize_claims(&mut ctx.claims, &schema);
        let req = request.get_ref();
        let paths = parse_authorized_paths(&ctx.claims, read_item_count_paths(req)?)?;
        let security_context = build_security_context(&ctx.claims)
            .map_err(|e| Status::unauthenticated(e.to_string()))?;

        info!(
            safe(COUNT) = paths.len(),
            "Fetching item counts of traversal paths for user"
        );
        let counts = self
            .item_counts
            .count_items(&schema.ontology, &security_context, &paths)
            .await?;
        Ok(Response::new(build_item_counts_response(
            &schema.ontology,
            req,
            &counts,
        )))
    }
}

impl OrbitServiceImpl {
    fn build_structured_schema(ontology: &Ontology, expand_nodes: &[String]) -> StructuredSchema {
        let domains: Vec<SchemaDomain> = ontology
            .domains()
            .map(|d| SchemaDomain {
                name: d.name.clone(),
                description: d.description.clone(),
                node_names: d.node_names.clone(),
            })
            .collect();

        let nodes: Vec<SchemaNode> = ontology
            .nodes()
            .map(|n| {
                let should_expand = expand_nodes.iter().any(|e| e == "*" || e == &n.name);

                let properties = if should_expand {
                    n.listed_fields()
                        .map(|f| SchemaProperty {
                            name: f.name.clone(),
                            data_type: format!("{}", f.data_type),
                            nullable: f.nullable,
                            enum_values: f
                                .enum_values
                                .as_ref()
                                .map(|ev| ev.values().cloned().collect())
                                .unwrap_or_default(),
                            description: f.description.clone().unwrap_or_default(),
                            text_searchable: Some(f.is_text_searchable()),
                            default_column: Some(n.is_default_column(f)),
                        })
                        .collect()
                } else {
                    vec![]
                };

                let style = if should_expand {
                    Some(SchemaNodeStyle {
                        size: n.style.size,
                        color: n.style.color.clone(),
                    })
                } else {
                    None
                };

                let (outgoing_edges, incoming_edges) = if should_expand {
                    Self::get_node_edge_names(ontology, &n.name)
                } else {
                    (vec![], vec![])
                };

                SchemaNode {
                    name: n.name.clone(),
                    domain: n.domain.clone(),
                    description: n.description.clone(),
                    primary_key: n
                        .primary_keys
                        .first()
                        .cloned()
                        .unwrap_or_else(|| "id".to_string()),
                    label_field: n.label.clone(),
                    properties,
                    style,
                    outgoing_edges,
                    incoming_edges,
                }
            })
            .collect();

        let edges: Vec<SchemaEdge> = ontology
            .edge_names()
            .map(|name| {
                let variants: Vec<SchemaEdgeVariant> = ontology
                    .get_edge(name)
                    .map(|edges| {
                        edges
                            .iter()
                            .map(|e| SchemaEdgeVariant {
                                source_type: e.source_kind.clone(),
                                target_type: e.target_kind.clone(),
                            })
                            .collect()
                    })
                    .unwrap_or_default();

                SchemaEdge {
                    name: name.to_string(),
                    description: ontology
                        .get_edge_description(name)
                        .unwrap_or_default()
                        .to_string(),
                    variants,
                }
            })
            .collect();

        StructuredSchema {
            schema_version: ontology.schema_version().to_string(),
            domains,
            nodes,
            edges,
        }
    }

    fn get_node_edge_names(ontology: &Ontology, node_name: &str) -> (Vec<String>, Vec<String>) {
        let mut outgoing = Vec::new();
        let mut incoming = Vec::new();

        for edge_name in ontology.edge_names() {
            if let Some(edges) = ontology.get_edge(edge_name) {
                let mut has_outgoing = false;
                let mut has_incoming = false;

                for edge in edges {
                    if edge.source_kind == node_name {
                        has_outgoing = true;
                    }
                    if edge.target_kind == node_name {
                        has_incoming = true;
                    }
                }

                if has_outgoing {
                    outgoing.push(edge_name.to_string());
                }
                if has_incoming {
                    incoming.push(edge_name.to_string());
                }
            }
        }

        outgoing.sort();
        incoming.sort();

        (outgoing, incoming)
    }
}

fn named_query_definitions(
    named_queries: &named_queries::NamedQueries,
    frontend: Frontend,
    values: &named_queries::BindingValues,
) -> Result<Vec<NamedQueryDefinition>, named_queries::NamedQueryError> {
    let language = named_language(frontend);
    let mut queries: Vec<_> = named_queries
        .iter()
        .filter(|query| query.example_parameters().is_empty())
        .collect();
    queries.sort_by_key(|query| !query.default);

    queries
        .into_iter()
        .map(|query| {
            let raw_query = query.render_language(language, values, &query.example_parameters())?;
            Ok(NamedQueryDefinition {
                name: query.name.clone(),
                description: query.description.clone(),
                raw_query,
            })
        })
        .collect()
}

const MAX_STATUS_PATHS: usize = 100;

#[allow(deprecated)]
fn read_item_count_paths(req: &GetItemCountsRequest) -> Result<&[String], Status> {
    match (
        req.traversal_path.is_empty(),
        req.traversal_paths.is_empty(),
    ) {
        (false, false) => Err(Status::invalid_argument(
            "set traversal_path or traversal_paths, not both",
        )),
        (_, true) => Ok(slice::from_ref(&req.traversal_path)),
        (true, false) => Ok(req.traversal_paths.as_slice()),
    }
}

fn parse_authorized_paths(claims: &Claims, paths: &[String]) -> Result<Vec<TraversalPath>, Status> {
    if paths.is_empty() || paths.len() > MAX_STATUS_PATHS {
        return Err(Status::invalid_argument(format!(
            "traversal_paths must hold 1 to {MAX_STATUS_PATHS} paths"
        )));
    }

    paths
        .iter()
        .map(|path| parse_authorized_path(claims, path))
        .collect()
}

fn parse_authorized_path(claims: &Claims, path: &str) -> Result<TraversalPath, Status> {
    let path = TraversalPath::new_unchecked(path);
    path.validate().map_err(Status::invalid_argument)?;
    authorize_traversal_path(claims, &path)?;
    Ok(path)
}

fn authorize_traversal_path(claims: &Claims, requested_path: &TraversalPath) -> Result<(), Status> {
    if claims.admin {
        return Ok(());
    }

    let authorized_paths: Vec<&orbit_utils::traversal_path::TraversalPath> = claims
        .group_traversal_ids
        .iter()
        .map(|tp| &tp.path)
        .collect();

    let realm: Option<query_engine::compiler::Realm> = claims
        .realm
        .as_deref()
        .and_then(|s| serde_json::from_value(serde_json::Value::String(s.to_string())).ok());
    let internal_org_authorized = claims.internal_access
        && matches!(
            realm,
            Some(
                query_engine::compiler::Realm::SelfManaged
                    | query_engine::compiler::Realm::Dedicated
            )
        )
        && claims
            .organization_id
            .is_some_and(|org| requested_path.as_str().starts_with(&format!("{org}/")));

    let is_authorized =
        requested_path.is_within_scope(&authorized_paths) || internal_org_authorized;

    if !is_authorized {
        return Err(Status::permission_denied(
            "traversal_path is not within any authorized scope",
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    mod billing;
    mod commands;
    mod compression;
    mod query_errors;
    mod quota;
    mod request_span;
    mod shutdown;
    mod skills;
    mod status;

    use super::*;
    use crate::proto::orbit_service_client::OrbitServiceClient;
    use crate::proto::orbit_service_server::{OrbitService, OrbitServiceServer};
    use clickhouse_client::ClickHouseConfigurationExt;
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use orbit_server_config::ClickHouseConfiguration;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::metadata::MetadataValue;

    fn mock_validator() -> JwtValidator {
        JwtValidator::new("test-secret-that-is-at-least-32-bytes-long", 0).unwrap()
    }

    fn test_ontology() -> Arc<Ontology> {
        Arc::new(Ontology::load_embedded().expect("ontology must load"))
    }

    fn test_config() -> ClickHouseConfiguration {
        orbit_server_config::AppConfig::embedded_defaults().graph
    }

    fn test_client() -> ArrowClickHouseClient {
        test_config().build_client("graph")
    }

    fn grpc_defaults() -> GrpcConfig {
        orbit_server_config::AppConfig::embedded_defaults().grpc
    }

    fn test_service() -> OrbitServiceImpl {
        test_service_on(&test_config())
    }

    fn test_service_on(clickhouse: &ClickHouseConfiguration) -> OrbitServiceImpl {
        OrbitServiceImpl::new(
            Arc::new(mock_validator()),
            ActiveSchema::pinned(test_ontology()),
            clickhouse.build_client("graph"),
            ClusterHealthChecker::default().into_arc(),
            &grpc_defaults(),
            Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
        )
    }

    #[test]
    fn normalize_claims_gates_internal_access_by_deployment_kind_and_dict() {
        let cases = [
            (orbit_server_config::DeploymentKind::Com, true, true, false),
            (
                orbit_server_config::DeploymentKind::SelfManaged,
                false,
                true,
                false,
            ),
            (
                orbit_server_config::DeploymentKind::SelfManaged,
                true,
                true,
                true,
            ),
            (
                orbit_server_config::DeploymentKind::Dedicated,
                true,
                true,
                true,
            ),
            (
                orbit_server_config::DeploymentKind::SelfManaged,
                true,
                false,
                false,
            ),
        ];

        for (deployment_kind, dict_available, incoming_internal_access, expected) in cases {
            let mut analytics = orbit_server_config::AppConfig::embedded_defaults().analytics;
            analytics.deployment.kind = deployment_kind;
            let active_schema =
                ActiveSchema::pinned_with_path_visibility_dict(test_ontology(), dict_available);
            let snapshot = active_schema.snapshot().unwrap();
            let service = OrbitServiceImpl::new(
                Arc::new(mock_validator()),
                active_schema,
                test_client(),
                ClusterHealthChecker::default().into_arc(),
                &grpc_defaults(),
                Arc::new(analytics),
            );
            let mut claims = Claims {
                realm: Some("self-managed".into()),
                internal_access: incoming_internal_access,
                ..test_claims()
            };
            service.normalize_claims(&mut claims, &snapshot);
            assert_eq!(
                claims.internal_access, expected,
                "deployment={deployment_kind:?}, dict_available={dict_available}, incoming={incoming_internal_access}"
            );
        }
    }

    fn authed_request<T>(message: T) -> Request<T> {
        authed_request_for_user(message, 1)
    }

    async fn serve(service: OrbitServiceImpl) -> OrbitServiceClient<tonic::transport::Channel> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(OrbitServiceServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        OrbitServiceClient::connect(format!("http://{addr}"))
            .await
            .unwrap()
    }

    #[test]
    fn query_formatter_dispatches_on_response_format() {
        let cases = [
            (
                ResponseFormat::Raw as i32,
                FormatName::Raw,
                ProtoFormatName::Raw,
            ),
            (
                ResponseFormat::Llm as i32,
                FormatName::Toon,
                ProtoFormatName::Toon,
            ),
            (
                ResponseFormat::Gql as i32,
                FormatName::Gql,
                ProtoFormatName::Gql,
            ),
        ];
        for (format, expected, proto) in cases {
            let name = query_formatter(format).unwrap().format_name();
            assert_eq!(name, expected, "format {format}");
            assert_eq!(proto_format_name(name), proto, "format {format}");
        }
    }

    #[test]
    fn query_format_rejects_unknown_values_and_preserves_text() {
        use crate::proto::execute_query_result::Content;
        for format in [-1, 99] {
            assert_eq!(
                query_formatter(format).err().unwrap().code(),
                tonic::Code::InvalidArgument
            );
        }
        let text = "| path |\n| (:User {id: 1}) |\n";
        assert_eq!(
            query_result_content(text.into()),
            Content::FormattedText(text.into())
        );
        let raw = serde_json::json!({"nodes": []});
        assert_eq!(
            query_result_content(raw.clone()),
            Content::ResultJson(raw.to_string())
        );

        let schema = ontology::introspection::build_schema_response(
            &test_ontology(),
            Default::default(),
            &[],
        )
        .unwrap();
        let formatter = query_formatter(ResponseFormat::Gql as i32).unwrap();
        let result =
            schema_query_result(&schema, formatter.format_name() != FormatName::Raw).unwrap();
        assert_eq!(
            result.content,
            Some(Content::FormattedText(
                ToolService::encode_schema_toon(&schema).unwrap()
            ))
        );
    }

    fn authed_request_for_user<T>(message: T, user_id: u64) -> Request<T> {
        authed_request_from(message, user_id, SourceType::Rest)
    }

    fn authed_request_from<T>(message: T, user_id: u64, source_type: SourceType) -> Request<T> {
        signed_request(
            message,
            Claims {
                user_id,
                source_type,
                ..test_claims()
            },
        )
    }

    fn signed_request<T>(message: T, claims: Claims) -> Request<T> {
        let now = chrono::Utc::now().timestamp();
        let claims = Claims {
            iat: now,
            exp: now + 3600,
            ..claims
        };
        let token = encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(b"test-secret-that-is-at-least-32-bytes-long"),
        )
        .unwrap();
        let mut request = Request::new(message);
        request.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
        );
        request
    }

    #[test]
    fn test_build_structured_schema() {
        let validator = Arc::new(mock_validator());
        let service = OrbitServiceImpl::new(
            validator,
            ActiveSchema::pinned(test_ontology()),
            test_client(),
            ClusterHealthChecker::default().into_arc(),
            &grpc_defaults(),
            Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
        );

        let response = OrbitServiceImpl::build_structured_schema(
            &service.active_schema.snapshot().unwrap().ontology,
            &[],
        );

        assert!(!response.schema_version.is_empty());
        assert!(!response.nodes.is_empty());
        assert!(!response.edges.is_empty());
        assert!(!response.domains.is_empty());

        let user_node = response.nodes.iter().find(|n| n.name == "User");
        assert!(user_node.is_some());
        let user = user_node.unwrap();
        assert_eq!(user.domain, "core");
        assert!(
            user.properties.is_empty(),
            "Unexpanded node should have no properties"
        );
        assert!(user.style.is_none(), "Unexpanded node should have no style");
    }

    #[test]
    fn test_build_structured_schema_with_expand() {
        let validator = Arc::new(mock_validator());
        let service = OrbitServiceImpl::new(
            validator,
            ActiveSchema::pinned(test_ontology()),
            test_client(),
            ClusterHealthChecker::default().into_arc(),
            &grpc_defaults(),
            Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
        );

        let response = OrbitServiceImpl::build_structured_schema(
            &service.active_schema.snapshot().unwrap().ontology,
            &["User".to_string()],
        );

        let user_node = response.nodes.iter().find(|n| n.name == "User");
        assert!(user_node.is_some());
        let user = user_node.unwrap();
        assert!(
            !user.properties.is_empty(),
            "Expanded node should have properties"
        );
        assert!(user.style.is_some(), "Expanded node should have style");
        assert!(
            !user.outgoing_edges.is_empty() || !user.incoming_edges.is_empty(),
            "Expanded node should have edges"
        );

        let project_node = response.nodes.iter().find(|n| n.name == "Project");
        assert!(project_node.is_some());
        let project = project_node.unwrap();
        assert!(
            project.properties.is_empty(),
            "Unexpanded Project should have no properties"
        );
    }

    #[test]
    fn test_get_node_edge_names_returns_sorted() {
        let validator = Arc::new(mock_validator());
        let service = OrbitServiceImpl::new(
            validator,
            ActiveSchema::pinned(test_ontology()),
            test_client(),
            ClusterHealthChecker::default().into_arc(),
            &grpc_defaults(),
            Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
        );

        let (outgoing, incoming) = OrbitServiceImpl::get_node_edge_names(
            &service.active_schema.snapshot().unwrap().ontology,
            "User",
        );

        assert!(
            !outgoing.is_empty() || !incoming.is_empty(),
            "User should have at least one edge"
        );

        let is_sorted = |v: &[String]| v.windows(2).all(|w| w[0] <= w[1]);
        assert!(is_sorted(&outgoing), "Outgoing edges should be sorted");
        assert!(is_sorted(&incoming), "Incoming edges should be sorted");
    }

    #[test]
    fn test_get_node_edge_names_unknown_node_returns_empty() {
        let validator = Arc::new(mock_validator());
        let service = OrbitServiceImpl::new(
            validator,
            ActiveSchema::pinned(test_ontology()),
            test_client(),
            ClusterHealthChecker::default().into_arc(),
            &grpc_defaults(),
            Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
        );

        let (outgoing, incoming) = OrbitServiceImpl::get_node_edge_names(
            &service.active_schema.snapshot().unwrap().ontology,
            "NonexistentNode",
        );

        assert!(outgoing.is_empty());
        assert!(incoming.is_empty());
    }

    #[test]
    fn test_expanded_node_has_property_details() {
        let validator = Arc::new(mock_validator());
        let service = OrbitServiceImpl::new(
            validator,
            ActiveSchema::pinned(test_ontology()),
            test_client(),
            ClusterHealthChecker::default().into_arc(),
            &grpc_defaults(),
            Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
        );

        let response = OrbitServiceImpl::build_structured_schema(
            &service.active_schema.snapshot().unwrap().ontology,
            &["User".to_string()],
        );
        let user = response.nodes.iter().find(|n| n.name == "User").unwrap();

        let id_prop = user.properties.iter().find(|p| p.name == "id");
        assert!(id_prop.is_some(), "User should have an id property");
        assert!(
            !id_prop.unwrap().data_type.is_empty(),
            "Property should have a data type"
        );

        let username_prop = user.properties.iter().find(|p| p.name == "username");
        assert!(
            username_prop.is_some(),
            "User should have a username property"
        );
    }

    #[test]
    fn test_structured_schema_domains_have_nodes() {
        let validator = Arc::new(mock_validator());
        let service = OrbitServiceImpl::new(
            validator,
            ActiveSchema::pinned(test_ontology()),
            test_client(),
            ClusterHealthChecker::default().into_arc(),
            &grpc_defaults(),
            Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
        );

        let response = OrbitServiceImpl::build_structured_schema(
            &service.active_schema.snapshot().unwrap().ontology,
            &[],
        );

        for domain in &response.domains {
            assert!(!domain.name.is_empty(), "Domain should have a name");
            assert!(
                !domain.node_names.is_empty(),
                "Domain {} should have nodes",
                domain.name
            );
        }
    }

    #[test]
    fn test_structured_schema_text_searchable_matches_the_query_validator() {
        let ontology = test_ontology();
        let model = compiler::data_model::clickhouse(Arc::clone(&ontology)).unwrap();
        let ctx = compiler::SecurityContext::new_with_roles(
            1,
            vec![compiler::AuthorizedPath::new(
                "1/",
                compiler::AccessLevel::Owner as u32,
            )],
        )
        .unwrap();
        let response = OrbitServiceImpl::build_structured_schema(&ontology, &["*".to_string()]);

        for node in &response.nodes {
            for property in node.properties.iter().filter(|p| p.data_type != "Enum") {
                let query = format!(
                    "MATCH (n:{}) WHERE n.{} CONTAINS 'abc' RETURN n.id LIMIT 1",
                    node.name, property.name
                );
                let compiles =
                    compiler::compile_model(&query, compiler::Frontend::Gql, &model, Some(&ctx))
                        .is_ok();
                assert_eq!(property.text_searchable, Some(compiles), "{query}");
            }
        }
    }

    #[test]
    fn test_structured_schema_flags_default_columns() {
        let response =
            OrbitServiceImpl::build_structured_schema(&test_ontology(), &["Pipeline".to_string()]);
        let pipeline = response
            .nodes
            .iter()
            .find(|n| n.name == "Pipeline")
            .unwrap();
        let flagged: Vec<&str> = pipeline
            .properties
            .iter()
            .filter(|p| p.default_column == Some(true))
            .map(|p| p.name.as_str())
            .collect();
        assert_eq!(flagged, ["id", "iid", "ref", "status", "source"]);
    }

    #[test]
    fn test_structured_schema_leaves_out_hidden_properties() {
        let response =
            OrbitServiceImpl::build_structured_schema(&test_ontology(), &["Project".to_string()]);
        let project = response.nodes.iter().find(|n| n.name == "Project").unwrap();
        let names: Vec<&str> = project.properties.iter().map(|p| p.name.as_str()).collect();

        assert!(names.contains(&"full_path"), "{names:?}");
        assert!(!names.contains(&"traversal_path"), "{names:?}");
    }

    #[test]
    fn test_structured_schema_edges_have_variants() {
        let validator = Arc::new(mock_validator());
        let service = OrbitServiceImpl::new(
            validator,
            ActiveSchema::pinned(test_ontology()),
            test_client(),
            ClusterHealthChecker::default().into_arc(),
            &grpc_defaults(),
            Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
        );

        let response = OrbitServiceImpl::build_structured_schema(
            &service.active_schema.snapshot().unwrap().ontology,
            &[],
        );

        for edge in &response.edges {
            assert!(!edge.name.is_empty(), "Edge should have a name");
            assert!(
                !edge.variants.is_empty(),
                "Edge {} should have variants",
                edge.name
            );
            for variant in &edge.variants {
                assert!(!variant.source_type.is_empty());
                assert!(!variant.target_type.is_empty());
            }
        }
    }

    #[test]
    fn test_expand_multiple_nodes() {
        let validator = Arc::new(mock_validator());
        let service = OrbitServiceImpl::new(
            validator,
            ActiveSchema::pinned(test_ontology()),
            test_client(),
            ClusterHealthChecker::default().into_arc(),
            &grpc_defaults(),
            Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
        );

        let response = OrbitServiceImpl::build_structured_schema(
            &service.active_schema.snapshot().unwrap().ontology,
            &["User".to_string(), "Project".to_string()],
        );

        let user = response.nodes.iter().find(|n| n.name == "User").unwrap();
        let project = response.nodes.iter().find(|n| n.name == "Project").unwrap();

        assert!(!user.properties.is_empty(), "User should be expanded");
        assert!(!project.properties.is_empty(), "Project should be expanded");

        let mr = response
            .nodes
            .iter()
            .find(|n| n.name == "MergeRequest")
            .unwrap();
        assert!(
            mr.properties.is_empty(),
            "MergeRequest should not be expanded"
        );
    }

    #[test]
    fn resolve_raw_query_selects_frontend_by_language() {
        let queries = named_queries::NamedQueries::load_embedded().unwrap();
        let bindings = named_queries::BindingValues {
            current_user_id: 73,
        };
        for (language, frontend, raw) in [
            (
                QueryLanguage::Json,
                Frontend::JsonDsl,
                r#"{"query_type":"traversal","nodes":[{"id":"n","entity":"User"}]}"#,
            ),
            (QueryLanguage::Gql, Frontend::Gql, "MATCH (n:User) RETURN n"),
        ] {
            let resolve = |kind, text: &str| {
                resolve_raw_query(kind, text.into(), language as i32, &queries, &bindings).unwrap()
            };
            assert_eq!(resolve(QueryType::Json as i32, raw).frontend, frontend);
            let named = resolve(QueryType::Named as i32, r#"{"name":"my_neighbors"}"#);
            assert_eq!(named.frontend, frontend);
            assert!(named.text.contains("73"));
        }
        assert!(resolve_raw_query(99, "".into(), 0, &queries, &bindings).is_err());
        assert!(resolve_raw_query(0, "".into(), 99, &queries, &bindings).is_err());
    }

    #[test]
    fn resolve_raw_query_carries_named_query_settings() {
        let queries = named_queries::NamedQueries::load_embedded().unwrap();
        let bindings = named_queries::BindingValues { current_user_id: 1 };
        let resolve = |kind: QueryType, text: &str| {
            resolve_raw_query(
                kind as i32,
                text.into(),
                QueryLanguage::Gql as i32,
                &queries,
                &bindings,
            )
            .unwrap()
        };

        let named = resolve(
            QueryType::Named,
            r#"{"name":"definition_references","parameters":{"node_id":"1"}}"#,
        );
        assert_eq!(
            named.settings,
            [(
                "use_skip_indexes_if_final_exact_mode".to_string(),
                "0".to_string()
            )]
        );
        assert!(
            resolve(QueryType::Json, "MATCH (n:User) RETURN n")
                .settings
                .is_empty()
        );
    }

    fn test_claims() -> Claims {
        Claims {
            sub: "u:1".into(),
            iss: "gitlab".into(),
            aud: "gitlab-knowledge-graph".into(),
            iat: 0,
            exp: i64::MAX,
            user_id: 1,
            username: "test".into(),
            admin: false,
            organization_id: Some(1),
            min_access_level: None,
            group_traversal_ids: vec![],
            source_type: crate::auth::SourceType::Rest,
            ai_session_id: None,
            request_id: None,
            instance_id: None,
            unique_instance_id: None,
            instance_version: None,
            global_user_id: None,
            host_name: None,
            root_namespace_id: None,
            deployment_type: None,
            realm: None,
            internal_access: false,
            is_gitlab_team_member: None,
            orbit_quota_exempt: None,
            user_type: None,
            token_type: None,
            license_checksum: None,
        }
    }

    #[test]
    fn authorize_traversal_path_grants_and_denies_correctly() {
        let admin = |org| Claims {
            admin: true,
            organization_id: Some(org),
            ..test_claims()
        };
        let user = |org, groups: Vec<&str>| Claims {
            organization_id: Some(org),
            group_traversal_ids: groups
                .into_iter()
                .map(|p| crate::auth::claims::TraversalPathClaim {
                    path: TraversalPath::new_unchecked(p),
                    access_levels: vec![20],
                })
                .collect(),
            ..test_claims()
        };

        for (claims, path) in [
            (admin(42), "42/"),
            (admin(42), "42/100/200/"),
            (admin(42), "99/100/"),
            (user(1, vec!["1/22/", "1/33/"]), "1/22/"),
            (user(1, vec!["1/22/", "1/33/"]), "1/22/44/"),
            (user(1, vec!["1/22/", "1/33/"]), "1/33/55/"),
        ] {
            assert!(
                authorize_traversal_path(&claims, &TraversalPath::new_unchecked(path)).is_ok(),
                "expected OK for {path}"
            );
        }

        for (claims, path) in [
            (user(1, vec!["1/22/"]), "1/99/"),
            (user(1, vec!["1/22/33/"]), "1/22/"),
            (user(1, vec![]), "1/22/"),
        ] {
            assert_eq!(
                authorize_traversal_path(&claims, &TraversalPath::new_unchecked(path))
                    .unwrap_err()
                    .code(),
                tonic::Code::PermissionDenied,
                "expected PermissionDenied for {path}"
            );
        }

        let internal_claims = Claims {
            realm: Some("self-managed".into()),
            internal_access: true,
            ..user(1, vec![])
        };
        assert!(
            authorize_traversal_path(&internal_claims, &TraversalPath::new_unchecked("1/22/"))
                .is_ok()
        );
        assert_eq!(
            authorize_traversal_path(&internal_claims, &TraversalPath::new_unchecked("2/22/"))
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied,
        );
    }

    #[test]
    fn test_expand_all_wildcard() {
        let ontology = test_ontology();
        let expected_count = ontology.nodes().count();
        let validator = Arc::new(mock_validator());
        let service = OrbitServiceImpl::new(
            validator,
            ActiveSchema::pinned(Arc::clone(&ontology)),
            test_client(),
            ClusterHealthChecker::default().into_arc(),
            &grpc_defaults(),
            Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
        );

        let response = OrbitServiceImpl::build_structured_schema(
            &service.active_schema.snapshot().unwrap().ontology,
            &["*".to_string()],
        );

        assert_eq!(
            response.nodes.len(),
            expected_count,
            "Wildcard should return all ontology nodes"
        );

        for node in &response.nodes {
            assert!(
                !node.properties.is_empty(),
                "Node {} should be expanded with wildcard",
                node.name
            );
            assert!(
                node.style.is_some(),
                "Node {} should have style with wildcard",
                node.name
            );
            assert!(
                !node.outgoing_edges.is_empty() || !node.incoming_edges.is_empty(),
                "Node {} should have edges with wildcard",
                node.name
            );
        }
    }

    #[test]
    fn test_response_format_helpers_return_canonical_values() {
        let schema = ToolService::build_response_format_schema();
        assert!(schema.contains("Orbit unified query response"));

        let version = ToolService::build_response_format_version();
        assert!(
            !version.is_empty() && version.chars().any(|c| c.is_ascii_digit()),
            "version should look like semver, got {version:?}"
        );
    }
}
