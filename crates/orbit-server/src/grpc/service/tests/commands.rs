use super::*;
use crate::tools::CommandRegistry;
use serde_json::Value;

fn gql_tools_request() -> ListToolsRequest {
    ListToolsRequest {
        language: QueryLanguage::Gql as i32,
    }
}

fn service_without_schema() -> OrbitServiceImpl {
    OrbitServiceImpl::new(
        Arc::new(mock_validator()),
        Arc::new(ActiveSchema::default()),
        test_client(),
        ClusterHealthChecker::default().into_arc(),
        &grpc_defaults(),
        Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
    )
}

async fn command_response(
    command_name: &str,
    parameters_json: &str,
) -> Result<InvokeAgentCommandResponse, Status> {
    test_service()
        .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
            language: QueryLanguage::Gql as i32,
            command_name: command_name.into(),
            parameters_json: parameters_json.into(),
        }))
        .await
        .map(Response::into_inner)
}

async fn graph_schema_text(parameters_json: &str) -> String {
    let response = command_response("get_graph_schema", parameters_json)
        .await
        .unwrap();
    let Some(invoke_agent_command_response::Content::FormattedText(text)) = response.content else {
        panic!("expected formatted schema text");
    };
    text
}

async fn command_json(command_name: &str, parameters_json: &str) -> Value {
    let response = command_response(command_name, parameters_json)
        .await
        .unwrap();
    let Some(invoke_agent_command_response::Content::ResultJson(encoded)) = response.content else {
        panic!("expected JSON command response");
    };
    serde_json::from_str(&encoded).unwrap()
}

#[tokio::test]
async fn graph_schema_raw_format_returns_domains_and_edge_names() {
    let result = command_json("get_graph_schema", r#"{"format":"raw"}"#).await;
    let domains = result["domains"].as_array().unwrap();
    assert!(!domains.is_empty());
    assert!(domains.iter().any(|domain| domain["name"] == "core"));

    let edges = result["edges"].as_array().unwrap();
    assert!(!edges.is_empty());
    assert!(edges.iter().all(Value::is_string));
    assert!(edges.iter().any(|edge| edge == "AUTHORED"));
}

#[tokio::test]
async fn graph_schema_defaults_to_formatted_text() {
    for parameters in ["", " ", "{}", r#"{"format":"llm"}"#] {
        let text = graph_schema_text(parameters).await;
        assert!(text.contains("domains"));
        assert!(text.contains("edges"));
    }
}

#[tokio::test]
async fn graph_schema_rejects_unknown_expansion_nodes() {
    let error = command_response(
        "get_graph_schema",
        r#"{"expand_nodes":["User","FakeNode"]}"#,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("FakeNode"), "{}", error.message());
    assert!(
        error.message().contains("MergeRequest"),
        "{}",
        error.message()
    );
}

#[tokio::test]
async fn graph_schema_wildcard_expands_every_node() {
    let result = command_json(
        "get_graph_schema",
        r#"{"format":"raw","expand_nodes":["*"]}"#,
    )
    .await;
    let domains = result["domains"].as_array().unwrap();
    assert!(!domains.is_empty());
    for domain in domains {
        for node in domain["nodes"].as_array().unwrap() {
            assert!(node.is_object(), "wildcard must expand every node: {node}");
        }
    }
}

#[tokio::test]
async fn graph_schema_rejects_invalid_parameters_with_discovery_guidance() {
    for (parameters, invalid_parameter) in [
        (r#"{"format":"raw","include":["dsl"]}"#, "include"),
        (r#"{"node_types":["Job"]}"#, "node_types"),
        (r#"{"expand_nodes":"User"}"#, "expand_nodes"),
    ] {
        let error = command_response("get_graph_schema", parameters)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains(invalid_parameter));
        assert!(error.message().contains("expand_nodes"));
        assert!(error.message().contains("format"));
        assert!(error.message().contains("list_commands"));
    }
}

#[tokio::test]
async fn intercepted_query_commands_still_validate_arguments() {
    let error = command_response("query_graph", r#"{"match":{}}"#)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("query"));
    assert!(error.message().contains("list_commands"));
}

#[tokio::test]
async fn unknown_commands_return_not_found() {
    let error = command_response("nonexistent_command", "{}")
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert!(error.message().contains("nonexistent_command"));
}

#[tokio::test]
async fn skill_rpcs_are_not_agent_commands() {
    for command_name in ["list_skills", "get_skill"] {
        let error = command_response(command_name, "{}").await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound);
        assert!(error.message().contains(command_name));
    }
}

#[tokio::test]
async fn commands_reject_malformed_json() {
    let error = command_response("get_graph_schema", "{").await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn static_commands_succeed_without_an_active_schema() {
    let service = service_without_schema();

    for command_name in ["get_response_format", "get_orbit_skill"] {
        let response = service
            .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
                language: QueryLanguage::Gql as i32,
                command_name: command_name.into(),
                parameters_json: "{}".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        let Some(invoke_agent_command_response::Content::FormattedText(text)) = response.content
        else {
            panic!("expected formatted command response for {command_name}");
        };
        assert!(!text.is_empty());
    }
}

#[tokio::test]
async fn graph_schema_commands_validate_before_requiring_an_active_schema() {
    let service = service_without_schema();

    for (parameters, expected_code) in [
        ("{", tonic::Code::InvalidArgument),
        (r#"{"expand_nodes":"User"}"#, tonic::Code::InvalidArgument),
        ("{}", tonic::Code::Unavailable),
    ] {
        let error = service
            .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
                language: QueryLanguage::Gql as i32,
                command_name: "get_graph_schema".into(),
                parameters_json: parameters.into(),
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), expected_code, "{parameters}");
    }
}

#[tokio::test]
async fn advertised_tools_and_commands_have_valid_parameter_schemas() {
    let service = test_service();
    let tools = service
        .list_tools(authed_request(gql_tools_request()))
        .await
        .unwrap()
        .into_inner();
    let commands = service
        .list_agent_commands(authed_request(ListAgentCommandsRequest {
            language: QueryLanguage::Gql as i32,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();

    for definition in tools.tools.into_iter().chain(commands.commands) {
        let schema: Value = serde_json::from_str(&definition.parameters_json_schema).unwrap();
        assert!(
            jsonschema::validator_for(&schema).is_ok(),
            "{}",
            definition.name
        );
    }
}

#[tokio::test]
async fn removed_query_dsl_command_is_not_found() {
    let error = command_response("get_query_dsl", "{}").await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);

    let error = test_service()
        .list_agent_commands(authed_request(ListAgentCommandsRequest {
            language: QueryLanguage::Gql as i32,
            command_names: vec!["get_query_dsl".into()],
            format: ResponseFormat::Raw as i32,
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
}

#[tokio::test]
async fn discovery_rejects_the_removed_json_language() {
    let service = test_service();
    let json = QueryLanguage::Json as i32;
    let errors = [
        service
            .list_tools(authed_request(ListToolsRequest { language: json }))
            .await
            .unwrap_err(),
        service
            .list_agent_commands(authed_request(ListAgentCommandsRequest::default()))
            .await
            .unwrap_err(),
        service
            .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
                language: json,
                command_name: "get_response_format".into(),
                parameters_json: "{}".into(),
            }))
            .await
            .unwrap_err(),
        service
            .get_query_dsl(authed_request(GetQueryDslRequest::default()))
            .await
            .unwrap_err(),
        service
            .list_named_queries(authed_request(ListNamedQueriesRequest::default()))
            .await
            .unwrap_err(),
    ];
    for error in errors {
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(
            error.message().contains("JSON Query DSL was removed"),
            "{}",
            error.message()
        );
    }
}

#[tokio::test]
async fn response_format_command_returns_the_versioned_schema() {
    let result = command_json("get_response_format", r#"{"format":"raw"}"#).await;
    assert_eq!(result["schema"]["title"], "Orbit unified query response");
    assert_eq!(
        result["version"],
        ToolService::build_response_format_version()
    );

    let response = command_response("get_response_format", "{}").await.unwrap();
    let Some(invoke_agent_command_response::Content::FormattedText(text)) = response.content else {
        panic!("expected formatted response schema");
    };
    assert!(text.starts_with(&format!(
        "ResponseFormat v{} (JSON Schema):\n",
        ToolService::build_response_format_version()
    )));
    assert!(text.contains("Orbit unified query response"));
}

#[tokio::test]
async fn test_base_call_contains_known_domains() {
    let output = graph_schema_text("{}").await;

    assert!(output.contains("core"), "Missing core domain");
    assert!(output.contains("plan"), "Missing plan domain");
    assert!(output.contains("ci"), "Missing ci domain");
}

#[tokio::test]
async fn test_base_call_contains_known_nodes() {
    let output = graph_schema_text("{}").await;

    assert!(output.contains("User"), "Missing User node");
    assert!(output.contains("Project"), "Missing Project node");
    assert!(output.contains("MergeRequest"), "Missing MergeRequest node");
    assert!(output.contains("WorkItem"), "Missing WorkItem node");
}

#[tokio::test]
async fn test_base_call_contains_known_edges() {
    let output = graph_schema_text("{}").await;

    assert!(output.contains("AUTHORED"), "Missing AUTHORED edge");
    assert!(output.contains("CONTAINS"), "Missing CONTAINS edge");
}

#[tokio::test]
async fn test_expand_nodes_shows_properties() {
    let output = graph_schema_text(r#"{"expand_nodes": ["User"]}"#).await;

    assert!(output.contains("props"), "Expanded node should have props");
    assert!(
        output.contains("username"),
        "User should have username property"
    );
    assert!(output.contains("id"), "User should have id property");
}

#[tokio::test]
async fn test_entity_types_alias_shows_properties() {
    let output = graph_schema_text(r#"{"entity_types": ["User"]}"#).await;

    assert!(output.contains("props"), "entity_types should expand props");
    assert!(
        output.contains("username"),
        "User should have username property via entity_types: {output}"
    );
}

#[tokio::test]
async fn test_entity_types_and_expand_nodes_union() {
    let output =
        graph_schema_text(r#"{"expand_nodes": ["User"], "entity_types": ["Project"]}"#).await;

    assert!(
        output.contains("username"),
        "User should be expanded from expand_nodes"
    );
    assert!(
        output.contains("Project,{") || output.contains("path"),
        "Project should be expanded from entity_types: {output}"
    );
}

#[tokio::test]
async fn test_expand_nodes_shows_relationships() {
    let output = graph_schema_text(r#"{"expand_nodes": ["User"]}"#).await;

    assert!(
        output.contains("out") || output.contains("in"),
        "Expanded node should have relationship info"
    );
}

#[tokio::test]
async fn test_property_format_has_type() {
    let output = graph_schema_text(r#"{"expand_nodes": ["User"]}"#).await;

    assert!(
        output.contains("id:int") || output.contains("id:integer"),
        "Properties should include type: {}",
        output
    );
}

#[tokio::test]
async fn graph_schema_keeps_unexpanded_nodes_compact() {
    let result = command_json(
        "get_graph_schema",
        r#"{"format":"raw","expand_nodes":["User"]}"#,
    )
    .await;
    let nodes: Vec<&Value> = result["domains"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|domain| domain["nodes"].as_array().unwrap())
        .collect();

    assert!(nodes.iter().any(|node| node.as_str() == Some("Project")));
    let expanded: Vec<_> = nodes.iter().filter(|node| node.is_object()).collect();
    assert_eq!(expanded.len(), 1);
    assert_eq!(expanded[0]["name"], "User");
    assert!(!expanded[0]["props"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn test_output_is_not_json() {
    let output = graph_schema_text("{}").await;

    assert!(
        !output.starts_with('{'),
        "Output should be TOON format, not JSON"
    );
}

#[tokio::test]
async fn test_expand_all_wildcard() {
    let output = graph_schema_text(r#"{"expand_nodes": ["*"]}"#).await;

    assert!(output.contains("props"), "Wildcard should expand nodes");
    assert!(output.contains("username"), "User should be expanded");
}

#[tokio::test]
async fn schema_rpc_and_command_use_the_supplied_ontology() {
    let service = OrbitServiceImpl::new(
        Arc::new(mock_validator()),
        ActiveSchema::pinned(Arc::new(Ontology::new().with_nodes(["CustomNode"]))),
        test_client(),
        ClusterHealthChecker::default().into_arc(),
        &grpc_defaults(),
        Arc::new(orbit_server_config::AppConfig::embedded_defaults().analytics),
    );
    let response = service
        .get_graph_schema(authed_request(GetGraphSchemaRequest::default()))
        .await
        .unwrap()
        .into_inner();
    let Some(get_graph_schema_response::Content::Structured(schema)) = response.content else {
        panic!("expected structured schema");
    };
    assert_eq!(schema.nodes.len(), 1);
    assert_eq!(schema.nodes[0].name, "CustomNode");

    for format in ["raw", "llm"] {
        let response = service
            .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
                language: QueryLanguage::Gql as i32,
                command_name: "get_graph_schema".into(),
                parameters_json: serde_json::json!({"format": format}).to_string(),
            }))
            .await
            .unwrap()
            .into_inner();
        match response.content.unwrap() {
            invoke_agent_command_response::Content::ResultJson(encoded) => {
                assert_eq!(format, "raw");
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(&encoded).unwrap(),
                    serde_json::json!({
                        "domains": [{"name": "other", "nodes": ["CustomNode"]}],
                        "edges": [],
                    })
                );
            }
            invoke_agent_command_response::Content::FormattedText(text) => {
                assert_eq!(format, "llm");
                assert!(text.contains("CustomNode"));
                assert!(!text.contains("Project"));
            }
        }
    }
}

#[tokio::test]
async fn list_agent_commands_filters_known_command() {
    let service = test_service();
    let response = service
        .list_agent_commands(authed_request(ListAgentCommandsRequest {
            language: QueryLanguage::Gql as i32,
            command_names: vec!["get_response_format".into()],
            format: ResponseFormat::Raw as i32,
        }))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.commands.len(), 1);
    assert_eq!(response.commands[0].name, "get_response_format");
    assert!(!response.commands[0].description.is_empty());
}

#[tokio::test]
async fn list_agent_commands_returns_short_command_descriptions() {
    let service = test_service();
    let response = service
        .list_agent_commands(authed_request(ListAgentCommandsRequest {
            language: QueryLanguage::Gql as i32,
            command_names: vec![],
            format: ResponseFormat::Raw as i32,
        }))
        .await
        .unwrap()
        .into_inner();

    let query_graph = response
        .commands
        .iter()
        .find(|command| command.name == "query_graph")
        .expect("query_graph command should be listed");

    assert!(!query_graph.description.is_empty());
    assert!(!query_graph.description.contains("<toon>"));
    assert!(!query_graph.description.contains("Query DSL Schema"));
}

#[tokio::test]
async fn list_agent_commands_adds_routing_lead_to_query_graph_only() {
    let service = test_service();
    let response = service
        .list_agent_commands(authed_request(ListAgentCommandsRequest {
            language: QueryLanguage::Gql as i32,
            command_names: vec![],
            format: ResponseFormat::Raw as i32,
        }))
        .await
        .unwrap()
        .into_inner();

    let listed = response
        .commands
        .iter()
        .find(|command| command.name == "query_graph")
        .expect("query_graph command should be listed");
    let base = CommandRegistry::get_all_commands()
        .into_iter()
        .find(|command| command.name == "query_graph")
        .expect("query_graph command should be registered");

    assert!(listed.description.starts_with("Use for questions"));
    assert!(listed.description.ends_with(&base.description));
    assert!(!base.description.contains("Use for questions"));
}

#[tokio::test]
async fn list_agent_commands_returns_toon_for_llm_format() {
    let service = test_service();
    let response = service
        .list_agent_commands(authed_request(ListAgentCommandsRequest {
            language: QueryLanguage::Gql as i32,
            command_names: vec!["get_response_format".into()],
            format: ResponseFormat::Llm as i32,
        }))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.commands.len(), 1);
    assert!(response.formatted_text.contains("commands[1]"));
    assert!(
        response
            .formatted_text
            .contains("name: get_response_format")
    );
    assert!(response.formatted_text.contains("input_schema"));
}

#[tokio::test]
async fn list_agent_commands_rejects_unknown_command() {
    let service = test_service();
    let status = service
        .list_agent_commands(authed_request(ListAgentCommandsRequest {
            language: QueryLanguage::Gql as i32,
            command_names: vec!["typo".into()],
            format: ResponseFormat::Raw as i32,
        }))
        .await
        .unwrap_err();

    assert_eq!(status.code(), tonic::Code::NotFound);
    assert!(status.message().contains("typo"));
}

#[tokio::test]
async fn invoke_agent_command_maps_intercepted_command_to_failed_precondition() {
    let service = test_service();
    let status = service
        .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
            language: QueryLanguage::Gql as i32,
            command_name: "query_graph".into(),
            parameters_json: r#"{"query":"MATCH (u:User {id: 1}) RETURN u"}"#.into(),
        }))
        .await
        .unwrap_err();

    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
}

#[tokio::test]
async fn invoke_agent_command_preserves_raw_and_llm_content_shapes() {
    let service = test_service();
    let raw = service
        .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
            language: QueryLanguage::Gql as i32,
            command_name: "get_response_format".into(),
            parameters_json: r#"{"format":"raw"}"#.into(),
        }))
        .await
        .unwrap()
        .into_inner();

    let Some(invoke_agent_command_response::Content::ResultJson(json)) = raw.content else {
        panic!("expected raw command result JSON");
    };
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(
        parsed.get("version").and_then(serde_json::Value::as_str),
        Some(ToolService::build_response_format_version().as_str())
    );

    let llm = service
        .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
            language: QueryLanguage::Gql as i32,
            command_name: "get_response_format".into(),
            parameters_json: "{}".into(),
        }))
        .await
        .unwrap()
        .into_inner();

    let Some(invoke_agent_command_response::Content::FormattedText(text)) = llm.content else {
        panic!("expected LLM command result text");
    };
    assert!(text.contains("ResponseFormat v"));
}

#[tokio::test]
async fn list_tools_inlines_the_command_catalog_only_for_dws_callers() {
    let service = test_service();
    let mut descriptions = Vec::new();
    for source_type in [SourceType::Dws, SourceType::Mcp] {
        let tools = service
            .list_tools(authed_request_from(gql_tools_request(), 1, source_type))
            .await
            .unwrap()
            .into_inner();
        let list_commands = tools
            .tools
            .into_iter()
            .find(|tool| tool.name == "list_commands")
            .unwrap();
        descriptions.push(list_commands.description);
    }

    assert!(descriptions[0].contains("\"name\":\"query_graph\""));
    assert!(descriptions[0].contains("(User)-[:AUTHORED]->("));
    assert!(!descriptions[1].contains("\"name\":\"query_graph\""));
    assert!(!descriptions[1].contains("Graph relationships"));
}

#[tokio::test]
async fn get_orbit_skill_lists_skills_in_llm_and_raw_formats() {
    let service = test_service();
    let llm = service
        .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
            language: QueryLanguage::Gql as i32,
            command_name: "get_orbit_skill".into(),
            parameters_json: "{}".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let Some(invoke_agent_command_response::Content::FormattedText(text)) = llm.content else {
        panic!("expected formatted skills list");
    };
    assert!(text.contains("skills["));
    assert!(text.contains("orbit,"));
    assert!(text.contains("orbit-package-registry"));
    assert!(!text.contains("orbit-start"));

    let raw = service
        .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
            language: QueryLanguage::Gql as i32,
            command_name: "get_orbit_skill".into(),
            parameters_json: r#"{"format":"raw"}"#.into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let Some(invoke_agent_command_response::Content::ResultJson(encoded)) = raw.content else {
        panic!("expected raw skills json");
    };
    let parsed: Value = serde_json::from_str(&encoded).unwrap();
    let skills = parsed["skills"].as_array().unwrap();
    let orbit = skills.iter().find(|s| s["name"] == "orbit").unwrap();
    assert!(!orbit["version"].as_str().unwrap().is_empty());
    assert!(!skills.iter().any(|s| s["name"] == "orbit-start"));
}

#[tokio::test]
async fn get_orbit_skill_reads_manifest_and_reference_files() {
    let service = test_service();
    let manifest = service
        .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
            language: QueryLanguage::Gql as i32,
            command_name: "get_orbit_skill".into(),
            parameters_json: r#"{"name":"orbit"}"#.into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let Some(invoke_agent_command_response::Content::FormattedText(text)) = manifest.content else {
        panic!("expected formatted skill manifest");
    };
    assert!(text.starts_with("MCP caller note:"));
    assert!(text.contains("CALL db.schema()"));
    assert!(text.contains("Common pitfalls"));
    assert!(!text.contains("<!-- orbit:include "));
    assert!(!text.contains("references/local/cli.md"));
    assert!(!text.contains("## Managed CLI"));
    assert!(!text.contains("## Prerequisites"));
    assert!(text.contains("Available files in `orbit`"));
    assert!(text.contains("references/gql.md"));

    let reference = service
        .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
            language: QueryLanguage::Gql as i32,
            command_name: "get_orbit_skill".into(),
            parameters_json: r#"{"name":"orbit","path":"references/gql.md","format":"raw"}"#.into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let Some(invoke_agent_command_response::Content::ResultJson(encoded)) = reference.content
    else {
        panic!("expected raw reference json");
    };
    let parsed: Value = serde_json::from_str(&encoded).unwrap();
    assert_eq!(parsed["name"], "orbit");
    assert_eq!(parsed["path"], "references/gql.md");
    assert!(!parsed["content"].as_str().unwrap().is_empty());
    assert!(
        parsed["available_paths"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p == "references/gql.md")
    );

    for alias in [
        "./references/gql.md",
        "references/gql.md#troubleshooting",
        "./references/gql.md#troubleshooting",
    ] {
        let aliased =
            service
                .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
                    language: QueryLanguage::Gql as i32,
                    command_name: "get_orbit_skill".into(),
                    parameters_json:
                        serde_json::json!({"name": "orbit", "path": alias, "format": "raw"})
                            .to_string(),
                }))
                .await
                .unwrap()
                .into_inner();
        let Some(invoke_agent_command_response::Content::ResultJson(encoded)) = aliased.content
        else {
            panic!("expected raw reference json for {alias}");
        };
        let parsed: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(parsed["path"], "references/gql.md", "{alias}");
    }
}

#[tokio::test]
async fn get_orbit_skill_validates_arguments_and_unknown_targets() {
    let service = test_service();

    let path_without_name = service
        .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
            language: QueryLanguage::Gql as i32,
            command_name: "get_orbit_skill".into(),
            parameters_json: r#"{"path":"references/gql.md"}"#.into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(path_without_name.code(), tonic::Code::InvalidArgument);
    assert!(path_without_name.message().contains("path requires name"));

    for name in ["does-not-exist", "orbit-start"] {
        let unknown_skill = service
            .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
                language: QueryLanguage::Gql as i32,
                command_name: "get_orbit_skill".into(),
                parameters_json: serde_json::json!({"name": name}).to_string(),
            }))
            .await
            .unwrap_err();
        assert_eq!(unknown_skill.code(), tonic::Code::NotFound, "{name}");
        let (_, known) = unknown_skill
            .message()
            .split_once("Known skills:")
            .expect("error should list known skills");
        assert!(!known.contains("orbit-start"), "{name}: {known}");
    }

    let unknown_path = service
        .invoke_agent_command(authed_request(InvokeAgentCommandRequest {
            language: QueryLanguage::Gql as i32,
            command_name: "get_orbit_skill".into(),
            parameters_json: r#"{"name":"orbit","path":"references/missing.md"}"#.into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(unknown_path.code(), tonic::Code::NotFound);
    assert!(unknown_path.message().contains("Available files"));
}
