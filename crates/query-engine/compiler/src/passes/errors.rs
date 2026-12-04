use ontology::errors::format_candidate_list;

/// Render a JSON Schema validation error into an actionable message.
///
/// jsonschema's own `Display` truncates enum rejections to three candidates
/// and renders `oneOf` rejections as opaque prose, both of which leave an agent
/// guessing the valid values. Reading the structured `ValidationErrorKind`
/// recovers the full allowlist instead.
pub(crate) fn format_schema_error(
    error: &jsonschema::ValidationError<'_>,
    schema: &serde_json::Value,
) -> String {
    let path = error.instance_path().to_string();

    if let Some((instance, options)) = extract_enum_options(error) {
        return format_enum_rejection(&instance, options, &path);
    }

    let instance = error.instance().to_string();

    if is_group_by_path(error.instance_path()) {
        return format_group_by_hint(&instance, &path);
    }

    if let Some(description) = one_of_description(error, schema) {
        return if path.is_empty() {
            description.to_string()
        } else {
            format!(
                "invalid value at {path}: {}",
                description.trim_end_matches('.')
            )
        };
    }

    format!("{} at {path}", error.masked())
}

fn one_of_description<'s>(
    error: &jsonschema::ValidationError<'_>,
    schema: &'s serde_json::Value,
) -> Option<&'s str> {
    use jsonschema::error::ValidationErrorKind;

    if !matches!(error.kind(), ValidationErrorKind::OneOfNotValid { .. }) {
        return None;
    }
    let keyword = error.schema_path().to_string();
    let parent = keyword.strip_suffix("/oneOf")?;
    schema.pointer(parent)?.get("description")?.as_str()
}

fn extract_enum_options<'a>(
    error: &'a jsonschema::ValidationError<'a>,
) -> Option<(String, &'a serde_json::Value)> {
    use jsonschema::error::ValidationErrorKind;

    match error.kind() {
        ValidationErrorKind::Enum { options } => Some((error.instance().to_string(), options)),
        ValidationErrorKind::PropertyNames { error: inner } => match inner.kind() {
            ValidationErrorKind::Enum { options } => Some((inner.instance().to_string(), options)),
            _ => None,
        },
        ValidationErrorKind::OneOfNotValid { context } => {
            let options = find_inner_enum_options(context)?;
            Some((error.instance().to_string(), options))
        }
        _ => None,
    }
}

fn format_group_by_hint(instance: &str, path: &str) -> String {
    format!(
        "{instance} is not a valid group_by entry at {path}. \
         Expected shapes: \"<node-id>\" (group by node), \
         \"<node-id>.<property>\" (group by property), or \
         {{\"key\": \"<node-id>.<property>\", \"truncate\"?: \"<unit>\", \"as\"?: \"<name>\"}}",
    )
}

fn format_enum_rejection(instance: &str, options: &serde_json::Value, path: &str) -> String {
    let candidates = options
        .as_array()
        .map(|opts| format_candidates(opts))
        .unwrap_or_default();
    format!("{instance} is not an allowed value{candidates} at {path}")
}

fn find_inner_enum_options<'a>(
    context: &'a [Vec<jsonschema::ValidationError<'a>>],
) -> Option<&'a serde_json::Value> {
    use jsonschema::error::ValidationErrorKind;

    for branch in context {
        for err in branch {
            match err.kind() {
                ValidationErrorKind::Enum { options } => return Some(options),
                ValidationErrorKind::OneOfNotValid { context: inner }
                | ValidationErrorKind::AnyOf { context: inner } => {
                    if let Some(found) = find_inner_enum_options(inner) {
                        return Some(found);
                    }
                }
                _ => {}
            }
        }
    }
    None
}

fn format_candidates(options: &[serde_json::Value]) -> String {
    use std::collections::HashSet;

    if options.is_empty() {
        return String::new();
    }

    let mut seen = HashSet::new();
    let unique: Vec<String> = options
        .iter()
        .map(|v| match v {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        })
        .filter(|c| seen.insert(c.clone()))
        .collect();

    format_candidate_list("values", &unique)
}

fn is_group_by_path(path: &jsonschema::paths::Location) -> bool {
    use jsonschema::paths::LocationSegment;
    let mut segments = path.into_iter();
    matches!(
        (segments.next(), segments.next(), segments.next()),
        (
            Some(LocationSegment::Property(key)),
            Some(LocationSegment::Index(_)),
            None,
        ) if key.as_ref() == "group_by"
    )
}
