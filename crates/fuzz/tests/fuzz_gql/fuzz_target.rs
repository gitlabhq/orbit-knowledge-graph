use bolero::check;
use compiler::{Frontend, Ontology, SecurityContext, compile_model};
use query_data_model::ClickHouseDataModel;
use std::str::from_utf8;
use std::sync::{Arc, OnceLock};

fn model() -> &'static Arc<ClickHouseDataModel> {
    static MODEL: OnceLock<Arc<ClickHouseDataModel>> = OnceLock::new();
    MODEL.get_or_init(|| {
        compiler::data_model::clickhouse(
            Arc::new(Ontology::load_embedded().expect("load embedded ontology")),
            orbit_server_config::AppConfig::embedded_defaults().query,
        )
        .expect("derive data model")
    })
}

fn ctx() -> &'static SecurityContext {
    static CTX: OnceLock<SecurityContext> = OnceLock::new();
    CTX.get_or_init(|| SecurityContext::new(1, vec!["1/".into()]).expect("test ctx"))
}

fn main() {
    check!().for_each(|input: &[u8]| {
        if let Ok(s) = from_utf8(input)
            && let Err(error) = compile_model(s, Frontend::Gql, model(), Some(ctx()))
        {
            assert!(error.is_client_safe(), "{s:?}\n{error}");
        }
    });
}
