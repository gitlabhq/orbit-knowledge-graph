use code_graph_incremental::config::{MODULES, PIPELINE};
use code_graph_incremental::frontend::{for_language, project::ProjectTree};
use code_graph_incremental::language::SupportLang;
use rule_engine::{Engine, Error, PipelineSource};

type R<T> = Result<T, Error>;

/// The shipped modules and one test language module per entry, `one`,
/// `two`, ..., each read by a source of its own.
fn load_langs(langs: &[&str]) -> R<Engine> {
    load_with(PIPELINE, langs)
}

fn load_with(pipeline: &str, langs: &[&str]) -> R<Engine> {
    const NAMES: [&str; 2] = ["one", "two"];
    let mut modules = MODULES.to_vec();
    for (yaml, name) in langs.iter().zip(NAMES) {
        let head = format!(
            "module:\n  name: {name}\n  layer: languages\n  applies: {{ language: {name} }}\n"
        );
        let path: &'static str = Box::leak(format!("{name}.yaml").into_boxed_str());
        modules.push((path, Box::leak((head + yaml).into_boxed_str())));
    }
    let rules = PipelineSource {
        pipeline: Box::leak(pipeline.to_owned().into_boxed_str()),
        modules: Box::leak(modules.into_boxed_slice()),
    };
    let builder = code_graph_incremental::modules::mount(Engine::builder())
        .rules(rules)
        .source(Box::new(ProjectTree::default()), None);
    NAMES[..langs.len()]
        .iter()
        .fold(builder, |builder, name| {
            builder.source(for_language(SupportLang::Python), Some(name))
        })
        .build()
}

fn load_error(langs: &[&str]) -> String {
    load_langs(langs).err().expect("the rules fail to load").0
}

const CALLS_LOCAL: &str = "
define:
  shout(ROOT): '$ROOT | file'
  keyed(ROOT): \"select(project, '(__dir)' by shout($ROOT), $ROOT)\"
stages:
  canonicalize:
    - stage: normalize
      rewrite:
        - '(source_file)': '(__name @$ROOT | shout)'
";

#[test]
fn a_language_local_definition_is_callable_from_its_rules_and_select_keys() {
    load_langs(&[CALLS_LOCAL]).expect("the local loads");
}

#[test]
fn another_languages_rules_cannot_call_a_local_definition() {
    let other = "
stages:
  canonicalize:
    - stage: normalize
      rewrite:
        - '(source_file)': '(__name @$ROOT | shout)'
";
    let error = load_error(&[CALLS_LOCAL, other]);
    assert!(error.contains("no definition or function"), "{error}");
}

#[test]
fn two_languages_of_one_engine_defining_one_name_fail_to_load() {
    let first = "define:\n  shout(ROOT): '$ROOT'\n";
    let second = "define:\n  shout(ROOT): '$ROOT | read'\n";
    let error = load_error(&[first, second]);
    assert!(
        error.contains("define shout: one defines it already"),
        "{error}"
    );
}

#[test]
fn languages_of_one_engine_join_list_data_only_when_it_says_extend() {
    let roots = |extend: bool| {
        let value = match extend {
            true => "{ extend: true, items: [src] }",
            false => "[src]",
        };
        format!("data:\n  source_roots: {value}\n")
    };
    let error = load_error(&[&roots(false), &roots(false)]);
    assert!(
        error.contains("data source_roots: one and two set it in one layer"),
        "{error}"
    );
    load_langs(&[&roots(true), &roots(true)]).expect("extended lists join");
}

#[test]
fn a_local_named_like_a_shared_definition_keeps_the_shared_arity() {
    let redefinition = "define:\n  override parent(ROOT, EXTRA): '$ROOT'\n";
    let error = load_error(&[redefinition]);
    assert!(error.contains("parent takes 1 parameters"), "{error}");
}

#[test]
fn a_parse_after_the_trees_freeze_fails_to_load() {
    let late = "
stages:
  display:
    - stage: embed
      rewrite:
        - '(source_file)': 'parse($ROOT, @$ROOT)'
";
    let pipeline = PIPELINE.replace(
        "  - { name: project,",
        "  - { name: late, walks: [files] }\n  - { name: project,",
    );
    let late = late.replace("display", "late");
    let error = load_with(&pipeline, &[&late])
        .err()
        .expect("the parse fails to load")
        .0;
    assert_eq!(
        error,
        "phase late builds or parses trees after phase link froze them"
    );
    let error = load_error(&[&late.replace("late", "display")]);
    assert_eq!(
        error,
        "phase display: builds or parses trees, so it reads no other tree set"
    );
}

#[test]
fn replacing_a_stage_or_definition_needs_override() {
    let stage = "stages:\n  display:\n    - stage: language\n";
    let error = load_error(&[stage]);
    assert!(
        error.ends_with(
            "stage language: display has it already; say `override: true` to replace it"
        ),
        "{error}"
    );
    load_langs(&["stages:\n  display:\n    - stage: language\n      override: true\n"])
        .expect("an override loads");
    let define = load_error(&["define:\n  parent(ROOT): '$ROOT'\n"]);
    assert!(
        define.contains("define parent: define defines it already; say `override parent`"),
        "{define}"
    );
    let nothing = load_error(&["define:\n  override nothing(ROOT): '$ROOT'\n"]);
    assert!(
        nothing.ends_with("define nothing: overrides no definition"),
        "{nothing}"
    );
}

#[test]
fn a_stage_placed_by_a_missing_stage_or_an_import_cycle_fails_to_load() {
    let placed = load_error(&["stages:\n  display:\n    - stage: mine\n      before: nope\n"]);
    assert!(
        placed.ends_with("stage mine: names nope, which no earlier stage is"),
        "{placed}"
    );
    let cycle = load_error(&["  imports: [two]\n", "  imports: [one]\n"]);
    assert!(
        cycle.contains("imports cycle: one -> two -> one"),
        "{cycle}"
    );
}

fn rewrite_error(rule: &str, value: &str) -> String {
    let yaml = format!(
        "stages:\n  canonicalize:\n    - stage: s\n      rewrite:\n        - '{rule}': '{value}'\n"
    );
    load_error(&[&yaml])
}

#[test]
fn name_errors_give_the_column_in_the_string_before_them() {
    let guard = rewrite_error("(source_file) when $Y", "(__name @$ROOT)");
    assert!(
        guard.ends_with("\"(source_file) when $Y\": at 19: unknown capture $Y"),
        "{guard}"
    );
    let call = rewrite_error("(source_file) when nope($ROOT)", "(__name @$ROOT)");
    assert!(
        call.ends_with(": at 19: no definition or function nope"),
        "{call}"
    );
    let template = rewrite_error("(source_file)", "(__name @$Z)");
    assert!(
        template.ends_with("\"(__name @$Z)\": at 8: unknown capture $Z"),
        "{template}"
    );
    let define = load_error(&["define:\n  f(ROOT): '$ROOT | nope'\n"]);
    assert!(
        define.ends_with("define f: \"$ROOT | nope\": at 8: no definition or function nope"),
        "{define}"
    );
}
