pub mod compile;
mod expr;
pub mod lang;

#[cfg(test)]
mod equality {
    use crate::engine::program::{Cases, Match, Pipeline};
    use crate::intern::Lang;

    fn matcher(m: Option<&Match>) -> String {
        m.map_or_else(String::new, |m| {
            format!(
                "{:?} {} {:?} {:?} {:?}",
                m.pat, m.depth, m.kinds, m.slots, m.edge
            )
        })
    }

    /// Cases equal but for their language, one per language, as one; the
    /// old parsers copied a pattern per language when its text held a `%`.
    fn collapse(lines: Vec<String>) -> (Vec<String>, usize) {
        let mut out: Vec<String> = Vec::new();
        let mut copies = 0;
        for line in lines {
            match out.last_mut() {
                Some(last) if *last == line && line.contains(" one | ") => {
                    *last = line.replacen(" one | ", " all | ", 1);
                    copies += 1;
                }
                _ => out.push(line),
            }
        }
        (out, copies)
    }

    fn cases(c: &Cases, out: &mut Vec<String>) {
        for (at, (m, guard, value)) in c.items.iter().enumerate() {
            let lang = m.as_ref().and_then(|m| m.lang);
            out.push(format!(
                "case {} stop {} {} | {} | {guard:?} | {value:?}",
                c.group(at as u16),
                c.stops[at],
                lang.map_or("all", |_| "one"),
                matcher(m.as_ref())
            ));
        }
    }

    fn dump(p: &Pipeline) -> (Vec<String>, usize) {
        let mut out = Vec::new();
        let mut rules = 0;
        let defs = &p.phases[0].defs;
        for d in defs.iter() {
            out.push(format!("def {} {}", d.name, d.slots));
            rules += d.cases.items.len();
            cases(&d.cases, &mut out);
        }
        for i in p.phases[0].indexers.iter() {
            rules += 1;
            out.push(format!(
                "index {} {} {} {:?}",
                i.id,
                i.label,
                matcher(Some(&i.at)),
                i.key
            ));
        }
        for phase in &p.phases {
            let mut shadows: Vec<String> = phase
                .shadows
                .iter()
                .map(|s| {
                    let mut v: Vec<_> = s.iter().map(|(a, b)| format!("{a:?}->{b:?}")).collect();
                    v.sort();
                    v.join(",")
                })
                .collect();
            shadows.sort();
            out.push(format!(
                "phase {} {:?} {:?} {:?} {:?} {:?} {}",
                phase.name,
                phase.modules,
                phase.deps,
                shadows,
                phase.by_lang,
                phase.region_by_lang,
                phase.index_count
            ));
            for pass in &phase.passes {
                out.push(format!(
                    "pass {} {} {} {:?}",
                    pass.slots, pass.post, pass.repeat, pass.tag_keys
                ));
                rules += pass.cases.items.len();
                cases(&pass.cases, &mut out);
                for t in &pass.templates {
                    out.push(format!(
                        "template {} {} {:?} {:?} {:?} {:?}",
                        t.case, t.replace, t.tpl, t.unique, t.tags, t.tag_on
                    ));
                }
            }
        }
        (out, rules)
    }

    #[test]
    fn the_grammar_compiles_every_rule_file_as_the_old_parsers_did() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/langs");
        let mut files: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        files.sort();
        let (mut compared, mut differ, mut copies) = (0, 0, 0);
        let mut strings = std::collections::HashSet::new();
        for path in files {
            let yaml = std::fs::read_to_string(&path).unwrap();
            let langs = [Some(yaml.as_str())];
            let old_sources = super::lang::Sources {
                pipeline: crate::config::PIPELINE,
                rules: crate::config::RULES,
                libs: crate::config::LIBS,
                langs: &langs,
                family: &[0],
            };
            let new_sources = crate::engine::read::Sources {
                pipeline: crate::config::PIPELINE,
                rules: crate::config::RULES,
                libs: crate::config::LIBS,
                langs: &langs,
                family: &[0],
            };
            let program = crate::engine::read::program(&new_sources).unwrap();
            for file in std::iter::once(&program.shared).chain(program.langs[..1].iter().flatten())
            {
                for d in &file.defs {
                    match &d.body {
                        crate::engine::spec::DefBody::Expr(e) => {
                            strings.insert(format!("{} {} {e:?}", d.origin, d.name));
                        }
                        crate::engine::spec::DefBody::Cases(cases) => {
                            for (r, e) in cases {
                                strings.insert(format!("{} {} {} {e:?}", d.origin, d.name, r.src));
                            }
                        }
                    }
                }
                for section in file.phases.values().flatten() {
                    match &section.rules {
                        crate::engine::spec::Rules::Rewrites(pairs) => pairs.iter().for_each(|p| {
                            strings.insert(format!("{} {} {:?}", p.origin, p.rule.src, p.value));
                        }),
                        crate::engine::spec::Rules::Group(pairs) => pairs.iter().for_each(|p| {
                            strings.insert(format!("{} {} {:?}", p.origin, p.rule.src, p.value));
                        }),
                    }
                }
            }
            let lang = Lang::default();
            let old = Pipeline::load_old(&lang, &old_sources, crate::modules::ALL);
            let new = Pipeline::load(&lang, &new_sources, crate::modules::ALL);
            let (old, new) = match (old, new) {
                (Ok(o), Ok(n)) => (o, n),
                (o, n) => panic!("{}: old {:?} new {:?}", path.display(), o.err(), n.err()),
            };
            let ((old, rules), (new, _)) = (dump(&old), dump(&new));
            let ((old, a), (new, b)) = (collapse(old), collapse(new));
            copies += a - b;
            compared += rules;
            if old.len() != new.len() {
                differ += 1;
                eprintln!(
                    "{}: {} lines old, {} new",
                    path.display(),
                    old.len(),
                    new.len()
                );
            }
            for (o, n) in old.iter().zip(&new) {
                if o != n {
                    differ += 1;
                    if differ < 20 {
                        eprintln!("{}:\n  old {o}\n  new {n}", path.display());
                    }
                }
            }
        }
        eprintln!("{} rule strings", strings.len());
        eprintln!(
            "compared {compared} compiled rules, {differ} differences, {copies} per-language copies dropped"
        );
        assert_eq!(differ, 0);
    }
}
