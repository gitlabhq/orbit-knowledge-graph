use crate::engine::program::{Cases, Match, Pipeline};

fn matcher(m: Option<&Match>) -> String {
    m.map_or_else(String::new, |m| {
        format!(
            "{:?} {} {:?} {:?} {:?} {:?}",
            m.pat, m.depth, m.kinds, m.slots, m.edge, m.lang
        )
    })
}

fn cases(c: &Cases, out: &mut Vec<String>) {
    for (at, (m, guard, value)) in c.items.iter().enumerate() {
        out.push(format!(
            "case {} stop {} | {} | {guard:?} | {value:?}",
            c.group(at as u16),
            c.stops[at],
            matcher(m.as_ref())
        ));
    }
}

fn base_name(name: &str) -> &str {
    name.split(" (").next().unwrap_or(name)
}

fn dump(p: &Pipeline, frontends: &[usize], family: usize) -> Vec<String> {
    let mut out = vec![format!("frontends {frontends:?} family {family}")];
    out.push(format!("hooks {:?}", p.hooks));
    out.push(format!("settings {:?}", p.settings));
    out.push(format!(
        "rows {:?}",
        p.rows
            .iter()
            .map(|r| (&r.name, &r.values))
            .collect::<Vec<_>>()
    ));
    for d in p.phases[0].defs.iter() {
        out.push(format!("def {} {}", base_name(&d.name), d.slots));
        cases(&d.cases, &mut out);
    }
    for i in p.phases[0].indexers.iter() {
        out.push(format!(
            "index {} {} {} {:?}",
            i.id,
            i.label,
            matcher(Some(&i.at)),
            i.key
        ));
    }
    for phase in &p.phases {
        let shadows: Vec<String> = phase
            .shadows
            .iter()
            .map(|s| {
                let mut v: Vec<_> = s.iter().map(|(a, b)| format!("{a:?}->{b:?}")).collect();
                v.sort();
                v.join(",")
            })
            .collect();
        out.push(format!(
            "phase {} {:?} {:?} {:?} {:?} {:?} {} {:?}",
            phase.name,
            phase.modules,
            phase.deps,
            shadows,
            phase.by_lang,
            phase.mounted_by_lang,
            phase.index_count,
            phase.data
        ));
        for pass in &phase.passes {
            out.push(format!(
                "pass {} {} {} {:?}",
                pass.slots, pass.post, pass.repeat, pass.tag_keys
            ));
            cases(&pass.cases, &mut out);
            for t in &pass.templates {
                out.push(format!(
                    "template {} {} {:?} {:?} {:?} {:?}",
                    t.case, t.replace, t.tpl, t.unique, t.tags, t.tag_on
                ));
            }
        }
    }
    out
}

#[test]
fn every_family_compiles_as_the_old_loader_did() {
    let dir = std::path::Path::new("/tmp/layers/golden");
    let write = std::env::var_os("WRITE_GOLDEN").is_some();
    std::fs::create_dir_all(dir).unwrap();
    let mut families: Vec<&str> = crate::language::all_languages()
        .map(|(l, _)| l.family())
        .collect();
    families.sort_unstable();
    families.dedup();
    let (mut lines, mut differ) = (0, Vec::new());
    for family in families {
        let lang = crate::language::SupportLang::from_family(family).unwrap();
        let engine = crate::engine::Engine::family(lang).build().unwrap();
        let rules: Vec<usize> = engine.frontends.iter().map(|m| m.rules).collect();
        let text = dump(&engine.pipeline, &rules, engine.family_rules).join("\n");
        let path = dir.join(family);
        if write {
            std::fs::write(&path, &text).unwrap();
            continue;
        }
        let old = std::fs::read_to_string(&path).unwrap();
        lines += old.lines().count();
        if old != text {
            std::fs::write(dir.join(format!("{family}.new")), &text).unwrap();
            differ.push(family);
        }
    }
    eprintln!("compared {lines} lines");
    assert!(differ.is_empty(), "differ: {differ:?}");
}
