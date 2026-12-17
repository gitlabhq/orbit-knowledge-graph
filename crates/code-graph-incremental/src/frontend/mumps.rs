use std::collections::{HashMap, HashSet};

use orbit_utils::markdown::LineIndex;
use tree_vm::ext::{TreeBuilder, Vocab};

struct CallSite {
    routine: Option<String>,
    routine_span: (usize, usize),
    target: String,
    target_span: (usize, usize),
    span: (usize, usize),
}

struct RoutineDef {
    name: String,
    name_span: (usize, usize),
    params: Vec<(String, usize, usize)>,
    has_params: bool,
    start: usize,
    end: usize,
    has_code: bool,
    calls: Vec<CallSite>,
}

fn file_stem(path: &str) -> &str {
    let base = path.rsplit('/').next().unwrap_or(path);
    base.rsplit_once('.').map_or(base, |(s, _)| s)
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'%'
}

fn is_ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric()
}

fn parse_label_name(bytes: &[u8], start: usize) -> Option<usize> {
    if start >= bytes.len() {
        return None;
    }
    if is_ident_start(bytes[start]) {
        let mut i = start + 1;
        while i < bytes.len() && is_ident_cont(bytes[i]) {
            i += 1;
        }
        Some(i)
    } else if bytes[start].is_ascii_digit() {
        let mut i = start + 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        Some(i)
    } else {
        None
    }
}

fn parse_routine_name(bytes: &[u8], start: usize) -> Option<usize> {
    if start >= bytes.len() || !is_ident_start(bytes[start]) {
        return None;
    }
    let mut i = start + 1;
    while i < bytes.len() && is_ident_cont(bytes[i]) {
        i += 1;
    }
    Some(i)
}

fn skip_string(bytes: &[u8], mut i: usize) -> usize {
    i += 1;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

fn scan_balanced_token(bytes: &[u8], mut i: usize) -> usize {
    let mut depth: usize = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => i = skip_string(bytes, i),
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            b' ' | b'\t' | b';' if depth == 0 => break,
            _ => i += 1,
        }
    }
    i
}

fn find_matching_paren(bytes: &[u8], open: usize) -> usize {
    let mut i = open + 1;
    let mut depth: usize = 1;
    while i < bytes.len() && depth > 0 {
        match bytes[i] {
            b'"' => i = skip_string(bytes, i),
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    i
}

fn record_global(
    name: &str,
    start: usize,
    end: usize,
    globals: &mut Vec<(String, usize, usize)>,
    seen_globals: &mut HashSet<String>,
) {
    if seen_globals.insert(name.to_string()) {
        globals.push((name.to_string(), start, end));
    }
}

fn record_call(
    site: CallSite,
    stem: &str,
    calls: &mut Vec<CallSite>,
    imports: &mut Vec<(String, usize, usize)>,
    seen_imports: &mut HashSet<String>,
) {
    let mut site = site;
    if let Some(ref rtn) = site.routine {
        if rtn == stem {
            site.routine = None;
        } else if seen_imports.insert(rtn.clone()) {
            imports.push((rtn.clone(), site.routine_span.0, site.routine_span.1));
        }
    }
    calls.push(site);
}

fn scan_expr(
    source: &str,
    base: usize,
    bytes: &[u8],
    stem: &str,
    calls: &mut Vec<CallSite>,
    imports: &mut Vec<(String, usize, usize)>,
    seen_imports: &mut HashSet<String>,
    globals: &mut Vec<(String, usize, usize)>,
    seen_globals: &mut HashSet<String>,
) {
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => i = skip_string(bytes, i),
            b'$' if i + 1 < bytes.len() && bytes[i + 1] == b'$' => {
                let call_start = i;
                let mut p = i + 2;
                let mut label: Option<(&str, usize, usize)> = None;
                let mut routine: Option<(&str, usize, usize)> = None;
                if p < bytes.len() && bytes[p] != b'^' {
                    if let Some(end) = parse_label_name(bytes, p) {
                        label = Some((&source[base + p..base + end], base + p, base + end));
                        p = end;
                    }
                }
                if p < bytes.len() && bytes[p] == b'^' {
                    let rstart = p + 1;
                    if let Some(rend) = parse_routine_name(bytes, rstart) {
                        routine = Some((
                            &source[base + rstart..base + rend],
                            base + rstart,
                            base + rend,
                        ));
                        p = rend;
                    }
                }
                let call_end = base + p;
                match (label, routine) {
                    (Some((lbl, ls, le)), Some((rtn, rs, re))) => {
                        record_call(
                            CallSite {
                                routine: Some(rtn.to_string()),
                                routine_span: (rs, re),
                                target: lbl.to_string(),
                                target_span: (ls, le),
                                span: (base + call_start, call_end),
                            },
                            stem,
                            calls,
                            imports,
                            seen_imports,
                        );
                    }
                    (None, Some((rtn, rs, re))) => {
                        record_call(
                            CallSite {
                                routine: Some(rtn.to_string()),
                                routine_span: (rs, re),
                                target: rtn.to_string(),
                                target_span: (rs, re),
                                span: (base + call_start, call_end),
                            },
                            stem,
                            calls,
                            imports,
                            seen_imports,
                        );
                    }
                    (Some((lbl, ls, le)), None) => {
                        record_call(
                            CallSite {
                                routine: None,
                                routine_span: (ls, le),
                                target: lbl.to_string(),
                                target_span: (ls, le),
                                span: (base + call_start, call_end),
                            },
                            stem,
                            calls,
                            imports,
                            seen_imports,
                        );
                    }
                    (None, None) => {}
                }
                i = p.max(i + 2);
            }
            b'$' if i + 2 < bytes.len() => {
                let rest = &bytes[i + 1..];
                let skip_text =
                    if rest.len() >= 2 && (rest[0] == b'T' || rest[0] == b't') && rest[1] == b'(' {
                        Some(i + 2)
                    } else if rest.len() >= 5
                        && rest[..4].eq_ignore_ascii_case(b"TEXT")
                        && rest[4] == b'('
                    {
                        Some(i + 5)
                    } else {
                        None
                    };
                if let Some(open) = skip_text {
                    i = find_matching_paren(bytes, open);
                } else {
                    i += 1;
                }
            }
            b'^' => {
                let prev_ok = i == 0
                    || (!bytes[i - 1].is_ascii_alphanumeric()
                        && bytes[i - 1] != b'%'
                        && bytes[i - 1] != b'$');
                if prev_ok {
                    let mut rstart = i + 1;
                    if rstart < bytes.len() && bytes[rstart] == b'|' {
                        rstart += 1;
                        while rstart < bytes.len() && bytes[rstart] != b'|' {
                            if bytes[rstart] == b'"' {
                                rstart = skip_string(bytes, rstart);
                            } else {
                                rstart += 1;
                            }
                        }
                        if rstart < bytes.len() {
                            rstart += 1;
                        }
                    } else if rstart < bytes.len() && bytes[rstart] == b'[' {
                        rstart += 1;
                        while rstart < bytes.len() && bytes[rstart] != b']' {
                            if bytes[rstart] == b'"' {
                                rstart = skip_string(bytes, rstart);
                            } else {
                                rstart += 1;
                            }
                        }
                        if rstart < bytes.len() {
                            rstart += 1;
                        }
                    }
                    if let Some(rend) = parse_routine_name(bytes, rstart) {
                        let mut gname = String::with_capacity(1 + rend - rstart);
                        gname.push('^');
                        gname.push_str(&source[base + rstart..base + rend]);
                        record_global(&gname, base + i, base + rend, globals, seen_globals);
                        i = rend;
                        continue;
                    }
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
}

fn split_top_level(bytes: &[u8], sep: u8) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut i = 0;
    let mut depth: usize = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => i = skip_string(bytes, i),
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            b if b == sep && depth == 0 => {
                out.push((start, i));
                start = i + 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    out.push((start, bytes.len()));
    out
}

fn parse_entryref_arg(
    source: &str,
    base: usize,
    bytes: &[u8],
    stem: &str,
    calls: &mut Vec<CallSite>,
    imports: &mut Vec<(String, usize, usize)>,
    seen_imports: &mut HashSet<String>,
    globals: &mut Vec<(String, usize, usize)>,
    seen_globals: &mut HashSet<String>,
) {
    let parts = split_top_level(bytes, b':');
    let (target_s, target_e) = parts[0];
    for &(ps, pe) in &parts[1..] {
        scan_expr(
            source,
            base + ps,
            &bytes[ps..pe],
            stem,
            calls,
            imports,
            seen_imports,
            globals,
            seen_globals,
        );
    }
    let tb = &bytes[target_s..target_e];
    let tbase = base + target_s;
    if tb.is_empty() || tb[0] == b'@' {
        scan_expr(
            source,
            tbase,
            tb,
            stem,
            calls,
            imports,
            seen_imports,
            globals,
            seen_globals,
        );
        return;
    }

    let mut p = 0;
    let mut label: Option<(&str, usize, usize)> = None;
    let mut routine: Option<(&str, usize, usize)> = None;
    if tb[p] != b'^' && tb[p] != b'+' {
        if let Some(end) = parse_label_name(tb, p) {
            label = Some((&source[tbase + p..tbase + end], tbase + p, tbase + end));
            p = end;
        }
    }
    if p < tb.len() && tb[p] == b'+' {
        let off_start = p + 1;
        let mut q = off_start;
        let mut depth: usize = 0;
        while q < tb.len() {
            match tb[q] {
                b'"' => q = skip_string(tb, q),
                b'(' => {
                    depth += 1;
                    q += 1;
                }
                b')' => {
                    depth = depth.saturating_sub(1);
                    q += 1;
                }
                b'^' if depth == 0 => break,
                _ => q += 1,
            }
        }
        scan_expr(
            source,
            tbase + off_start,
            &tb[off_start..q],
            stem,
            calls,
            imports,
            seen_imports,
            globals,
            seen_globals,
        );
        p = q;
    }
    if p < tb.len() && tb[p] == b'^' {
        let mut rstart = p + 1;
        if rstart < tb.len() && tb[rstart] == b'|' {
            rstart += 1;
            while rstart < tb.len() && tb[rstart] != b'|' {
                if tb[rstart] == b'"' {
                    rstart = skip_string(tb, rstart);
                } else {
                    rstart += 1;
                }
            }
            if rstart < tb.len() {
                rstart += 1;
            }
        }
        if let Some(rend) = parse_routine_name(tb, rstart) {
            routine = Some((
                &source[tbase + rstart..tbase + rend],
                tbase + rstart,
                tbase + rend,
            ));
            p = rend;
        }
    }
    let call_end = tbase + p;
    if p < tb.len() && tb[p] == b'(' {
        let close = find_matching_paren(tb, p);
        let inner_end = close.saturating_sub(1).max(p + 1);
        scan_expr(
            source,
            tbase + p + 1,
            &tb[p + 1..inner_end],
            stem,
            calls,
            imports,
            seen_imports,
            globals,
            seen_globals,
        );
    }

    match (label, routine) {
        (Some((lbl, ls, le)), Some((rtn, rs, re))) => {
            record_call(
                CallSite {
                    routine: Some(rtn.to_string()),
                    routine_span: (rs, re),
                    target: lbl.to_string(),
                    target_span: (ls, le),
                    span: (tbase, call_end),
                },
                stem,
                calls,
                imports,
                seen_imports,
            );
        }
        (None, Some((rtn, rs, re))) => {
            record_call(
                CallSite {
                    routine: Some(rtn.to_string()),
                    routine_span: (rs, re),
                    target: rtn.to_string(),
                    target_span: (rs, re),
                    span: (tbase, call_end),
                },
                stem,
                calls,
                imports,
                seen_imports,
            );
        }
        (Some((lbl, ls, le)), None) => {
            record_call(
                CallSite {
                    routine: None,
                    routine_span: (ls, le),
                    target: lbl.to_string(),
                    target_span: (ls, le),
                    span: (tbase, call_end),
                },
                stem,
                calls,
                imports,
                seen_imports,
            );
        }
        (None, None) => {}
    }
}

fn scan_commands(
    source: &str,
    base: usize,
    bytes: &[u8],
    stem: &str,
    calls: &mut Vec<CallSite>,
    imports: &mut Vec<(String, usize, usize)>,
    seen_imports: &mut HashSet<String>,
    globals: &mut Vec<(String, usize, usize)>,
    seen_globals: &mut HashSet<String>,
) -> bool {
    let mut i = 0;
    while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t' || bytes[i] == b'.') {
        i += 1;
    }
    if i >= bytes.len() || bytes[i] == b';' {
        return false;
    }
    let mut found_code = false;
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t') {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] == b';' {
            break;
        }
        found_code = true;
        let cmd_start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        if i == cmd_start {
            let next = scan_balanced_token(bytes, i);
            let next = next.max(i + 1);
            scan_expr(
                source,
                base + i,
                &bytes[i..next],
                stem,
                calls,
                imports,
                seen_imports,
                globals,
                seen_globals,
            );
            i = next;
            continue;
        }
        let cmd = &source[base + cmd_start..base + i];
        if i < bytes.len() && bytes[i] == b':' {
            let pc_start = i + 1;
            let pc_end = scan_balanced_token(bytes, pc_start);
            scan_expr(
                source,
                base + pc_start,
                &bytes[pc_start..pc_end],
                stem,
                calls,
                imports,
                seen_imports,
                globals,
                seen_globals,
            );
            i = pc_end;
        }
        if i >= bytes.len() || bytes[i] == b';' {
            break;
        }
        if cmd.eq_ignore_ascii_case("E") || cmd.eq_ignore_ascii_case("ELSE") {
            continue;
        }
        let is_argumentless = if bytes[i] == b' ' || bytes[i] == b'\t' {
            i + 1 >= bytes.len()
                || bytes[i + 1] == b' '
                || bytes[i + 1] == b'\t'
                || bytes[i + 1] == b';'
        } else {
            false
        };
        if is_argumentless {
            continue;
        }
        if bytes[i] == b' ' || bytes[i] == b'\t' {
            i += 1;
        }
        let arg_start = i;
        let arg_end = scan_balanced_token(bytes, arg_start);
        let arg_bytes = &bytes[arg_start..arg_end];
        if cmd.eq_ignore_ascii_case("D")
            || cmd.eq_ignore_ascii_case("DO")
            || cmd.eq_ignore_ascii_case("G")
            || cmd.eq_ignore_ascii_case("GOTO")
            || cmd.eq_ignore_ascii_case("J")
            || cmd.eq_ignore_ascii_case("JOB")
        {
            for (es, ee) in split_top_level(arg_bytes, b',') {
                parse_entryref_arg(
                    source,
                    base + arg_start + es,
                    &arg_bytes[es..ee],
                    stem,
                    calls,
                    imports,
                    seen_imports,
                    globals,
                    seen_globals,
                );
            }
        } else {
            scan_expr(
                source,
                base + arg_start,
                arg_bytes,
                stem,
                calls,
                imports,
                seen_imports,
                globals,
                seen_globals,
            );
        }
        i = arg_end;
    }
    found_code
}

fn parse_params(source: &str, base: usize, bytes: &[u8]) -> (Vec<(String, usize, usize)>, usize) {
    let close = find_matching_paren(bytes, 0);
    let inner_end = close.saturating_sub(1).max(1);
    let mut params = Vec::new();
    for (ps, pe) in split_top_level(&bytes[1..inner_end], b',') {
        let s = 1 + ps;
        let e = 1 + pe;
        let raw = source[base + s..base + e].trim();
        if !raw.is_empty() {
            let trimmed_s = base
                + s
                + (source[base + s..base + e].len()
                    - source[base + s..base + e].trim_start().len());
            params.push((raw.to_string(), trimmed_s, trimmed_s + raw.len()));
        }
    }
    (params, close)
}

pub fn parse(source: &str, lang: Vocab<'_>, label: &str) -> TreeBuilder {
    let lines = LineIndex::new(source);
    let node = |kind, sym, start, end| super::spanned(&lines, source, kind, sym, start, end);
    let stem = file_stem(label);

    let mut routines: Vec<RoutineDef> = Vec::new();
    let mut imports: Vec<(String, usize, usize)> = Vec::new();
    let mut seen_imports: HashSet<String> = HashSet::new();
    let mut globals: Vec<(String, usize, usize)> = Vec::new();
    let mut seen_globals: HashSet<String> = HashSet::new();

    let mut offset = 0usize;
    let src_bytes = source.as_bytes();
    while offset < src_bytes.len() {
        let line_start = offset;
        while offset < src_bytes.len() && src_bytes[offset] != b'\n' {
            offset += 1;
        }
        let raw_end = offset;
        if offset < src_bytes.len() && src_bytes[offset] == b'\n' {
            offset += 1;
        }
        let line_end = if raw_end > line_start && src_bytes[raw_end - 1] == b'\r' {
            raw_end - 1
        } else {
            raw_end
        };
        let lb = &src_bytes[line_start..line_end];
        if lb.is_empty() {
            continue;
        }

        let mut body_offset = 0usize;
        if let Some(name_end) = parse_label_name(lb, 0) {
            let mut after = name_end;
            let mut params = Vec::new();
            let mut has_params = false;
            if after < lb.len() && lb[after] == b'(' {
                has_params = true;
                let (p, consumed) = parse_params(source, line_start + after, &lb[after..]);
                params = p;
                after += consumed;
            }
            if after == lb.len() || matches!(lb[after], b' ' | b'\t' | b';') {
                let name = source[line_start..line_start + name_end].to_string();
                routines.push(RoutineDef {
                    name,
                    name_span: (line_start, line_start + name_end),
                    params,
                    has_params,
                    start: line_start,
                    end: line_end,
                    has_code: false,
                    calls: Vec::new(),
                });
                body_offset = after;
            }
        }

        if routines.is_empty() && !lb.iter().all(|b| matches!(b, b' ' | b'\t')) && lb[0] != b';' {
            routines.push(RoutineDef {
                name: stem.to_string(),
                name_span: (line_start, line_end.min(line_start + 1)),
                params: Vec::new(),
                has_params: false,
                start: line_start,
                end: line_end,
                has_code: false,
                calls: Vec::new(),
            });
        }

        if let Some(cur) = routines.last_mut() {
            cur.end = line_end;
            if body_offset < lb.len() {
                let has_code = scan_commands(
                    source,
                    line_start + body_offset,
                    &lb[body_offset..],
                    stem,
                    &mut cur.calls,
                    &mut imports,
                    &mut seen_imports,
                    &mut globals,
                    &mut seen_globals,
                );
                if has_code {
                    cur.has_code = true;
                }
            }
        }
    }

    for idx in 0..routines.len().saturating_sub(1) {
        if !routines[idx].has_code && !routines[idx + 1].has_params {
            let next_name = routines[idx + 1].name.clone();
            let span = routines[idx].name_span;
            routines[idx].calls.push(CallSite {
                routine: None,
                routine_span: span,
                target: next_name,
                target_span: span,
                span,
            });
        }
    }

    let program = lang.kind("mumps_program");
    let k_import = lang.kind("mumps_import");
    let k_global = lang.kind("mumps_global");
    let k_routine = lang.kind("mumps_routine");
    let k_label = lang.kind("mumps_label");
    let k_param = lang.kind("mumps_param");
    let k_local_call = lang.kind("mumps_local_call");
    let k_ext_call = lang.kind("mumps_ext_call");
    let k_routine_ref = lang.kind("mumps_routine_ref");
    let k_target = lang.kind("mumps_target");

    let mut tree = TreeBuilder::new(
        1 + imports.len() + globals.len() + routines.len() * 4,
        node(program, lang.sym(label), 0, source.len()),
        label,
        source,
    );
    let root = tree.root();

    for (rtn, s, e) in imports {
        tree.node(root, node(k_import, lang.sym(&rtn), s, e));
    }

    let mut global_map: HashMap<String, (usize, usize)> = HashMap::new();
    for (g, s, e) in globals {
        global_map.entry(g).or_insert((s, e));
    }
    let mut sorted_globals: Vec<_> = global_map.into_iter().collect();
    sorted_globals.sort_by_key(|(_, (s, _))| *s);
    for (g, (s, e)) in sorted_globals {
        tree.node(root, node(k_global, lang.sym(&g), s, e));
    }

    for r in routines {
        let r_id = tree.node(root, node(k_routine, 0, r.start, r.end));
        tree.node(
            r_id,
            node(k_label, lang.sym(&r.name), r.name_span.0, r.name_span.1),
        );
        for (p, ps, pe) in r.params {
            tree.node(r_id, node(k_param, lang.sym(&p), ps, pe));
        }
        for c in r.calls {
            match c.routine {
                Some(rtn) => {
                    let cid = tree.node(r_id, node(k_ext_call, 0, c.span.0, c.span.1));
                    tree.node(
                        cid,
                        node(
                            k_routine_ref,
                            lang.sym(&rtn),
                            c.routine_span.0,
                            c.routine_span.1,
                        ),
                    );
                    tree.node(
                        cid,
                        node(
                            k_target,
                            lang.sym(&c.target),
                            c.target_span.0,
                            c.target_span.1,
                        ),
                    );
                }
                None => {
                    let cid = tree.node(r_id, node(k_local_call, 0, c.span.0, c.span.1));
                    tree.node(
                        cid,
                        node(
                            k_target,
                            lang.sym(&c.target),
                            c.target_span.0,
                            c.target_span.1,
                        ),
                    );
                }
            }
        }
    }

    tree
}
