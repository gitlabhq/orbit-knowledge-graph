use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;

use anyhow::Result;
use duckdb_client::{i64_column, sql_lit, string_column};

use super::dead::count_identifiers;
use super::git::commit_files;
use super::graph::{CALLS_CTE, DEFINITIONS_CTE, Graph, module_of, test_code};

#[derive(Debug, Clone)]
pub(super) struct ModuleEdge {
    pub(super) from: String,
    pub(super) to: String,
    pub(super) refs: usize,
    pub(super) example: String,
    pub(super) targets: BTreeSet<String>,
}

/// A definition that could move to break a cycle: `into` is the only module
/// that uses it, so moving it there removes the `into -> from` dependency.
/// It only says the dependency goes away: what the definition itself uses may
/// still point back into `from`.
#[derive(Debug, Clone)]
pub(super) struct Move {
    pub(super) definition: String,
    pub(super) from: String,
    pub(super) into: String,
}

#[derive(Debug, Clone)]
pub(super) struct Cycle {
    pub(super) modules: Vec<String>,
    pub(super) edges: Vec<ModuleEdge>,
    pub(super) moves: Vec<Move>,
}

pub(super) struct Dependencies {
    pub(super) files: BTreeMap<(String, String), FileEdge>,
    pub(super) cycles: Vec<Cycle>,
}

#[derive(Debug, Clone)]
pub(super) struct FileEdge {
    pub(super) refs: usize,
    pub(super) example: String,
}

pub(super) fn dependencies(graph: &Graph, depth: Option<usize>) -> Result<Dependencies> {
    let sql = format!(
        "WITH {DEFINITIONS_CTE}, {CALLS_CTE},
dep AS (
  SELECT s.file_path AS sf, s.fqn AS sname, s.start_line AS sl, t.file_path AS tf, t.fqn AS tname
  FROM c JOIN d s ON s.id = c.source_id JOIN d t ON t.id = c.target_id
  UNION ALL
  SELECT imp.file_path, '', imp.start_line, t.file_path, t.fqn
  FROM imp JOIN d t ON t.id = imp.target_id
  WHERE NOT EXISTS (
    SELECT 1 FROM d m
    WHERE m.file_path = imp.file_path
      AND imp.start_line BETWEEN m.start_line AND m.end_line
      AND {in_test}
  )
)
SELECT sf, sname, CAST(sl AS BIGINT) AS sl, tf, tname
FROM dep WHERE sf <> tf AND NOT {} AND NOT {}
ORDER BY sf, sl, tf, tname",
        test_code("sf", "sname"),
        test_code("tf", "tname"),
        in_test = test_code("m.file_path", "m.fqn")
    );
    let batches = graph.query(&sql)?;
    let sfs = string_column(&batches, "sf");
    let snames = string_column(&batches, "sname");
    let sls = i64_column(&batches, "sl");
    let tfs = string_column(&batches, "tf");
    let tnames = string_column(&batches, "tname");

    let mut edges: BTreeMap<(String, String), ModuleEdge> = BTreeMap::new();
    let mut files: BTreeMap<(String, String), FileEdge> = BTreeMap::new();
    for i in 0..sfs.len() {
        let example = || match snames[i].as_str() {
            "" => format!("imports {}  ({}:{})", tnames[i], sfs[i], sls[i]),
            source => format!("{source} -> {}  ({}:{})", tnames[i], sfs[i], sls[i]),
        };
        files
            .entry((sfs[i].clone(), tfs[i].clone()))
            .or_insert_with(|| FileEdge {
                refs: 0,
                example: example(),
            });
        let file_edge = files
            .get_mut(&(sfs[i].clone(), tfs[i].clone()))
            .expect("just inserted");
        file_edge.refs += 1;
        let from = module_of(&sfs[i], depth);
        let to = module_of(&tfs[i], depth);
        if from == to {
            continue;
        }
        let edge = edges
            .entry((from.clone(), to.clone()))
            .or_insert_with(|| ModuleEdge {
                from,
                to,
                refs: 0,
                example: example(),
                targets: BTreeSet::new(),
            });
        edge.refs += 1;
        edge.targets.insert(tnames[i].clone());
    }

    let nodes: Vec<String> = edges
        .keys()
        .flat_map(|(from, to)| [from.clone(), to.clone()])
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let index: HashMap<&str, usize> = nodes
        .iter()
        .enumerate()
        .map(|(i, name)| (name.as_str(), i))
        .collect();
    let mut adjacency = vec![Vec::new(); nodes.len()];
    for (from, to) in edges.keys() {
        adjacency[index[from.as_str()]].push(index[to.as_str()]);
    }

    let mut cycles: Vec<Cycle> = strongly_connected(&adjacency)
        .into_iter()
        .filter(|component| component.len() > 1)
        .map(|component| {
            let members: BTreeSet<&str> = component.iter().map(|&i| nodes[i].as_str()).collect();
            let mut inner: Vec<ModuleEdge> = edges
                .values()
                .filter(|edge| {
                    members.contains(edge.from.as_str()) && members.contains(edge.to.as_str())
                })
                .cloned()
                .collect();
            inner.sort_by(|a, b| a.refs.cmp(&b.refs).then(a.from.cmp(&b.from)));
            Cycle {
                modules: members.into_iter().map(String::from).collect(),
                edges: inner,
                moves: Vec::new(),
            }
        })
        .collect();
    cycles.sort_by(|a, b| {
        b.modules
            .len()
            .cmp(&a.modules.len())
            .then(a.modules.cmp(&b.modules))
    });
    Ok(Dependencies { files, cycles })
}

/// For each cycle edge `a -> b`, the definitions in `b` that `a` uses and
/// that nothing outside `a` uses. Moving all of them into `a` removes the
/// edge. Edges that need the fewest moves come first.
pub(super) fn cycle_moves(
    edges: &[ModuleEdge],
    users: &HashMap<String, (String, BTreeSet<String>)>,
) -> Vec<Move> {
    let mut best: Option<Vec<Move>> = None;
    for edge in edges {
        let moves: Option<Vec<Move>> = edge
            .targets
            .iter()
            .map(|definition| {
                let (home, used_by) = users.get(definition)?;
                (home == &edge.to && used_by.len() == 1 && used_by.contains(&edge.from)).then(
                    || Move {
                        definition: definition.clone(),
                        from: edge.to.clone(),
                        into: edge.from.clone(),
                    },
                )
            })
            .collect();
        if let Some(moves) = moves
            && best
                .as_ref()
                .is_none_or(|current| moves.len() < current.len())
        {
            best = Some(moves);
        }
    }
    best.unwrap_or_default()
}

/// Keeps a move hint only when the graph's view of who uses a definition is
/// complete enough to trust: the definition's name appears in the commit's
/// files no more often than the graph shows it (its own definitions plus the
/// edges it counted). An unresolved use elsewhere voids the hint.
pub(super) fn confirm_moves(
    mut cycles: Vec<Cycle>,
    graph: &Graph,
    repo: &Path,
    depth: Option<usize>,
) -> Result<Vec<Cycle>> {
    let targets: BTreeSet<&str> = cycles
        .iter()
        .flat_map(|cycle| cycle.edges.iter())
        .flat_map(|edge| edge.targets.iter().map(String::as_str))
        .collect();
    if targets.is_empty() {
        return Ok(cycles);
    }
    let fqn_list = targets
        .iter()
        .map(|fqn| sql_lit(fqn))
        .collect::<Vec<_>>()
        .join(", ");
    let users_sql = format!(
        "WITH {DEFINITIONS_CTE}, {CALLS_CTE}
SELECT t.fqn AS target, t.file_path AS home, s.file_path AS caller
FROM c JOIN d s ON s.id = c.source_id JOIN d t ON t.id = c.target_id
WHERE t.fqn IN ({fqn_list}) AND s.id <> t.id
UNION ALL
SELECT t.fqn, t.file_path, i.file_path
FROM gl_edge e
JOIN gl_imported_symbol i ON i.id = e.source_id AND i.project_id = ?1 AND i.commit_sha = ?2
JOIN d t ON t.id = e.target_id
WHERE e.relationship_kind = 'IMPORTS' AND t.fqn IN ({fqn_list})
UNION ALL
SELECT t.fqn, t.file_path, f.path
FROM gl_edge e
JOIN gl_file f ON f.id = e.source_id AND f.project_id = ?1 AND f.commit_sha = ?2
JOIN d t ON t.id = e.target_id
WHERE e.relationship_kind = 'CALLS' AND e.source_kind = 'File' AND e.target_kind = 'Definition'
  AND t.fqn IN ({fqn_list})"
    );
    let user_batches = graph.query(&users_sql)?;
    let target_col = string_column(&user_batches, "target");
    let home_col = string_column(&user_batches, "home");
    let caller_col = string_column(&user_batches, "caller");
    let mut users: HashMap<String, (String, BTreeSet<String>)> = HashMap::new();
    for i in 0..target_col.len() {
        let home = module_of(&home_col[i], depth);
        let caller = module_of(&caller_col[i], depth);
        let entry = users
            .entry(target_col[i].clone())
            .or_insert_with(|| (home.clone(), BTreeSet::new()));
        if entry.0 != home {
            entry.1.insert(home);
        }
        entry.1.insert(caller);
    }
    for cycle in &mut cycles {
        cycle.moves = cycle_moves(&cycle.edges, &users);
    }
    let names: HashSet<String> = cycles
        .iter()
        .flat_map(|cycle| cycle.moves.iter())
        .map(|m| leaf(&m.definition).to_string())
        .collect();
    if names.is_empty() {
        return Ok(cycles);
    }
    let wanted: HashSet<&str> = names.iter().map(String::as_str).collect();
    let commit = graph.params[1].as_str().unwrap_or("HEAD").to_string();
    let mentions = count_identifiers(&commit_files(repo, &commit)?, &wanted);
    let list = names
        .iter()
        .map(|n| sql_lit(n))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "WITH {DEFINITIONS_CTE}, {CALLS_CTE}
SELECT d.name, CAST(count(DISTINCT d.id) AS BIGINT) AS defs,
       CAST((SELECT count(*) FROM gl_edge e JOIN d u ON u.id = e.target_id
             WHERE u.name = d.name AND e.relationship_kind IN ('CALLS', 'EXTENDS', 'IMPORTS')) AS BIGINT) AS uses
FROM d WHERE d.name IN ({list}) GROUP BY d.name"
    );
    let batches = graph.query(&sql)?;
    let known: HashMap<String, i64> = string_column(&batches, "name")
        .into_iter()
        .zip(i64_column(&batches, "defs"))
        .zip(i64_column(&batches, "uses"))
        .map(|((name, defs), uses)| (name, defs + uses))
        .collect();
    for cycle in &mut cycles {
        let complete = cycle.moves.iter().all(|m| {
            let name = leaf(&m.definition);
            mentions.get(name).copied().unwrap_or(0) as i64 <= known.get(name).copied().unwrap_or(0)
        });
        if !complete {
            cycle.moves.clear();
        }
    }
    Ok(cycles)
}

pub(super) fn leaf(fqn: &str) -> &str {
    fqn.rsplit([':', '.', '#', '/'])
        .find(|part| !part.is_empty())
        .unwrap_or(fqn)
}

pub(super) fn strongly_connected(adjacency: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let n = adjacency.len();
    let mut index: Vec<Option<usize>> = vec![None; n];
    let mut low = vec![0; n];
    let mut on_stack = vec![false; n];
    let mut stack = Vec::new();
    let mut next = 0;
    let mut components = Vec::new();
    for root in 0..n {
        if index[root].is_some() {
            continue;
        }
        index[root] = Some(next);
        low[root] = next;
        next += 1;
        stack.push(root);
        on_stack[root] = true;
        let mut work: Vec<(usize, usize)> = vec![(root, 0)];
        while let Some(&(node, child)) = work.last() {
            if let Some(&target) = adjacency[node].get(child) {
                work.last_mut().expect("work is not empty").1 += 1;
                match index[target] {
                    None => {
                        index[target] = Some(next);
                        low[target] = next;
                        next += 1;
                        stack.push(target);
                        on_stack[target] = true;
                        work.push((target, 0));
                    }
                    Some(seen) if on_stack[target] => low[node] = low[node].min(seen),
                    Some(_) => {}
                }
                continue;
            }
            work.pop();
            if let Some(&(parent, _)) = work.last() {
                low[parent] = low[parent].min(low[node]);
            }
            if Some(low[node]) == index[node] {
                let mut component = Vec::new();
                while let Some(member) = stack.pop() {
                    on_stack[member] = false;
                    component.push(member);
                    if member == node {
                        break;
                    }
                }
                components.push(component);
            }
        }
    }
    components
}

pub(super) fn file_edges(
    files: &BTreeMap<(String, String), FileEdge>,
) -> impl Iterator<Item = (&str, &str, usize, &str)> {
    files
        .iter()
        .map(|((from, to), edge)| (from.as_str(), to.as_str(), edge.refs, edge.example.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cyclic(adjacency: &[Vec<usize>]) -> Vec<Vec<usize>> {
        let mut components: Vec<Vec<usize>> = strongly_connected(adjacency)
            .into_iter()
            .map(|mut component| {
                component.sort();
                component
            })
            .filter(|component| component.len() > 1)
            .collect();
        components.sort();
        components
    }

    #[test]
    fn tarjan_finds_cycles_and_skips_dags() {
        let adjacency = vec![vec![1], vec![2], vec![0, 3], vec![4], vec![]];
        assert_eq!(cyclic(&adjacency), vec![vec![0, 1, 2]]);
    }

    #[test]
    fn tarjan_handles_self_loops_and_two_cycles() {
        let adjacency = vec![vec![0, 1], vec![0], vec![3], vec![2]];
        assert_eq!(cyclic(&adjacency), vec![vec![0, 1], vec![2, 3]]);
    }

    fn edge(from: &str, to: &str, targets: &[&str]) -> ModuleEdge {
        ModuleEdge {
            from: from.to_string(),
            to: to.to_string(),
            refs: targets.len(),
            example: String::new(),
            targets: targets.iter().map(|t| t.to_string()).collect(),
        }
    }

    #[test]
    fn a_definition_used_only_across_the_edge_can_move() {
        let users: HashMap<String, (String, BTreeSet<String>)> = [
            ("socket::BACKLOG_MOST", ("socket", &["kinds"][..])),
            ("socket::listen", ("socket", &["kinds", "app"][..])),
            ("kinds::Stream::new", ("kinds", &["socket"][..])),
        ]
        .into_iter()
        .map(|(def, (home, used_by))| {
            (
                def.to_string(),
                (
                    home.to_string(),
                    used_by.iter().map(|u| u.to_string()).collect(),
                ),
            )
        })
        .collect();
        let moves = cycle_moves(
            &[
                edge("kinds", "socket", &["socket::BACKLOG_MOST"]),
                edge("socket", "kinds", &["kinds::Stream::new"]),
            ],
            &users,
        );
        assert_eq!(moves.len(), 1);
        assert_eq!(moves[0].definition, "socket::BACKLOG_MOST");
        assert_eq!(
            (moves[0].from.as_str(), moves[0].into.as_str()),
            ("socket", "kinds")
        );
        let shared = cycle_moves(&[edge("kinds", "socket", &["socket::listen"])], &users);
        assert!(shared.is_empty());
    }
}
