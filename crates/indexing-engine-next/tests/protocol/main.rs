mod cluster;

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cluster::{
    Bounds, SMALL_CLUSTER, SMALL_CLUSTER_WITH_DUPLICATE, SMALL_CLUSTER_WITH_NATS_WIPE,
    SMALL_CLUSTER_WITH_TWO_TASKS, StateGraph, explore_graph, read_spec_graph,
};
use indexing_engine_next::lease::{Claim, Fence, HeldLease, HolderId, Lease, LeaseRules, Renewal};
use indexing_engine_next::task::TaskId;
use indexing_engine_next::versioned::{Revision, Versioned};
use uuid::Uuid;

const SMALL_CLUSTERS: [(&str, Bounds); 4] = [
    ("no_nats_faults", SMALL_CLUSTER),
    ("two_tasks", SMALL_CLUSTER_WITH_TWO_TASKS),
    ("nats_wipe", SMALL_CLUSTER_WITH_NATS_WIPE),
    ("duplicate", SMALL_CLUSTER_WITH_DUPLICATE),
];

const RULES: LeaseRules = LeaseRules {
    ttl: Duration::from_secs(60),
    renew_every: Duration::from_secs(20),
    skew_margin: Duration::from_secs(5),
};

fn at(secs: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(secs)
}

fn task(n: u128) -> TaskId {
    TaskId::new(Uuid::from_u128(n))
}

fn holder(name: &str) -> HolderId {
    HolderId::new(name)
}

fn held_by(name: &str, expires_at: u64, revision: u64) -> Versioned<Lease> {
    held_with_fence(name, expires_at, Fence::new(1), revision)
}

fn held_with_fence(name: &str, expires_at: u64, fence: Fence, revision: u64) -> Versioned<Lease> {
    Versioned {
        value: Some(Lease::Held(HeldLease {
            holder: holder(name),
            expires_at: at(expires_at),
            fence,
        })),
        revision: Revision(revision),
    }
}

fn released(fence: Fence, revision: u64) -> Versioned<Lease> {
    Versioned {
        value: Some(Lease::Released { fence }),
        revision: Revision(revision),
    }
}

fn fence_of(lease: Option<HeldLease>) -> Option<Fence> {
    lease.map(|lease| lease.fence)
}

fn compare_with_spec(name: &str, bounds: Bounds, spec_graph: &Path) {
    let none = HashSet::new();
    let (code, _) = explore_graph(bounds, &none);
    let spec = read_spec_graph(spec_graph, &none).graph;
    if code.initial == spec.initial && code.states == spec.states && code.steps == spec.steps {
        println!(
            "{name}: the code and the spec have the same {} states and {} steps",
            code.states.len(),
            code.steps.len()
        );
        return;
    }

    let code_only: HashSet<_> = code
        .states
        .difference(&spec.states)
        .copied()
        .take(3)
        .collect();
    let spec_only: HashSet<_> = spec
        .states
        .difference(&code.states)
        .copied()
        .take(3)
        .collect();
    let (_, code_examples) = explore_graph(bounds, &code_only);
    let spec_examples = read_spec_graph(spec_graph, &spec_only).labels;
    panic!(
        "{name}: the code and the spec differ\n{}\nonly the code reaches:\n{}\nonly the spec reaches:\n{}",
        describe_difference(&code, &spec),
        code_examples.join("\n\n"),
        spec_examples.into_values().collect::<Vec<_>>().join("\n\n"),
    );
}

fn describe_difference(code: &StateGraph, spec: &StateGraph) -> String {
    format!(
        "initial states: code {} spec {}, states: code {} spec {} (only code {}, only spec {}), steps: code {} spec {} (only code {}, only spec {})",
        code.initial.len(),
        spec.initial.len(),
        code.states.len(),
        spec.states.len(),
        code.states.difference(&spec.states).count(),
        spec.states.difference(&code.states).count(),
        code.steps.len(),
        spec.steps.len(),
        code.steps.difference(&spec.steps).count(),
        spec.steps.difference(&code.steps).count(),
    )
}

#[test]
fn an_expired_lease_is_free_only_after_the_skew_margin() {
    let claim = Claim::new(holder("p2"), task(1));
    let entry = held_by("p1", 100, 7);

    assert_eq!(claim.lease_if_free(&RULES, &entry, at(104)), None);
    assert_eq!(
        claim.lease_if_free(&RULES, &entry, at(105)),
        Some(HeldLease {
            holder: holder("p2"),
            expires_at: at(165),
            fence: Fence::new(105_000_000),
        })
    );
}

#[test]
fn a_key_with_no_lease_gets_its_fence_from_the_local_clock() {
    let claim = Claim::new(holder("p1"), task(1));
    let empty = Versioned {
        value: None,
        revision: Revision(0),
    };

    let lease = claim.lease_if_free(&RULES, &empty, at(10));

    assert_eq!(fence_of(lease), Some(Fence::new(10_000_000)));
}

#[test]
fn a_fence_rises_above_the_last_one_when_the_local_clock_is_behind() {
    let claim = Claim::new(holder("p2"), task(1));

    let after_release = claim.lease_if_free(&RULES, &released(Fence::new(50_000_000), 4), at(10));
    let after_expiry = claim.lease_if_free(
        &RULES,
        &held_with_fence("p1", 100, Fence::new(200_000_000), 4),
        at(105),
    );

    assert_eq!(fence_of(after_release), Some(Fence::new(50_000_001)));
    assert_eq!(fence_of(after_expiry), Some(Fence::new(200_000_001)));
}

#[test]
fn a_renewal_and_a_release_keep_the_fence_of_the_run() {
    let claim = Claim::new(holder("p1"), task(1));
    let lease = claim
        .lease_if_free(&RULES, &released(Fence::new(7), 3), at(10))
        .unwrap();
    let hold = claim.into_hold(&RULES, &lease, Revision(4), at(10));
    let current = held_with_fence("p1", 70, hold.fence(), 4);

    let Renewal::Extend(renewed) = hold.build_renewal(&RULES, &current, at(30)) else {
        panic!("the holder of the current lease renews it");
    };

    assert_eq!(hold.fence(), Fence::new(10_000_000));
    assert_eq!(renewed.fence, hold.fence());
    assert_eq!(
        hold.build_release(),
        Lease::Released {
            fence: hold.fence()
        }
    );
}

#[test]
fn a_renewal_moves_the_revision_that_the_holder_saw() {
    let claim = Claim::new(holder("p1"), task(1));
    let lease = claim
        .lease_if_free(&RULES, &held_by("p0", 0, 3), at(10))
        .unwrap();
    let mut hold = claim.into_hold(&RULES, &lease, Revision(4), at(10));

    let current = held_with_fence("p1", 70, hold.fence(), 4);
    let renewal = hold.build_renewal(&RULES, &current, at(30));
    let Renewal::Extend(renewed) = renewal else {
        panic!("the holder of the current lease renews it");
    };
    assert_eq!(hold.seen_revision(), Revision(4));
    hold.record_renewal(&RULES, &renewed, Revision(5), at(30));

    assert_eq!(hold.seen_revision(), Revision(5));
}

#[test]
fn a_renewal_is_lost_once_another_holder_took_the_lease() {
    let claim = Claim::new(holder("p1"), task(1));
    let lease = claim
        .lease_if_free(&RULES, &held_by("p0", 0, 3), at(10))
        .unwrap();
    let hold = claim.into_hold(&RULES, &lease, Revision(4), at(10));

    assert_eq!(
        hold.build_renewal(&RULES, &held_by("p2", 200, 5), at(90)),
        Renewal::Lost
    );
    assert!(!hold.still_holds(&held_by("p2", 200, 5)));
    assert!(hold.still_holds(&held_with_fence("p1", 70, hold.fence(), 4)));
}

#[test]
fn a_renewal_is_lost_once_the_same_holder_took_the_lease_again_for_another_run() {
    let claim = Claim::new(holder("p1"), task(1));
    let lease = claim
        .lease_if_free(&RULES, &held_by("p0", 0, 3), at(10))
        .unwrap();
    let hold = claim.into_hold(&RULES, &lease, Revision(4), at(10));

    assert_eq!(
        hold.build_renewal(&RULES, &held_by("p1", 200, 6), at(90)),
        Renewal::Lost
    );
    assert!(!hold.still_holds(&held_by("p1", 200, 6)));

    let after_wipe = held_with_fence("p1", 200, Fence::new(90_000_000), 4);
    assert_eq!(
        hold.build_renewal(&RULES, &after_wipe, at(90)),
        Renewal::Lost
    );
    assert!(!hold.still_holds(&after_wipe));
}

#[test]
fn every_state_of_a_small_cluster_keeps_the_rules() {
    let (graph, _) = explore_graph(SMALL_CLUSTER, &HashSet::new());
    assert_eq!(graph.initial.len(), 4);
    assert!(graph.states.len() > graph.initial.len());
}

#[test]
#[ignore = "needs the state graphs that TLC dumps; mise run spec:engine:code writes them and runs this test"]
fn every_state_and_step_of_the_small_clusters_matches_the_spec() {
    let graphs = PathBuf::from(
        std::env::var("ENGINE_SPEC_TLC_GRAPHS")
            .expect("ENGINE_SPEC_TLC_GRAPHS names the folder of the TLC graphs"),
    );
    let only = std::env::var("ENGINE_SPEC_CLUSTER").ok();
    let clusters: Vec<_> = SMALL_CLUSTERS
        .into_iter()
        .filter(|(name, _)| only.as_deref().is_none_or(|only| only == *name))
        .collect();
    assert!(
        !clusters.is_empty(),
        "ENGINE_SPEC_CLUSTER names no small cluster"
    );

    std::thread::scope(|scope| {
        for (name, bounds) in clusters {
            let spec_graph = graphs.join(format!("{name}.dot"));
            scope.spawn(move || compare_with_spec(name, bounds, &spec_graph));
        }
    });
}
