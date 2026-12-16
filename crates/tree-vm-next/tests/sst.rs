use std::fs;
use std::sync::Arc;
use std::time::Instant;

use tempfile::tempdir;
use tree_vm_next::base::Cache;
use tree_vm_next::sst::{
    Block, BlockCache, FilterKind, LsmTable, Manifest, MemoryBudget, SstReader, SstStore,
    SstWriter, TableProfile,
};

fn scan_table(tbl: &LsmTable, start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out = Vec::new();
    tbl.for_each_range(start, Some(end), |k, v| {
        out.push((k.to_vec(), v.to_vec()));
        Ok(())
    })
    .expect("scan");
    out
}

#[test]
fn sst_round_trip_and_prefix_compression() {
    let dir = tempdir().expect("tempdir");
    let count = 12_000usize;
    let path = dir.path().join("round_trip.sst");
    let profile = TableProfile {
        block_bytes: 2048,
        filter: FilterKind::Xor8,
    };
    let mut writer = SstWriter::create(&path, profile).expect("create writer");
    for n in 0..count {
        let key = format!("shared/prefix/bucket_{:02}/item_{:06}", n / 500, n);
        let val = format!("payload_{n:06}_data");
        writer.add(key.as_bytes(), val.as_bytes()).expect("add");
    }
    writer.finish().expect("finish");

    let cache = Arc::new(BlockCache::new(1024 * 1024));
    let reader = SstReader::open(&path, 1, Arc::clone(&cache)).expect("open");
    assert_eq!(cache.bytes(), 0);
    assert_eq!(reader.entry_count(), count as u64);
    assert_eq!(reader.id(), 1);
    assert_eq!(reader.path(), path.as_path());
    assert_eq!(reader.min_key(), b"shared/prefix/bucket_00/item_000000");
    assert_eq!(reader.max_key(), b"shared/prefix/bucket_23/item_011999");

    for n in (0..count).step_by(37) {
        let key = format!("shared/prefix/bucket_{:02}/item_{:06}", n / 500, n);
        let expected = format!("payload_{n:06}_data");
        assert_eq!(
            reader.get(key.as_bytes()).expect("get"),
            Some(expected.into_bytes())
        );
    }
    assert!(cache.bytes() > 0);
    assert_eq!(
        reader
            .get(b"shared/prefix/bucket_05/item_999999")
            .expect("absent"),
        None
    );

    let range_start = b"shared/prefix/bucket_04/item_002010";
    let range_end = b"shared/prefix/bucket_04/item_002150";
    let scanned: Vec<_> = reader
        .scan(Some(range_start), Some(range_end))
        .expect("scan")
        .collect::<Result<Vec<_>, _>>()
        .expect("scan items");
    assert_eq!(scanned.len(), 140);
    assert_eq!(scanned.first().expect("first").0, range_start);
    assert_eq!(
        scanned.last().expect("last").0,
        b"shared/prefix/bucket_04/item_002149"
    );

    let all_count = reader
        .scan(None, None)
        .expect("scan_all")
        .collect::<Result<Vec<_>, _>>()
        .expect("all items")
        .len();
    assert_eq!(all_count, count);
}

#[test]
fn filters_fp_rate_zero_fn_and_prefix_range_skip() {
    let present: Vec<Vec<u8>> = (0..10_000u32)
        .map(|n| format!("grp{:04}:key_{n:06}", n / 10).into_bytes())
        .collect();
    let refs: Vec<&[u8]> = present.iter().map(Vec::as_slice).collect();

    assert!(FilterKind::None.may_contain(&FilterKind::None.build(&refs), b"anything"));

    let xor_bytes = FilterKind::Xor8.build(&refs);
    assert!(xor_bytes.len() < present.len() * 2);
    for key in &present {
        assert!(FilterKind::Xor8.may_contain(&xor_bytes, key));
    }
    let mut xor_fp = 0usize;
    for n in 0..10_000u32 {
        let absent = format!("absent_key_{n:06}");
        if FilterKind::Xor8.may_contain(&xor_bytes, absent.as_bytes()) {
            xor_fp += 1;
        }
    }
    assert!(
        xor_fp < 100,
        "xor8 false positives too high: {xor_fp}/10000"
    );

    let pbloom = FilterKind::PrefixBloom(7);
    let pb_bytes = pbloom.build(&refs);
    for key in &present {
        assert!(pbloom.may_contain(&pb_bytes, key));
        assert!(pbloom.may_contain_prefix(&pb_bytes, &key[..7]));
    }
    let mut pb_fp = 0usize;
    for n in 0..10_000u32 {
        let absent = format!("zzz{n:04}:member");
        if pbloom.may_contain_prefix(&pb_bytes, absent.as_bytes()) {
            pb_fp += 1;
        }
    }
    assert!(
        pb_fp < 100,
        "prefix bloom false positives too high: {pb_fp}/10000"
    );

    let dir = tempdir().expect("tempdir");
    let path = dir.path().join("prefix_skip.sst");
    let profile = TableProfile {
        block_bytes: 1024,
        filter: FilterKind::PrefixBloom(8),
    };
    let mut writer = SstWriter::create(&path, profile).expect("writer");
    for n in 0..500u32 {
        let key = format!("pfx_{:04}_item_{n:04}", (n / 10) * 2);
        writer.add(key.as_bytes(), b"v").expect("add");
    }
    writer.finish().expect("finish");

    let cache = Arc::new(BlockCache::new(64 * 1024));
    let reader = SstReader::open(&path, 1, Arc::clone(&cache)).expect("open");
    let mut skipped_without_io = 0usize;
    for odd in (1..99u32).step_by(2) {
        let start = format!("pfx_{odd:04}_item_0000");
        let end = format!("pfx_{odd:04}_item_9999");
        let rows: Vec<_> = reader
            .scan(Some(start.as_bytes()), Some(end.as_bytes()))
            .expect("scan")
            .collect::<Result<Vec<_>, _>>()
            .expect("collect");
        assert!(rows.is_empty());
        if cache.bytes() == 0 {
            skipped_without_io += 1;
        }
    }
    assert!(
        skipped_without_io > 0,
        "prefix bloom should skip absent prefix ranges without loading blocks"
    );

    let present_rows: Vec<_> = reader
        .scan(Some(b"pfx_0004"), Some(b"pfx_0005"))
        .expect("present scan")
        .collect::<Result<Vec<_>, _>>()
        .expect("collect");
    assert_eq!(present_rows.len(), 10);
}

#[test]
fn block_cache_budget_and_eviction() {
    let make_block = |tag: u8, len: usize| -> Block {
        Arc::from(vec![(Box::from([tag; 8]), Box::from(vec![tag; len]))])
    };
    let noop = BlockCache::new(0);
    noop.insert(1, 0, make_block(7, 64));
    assert_eq!(noop.bytes(), 0);
    assert_eq!(noop.budget(), 0);
    assert!(noop.get((1, 0)).is_none());

    let budget = 16 * 1024;
    let cache = BlockCache::new(budget);
    assert_eq!(cache.budget(), budget);
    for block_no in 0..400u32 {
        cache.insert(1, block_no, make_block(block_no as u8, 256));
        assert!(
            cache.bytes() <= budget,
            "cache bytes {} exceeded budget {}",
            cache.bytes(),
            budget
        );
    }
    assert!(cache.bytes() > 0);
    let mut hits = 0usize;
    for block_no in 0..400u32 {
        if cache.get((1, block_no)).is_some() {
            hits += 1;
        }
    }
    assert!(hits > 0 && hits < 400);
}

#[test]
fn lsm_table_shadowing_tombstones_reopen_and_compact() {
    let dir = tempdir().expect("tempdir");
    let cache = Arc::new(BlockCache::new(256 * 1024));
    let profile = TableProfile::default();

    let mut tbl = LsmTable::new("edges".to_owned(), profile, Arc::clone(&cache));
    for n in 0..100u32 {
        tbl.put(
            format!("k{n:03}").into_bytes(),
            format!("v1_{n}").into_bytes(),
        );
    }
    assert!(tbl.is_dirty());
    assert!(tbl.mem_bytes() > 0);
    let id1 = tbl.flush(dir.path(), 1).expect("flush 1").expect("id1");
    assert_eq!(id1, 1);
    assert!(!tbl.is_dirty());
    assert_eq!(tbl.mem_bytes(), 0);

    tbl.put(b"k010".to_vec(), b"v2_10".to_vec());
    tbl.delete(b"k020".to_vec());
    tbl.put(b"k025".to_vec(), b"v2_25".to_vec());
    assert_eq!(tbl.get(b"k010").expect("get"), Some(b"v2_10".to_vec()));
    assert_eq!(tbl.get(b"k020").expect("get"), None);
    assert_eq!(tbl.get(b"k015").expect("get"), Some(b"v1_15".to_vec()));

    let scan_before = scan_table(&tbl, b"k010", b"k026");
    assert_eq!(scan_before.len(), 15);
    assert!(scan_before.iter().all(|(k, _)| k.as_slice() != b"k020"));
    assert_eq!(scan_before[0], (b"k010".to_vec(), b"v2_10".to_vec()));

    let id2 = tbl.flush(dir.path(), 2).expect("flush 2").expect("id2");
    assert_eq!(id2, 2);
    assert_eq!(tbl.level_ids(), vec![2, 1]);

    let level_readers = vec![
        SstReader::open(&dir.path().join("edges.000002.sst"), 2, Arc::clone(&cache))
            .expect("reopen 2"),
        SstReader::open(&dir.path().join("edges.000001.sst"), 1, Arc::clone(&cache))
            .expect("reopen 1"),
    ];
    let mut reopened = LsmTable::from_levels(
        "edges".to_owned(),
        profile,
        level_readers,
        Arc::clone(&cache),
    );
    assert_eq!(
        reopened.get(b"k010").expect("reopen get"),
        Some(b"v2_10".to_vec())
    );
    assert_eq!(reopened.get(b"k020").expect("reopen tomb"), None);
    assert_eq!(
        reopened.get(b"k099").expect("reopen base"),
        Some(b"v1_99".to_vec())
    );

    reopened.delete(b"k030".to_vec());
    let obsolete = reopened.compact(dir.path(), 3).expect("compact");
    assert_eq!(obsolete, vec![2, 1]);
    assert_eq!(reopened.level_ids(), vec![3]);
    assert_eq!(reopened.get(b"k020").expect("post compact"), None);
    assert_eq!(reopened.get(b"k030").expect("post compact"), None);
    assert_eq!(
        reopened.get(b"k010").expect("post compact"),
        Some(b"v2_10".to_vec())
    );

    let compacted_sst =
        SstReader::open(&dir.path().join("edges.000003.sst"), 3, Arc::clone(&cache))
            .expect("open compacted");
    assert_eq!(compacted_sst.entry_count(), 98);
    assert_eq!(compacted_sst.get(b"k020").expect("no tomb"), None);
    assert_eq!(compacted_sst.get(b"k030").expect("no tomb"), None);
}

#[test]
fn sst_store_manifest_reopen_autocompact_and_budget_flush() {
    let dir = tempdir().expect("tempdir");
    let budget = MemoryBudget {
        total_bytes: 16 * 1024,
        max_threads: 2,
        wave_size: 16,
    };
    assert_eq!(budget.memtable_bytes(), 1638);
    assert_eq!(budget.block_cache_bytes(), 819);
    assert_eq!(budget.tree_cache_bytes(), 6553);
    assert_eq!(budget.string_cache_bytes(), 327);
    assert!(
        budget.tree_cache_bytes()
            + budget.cold_cache_bytes()
            + budget.memo_bytes()
            + budget.ephemeral_bytes()
            + budget.memtable_bytes()
            + budget.block_cache_bytes()
            + budget.subtree_cache_bytes()
            + budget.string_cache_bytes()
            <= budget.total_bytes
    );

    {
        let mut store = SstStore::open_or_create(dir.path(), budget).expect("open store");
        store.manifest_mut().program_hash = 0xdead_beef_cafe_1234;
        store.manifest_mut().completed_phase = 3;
        store
            .manifest_mut()
            .meta
            .insert("kind".to_owned(), b"step1".to_vec());

        for wave in 0..8u32 {
            let tbl = store.table("rel", TableProfile::default()).expect("table");
            for n in 0..20u32 {
                let key = format!("w{wave}_k{n:02}").into_bytes();
                let val = format!("val_{wave}_{n}").into_bytes();
                tbl.put(key, val);
            }
            if wave == 2 {
                tbl.delete(b"w0_k05".to_vec());
            }
            store.flush_all().expect("flush wave");
        }

        let rel_ids = store.manifest().tables.get("rel").expect("rel ids");
        assert_eq!(rel_ids.len(), 1);
        let sst_files: Vec<_> = fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("sst"))
            .collect();
        assert_eq!(sst_files.len(), 1);

        let tiered = store
            .table("tiered", TableProfile::default())
            .expect("tiered base");
        for n in 0..400u32 {
            tiered.put(
                format!("base_{n:04}").into_bytes(),
                format!("payload_{n:04}_{:040}", n * 17).into_bytes(),
            );
        }
        store.flush_all().expect("flush base");
        let base_id = store.manifest().tables.get("tiered").expect("base")[0];
        for wave in 0..7u32 {
            let t = store
                .table("tiered", TableProfile::default())
                .expect("tiered");
            t.put(format!("tiny_{wave}").into_bytes(), b"v".to_vec());
            if wave == 3 {
                t.delete(b"base_0010".to_vec());
            }
            store.flush_all().expect("flush tiny");
        }
        let tiered_ids = store.manifest().tables.get("tiered").expect("tiered ids");
        assert_eq!(tiered_ids.len(), 2);
        assert_eq!(tiered_ids[1], base_id);
        let t = store
            .table("tiered", TableProfile::default())
            .expect("tiered");
        assert_eq!(t.get(b"base_0010").expect("deleted base"), None);
        assert!(t.get(b"base_0011").expect("live base").is_some());
        assert_eq!(t.get(b"tiny_6").expect("tiny"), Some(b"v".to_vec()));
    }

    let t0 = Instant::now();
    let manifest: Manifest = SstStore::read_manifest(dir.path()).expect("read manifest");
    let elapsed = t0.elapsed();
    assert!(elapsed.as_millis() < 50, "read_manifest took {:?}", elapsed);
    assert_eq!(manifest.program_hash, 0xdead_beef_cafe_1234);
    assert_eq!(manifest.completed_phase, 3);
    assert_eq!(
        manifest.meta.get("kind").map(Vec::as_slice),
        Some(&b"step1"[..])
    );

    let mut reopened = SstStore::open_or_create(dir.path(), budget).expect("reopen store");
    {
        let tbl = reopened.table("rel", TableProfile::default()).expect("rel");
        assert_eq!(tbl.get(b"w0_k05").expect("deleted"), None);
        assert_eq!(
            tbl.get(b"w7_k19").expect("live"),
            Some(b"val_7_19".to_vec())
        );
        assert_eq!(scan_table(tbl, b"w0_", b"w8_").len(), 159);
    }

    {
        let big = reopened.table("big", TableProfile::default()).expect("big");
        for n in 0..80u32 {
            big.put(format!("big_{n:04}").into_bytes(), vec![b'x'; 80]);
        }
        assert!(big.mem_bytes() > budget.memtable_bytes());
    }
    {
        let small = reopened
            .table("small", TableProfile::default())
            .expect("small");
        small.put(b"s1".to_vec(), b"v1".to_vec());
    }
    reopened
        .flush_if_over_budget()
        .expect("flush_if_over_budget");
    assert!(
        !reopened
            .table("big", TableProfile::default())
            .expect("big")
            .is_dirty()
    );
    assert!(
        reopened
            .table("small", TableProfile::default())
            .expect("small")
            .is_dirty()
    );
    assert_eq!(
        reopened
            .table("big", TableProfile::default())
            .expect("big")
            .get(b"big_0042")
            .expect("get big"),
        Some(vec![b'x'; 80])
    );

    let mut mem = SstStore::in_memory(budget);
    assert!(mem.dir().is_none());
    assert!(mem.get_table("k").is_none());
    mem.table("k", TableProfile::default())
        .expect("mem table")
        .put(b"a".to_vec(), b"1".to_vec());
    mem.flush_all().expect("in-memory flush_all noop");
    assert!(mem.flush_if_over_budget().expect("noop").is_empty());
    assert_eq!(
        mem.get_table("k")
            .expect("get_table")
            .get(b"a")
            .expect("get"),
        Some(b"1".to_vec())
    );
}

#[test]
fn cache_dynamic_gate_pressure_recovery_decay_and_pin() {
    let disabled = Cache::<u64, Vec<u8>, 64>::with_gate(0, 2);
    assert!(!disabled.is_useful(0));

    let cache = Cache::<u64, Vec<u8>, 64>::with_gate(64 * 1024, 3);
    for n in 0..300u64 {
        assert!(cache.get_gated(0, n + 10_000, |_| true).is_none());
    }
    assert!(cache.is_useful(0));

    for n in 0..256u64 {
        let _ = cache.insert_clean(n + 1, Arc::new(vec![0u8; 200]), 200);
    }

    let mut allowed = 0usize;
    for _ in 0..128 {
        if cache.is_useful(0) {
            allowed += 1;
        }
    }
    assert_eq!(allowed, 2);

    let _ = cache.insert_clean(999_999, Arc::new(vec![1u8; 16]), 16);
    assert!(cache.get_gated(0, 999_999, |v| v[0] == 2).is_none());
    for _ in 0..12 {
        assert!(cache.get_gated(0, 999_999, |v| v[0] == 1).is_some());
    }
    assert!(cache.is_useful(0));

    for n in 0..12_000u64 {
        assert!(cache.get_gated(0, n + 100_000, |_| true).is_none());
    }
    let mut after_decay = 0usize;
    for _ in 0..128 {
        if cache.is_useful(0) {
            after_decay += 1;
        }
    }
    assert_eq!(after_decay, 2);

    cache.pin(1);
    for n in 0..3_000u64 {
        assert!(cache.get_gated(1, n + 200_000, |_| true).is_none());
    }
    for _ in 0..64 {
        assert!(cache.is_useful(1));
    }

    let mut empty_clear = Cache::<u64, Vec<u8>, 64>::with_gate(64 * 1024, 2);
    for n in 0..300u64 {
        assert!(empty_clear.get_gated(0, n, |_| true).is_none());
    }
    assert_eq!(empty_clear.bytes(), 0);
    empty_clear.clear();
    for n in 0..256u64 {
        let _ = empty_clear.insert_clean(n + 1, Arc::new(vec![0u8; 200]), 200);
    }
    assert!(empty_clear.bytes() * 2 >= empty_clear.budget());
    assert!(empty_clear.is_useful(0));
}
