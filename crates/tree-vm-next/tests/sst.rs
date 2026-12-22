use std::fs;
use std::sync::Arc;
use std::time::Instant;

use tempfile::tempdir;
use tree_vm_next::base::Cache;
use tree_vm_next::sst::{
    BlockCache, FilterKind, LsmTable, Manifest, MemoryBudget, SstReader, SstStore, SstWriter,
    TableProfile,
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
    assert_eq!(reader.id(), 1);
    assert_eq!(reader.min_key(), b"shared/prefix/bucket_00/item_000000");

    for n in (0..count).step_by(37) {
        let key = format!("shared/prefix/bucket_{:02}/item_{:06}", n / 500, n);
        let expected = format!("payload_{n:06}_data");
        assert_eq!(
            reader
                .get_with(key.as_bytes(), <[u8]>::to_vec)
                .expect("get"),
            Some(expected.into_bytes())
        );
    }
    assert!(cache.bytes() > 0);
    assert_eq!(
        reader
            .get_with(b"shared/prefix/bucket_05/item_999999", <[u8]>::to_vec)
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
    let dir = tempdir().expect("tempdir");
    let xor_path = dir.path().join("xor_skip.sst");
    let mut xw = SstWriter::create(
        &xor_path,
        TableProfile {
            block_bytes: 1024,
            filter: FilterKind::Xor8,
        },
    )
    .expect("xor writer");
    let mut present = Vec::with_capacity(2000);
    for n in 0..2000u32 {
        let key = format!("grp{:04}:key_{n:06}", n / 10).into_bytes();
        xw.add(&key, b"v").expect("add");
        present.push(key);
    }
    xw.finish().expect("finish");
    let xcache = Arc::new(BlockCache::new(64 * 1024));
    let xr = SstReader::open(&xor_path, 1, Arc::clone(&xcache)).expect("open xor");
    let mut xor_skipped = 0usize;
    for n in 0..1000u32 {
        let absent = format!("grp{:04}:absent_{n:06}", n / 10);
        assert!(
            xr.get_with(absent.as_bytes(), |_| ())
                .expect("get")
                .is_none()
        );
        if xcache.bytes() == 0 {
            xor_skipped += 1;
        }
    }
    assert!(xor_skipped > 0);
    for key in present.iter().step_by(29) {
        assert!(xr.get_with(key, |_| ()).expect("hit").is_some());
    }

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
    let noop = Cache::<(u64, u32), Vec<u8>>::new(0);
    noop.insert_clean((1, 0), Arc::new(vec![7u8; 64]), 128);
    assert_eq!(noop.bytes(), 0);
    assert_eq!(noop.snapshot("b").budget_bytes, 0);
    assert!(noop.get((1, 0)).is_none());

    let budget = 16 * 1024;
    let cache = Cache::<(u64, u32), Vec<u8>>::new(budget);
    assert_eq!(cache.snapshot("b").budget_bytes, budget);
    for block_no in 0..400u32 {
        cache.insert_clean((1, block_no), Arc::new(vec![block_no as u8; 256]), 320);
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

    let mut tbl =
        LsmTable::from_levels("edges".to_owned(), profile, Vec::new(), Arc::clone(&cache));
    for n in 0..100u32 {
        tbl.put(
            format!("k{n:03}").into_bytes(),
            format!("v1_{n}").into_bytes(),
        );
    }
    assert!(tbl.mem_bytes() > 0);
    let id1 = tbl.flush(dir.path(), 1).expect("flush 1").expect("id1");
    assert_eq!(id1, 1);
    assert_eq!(tbl.mem_bytes(), 0);

    tbl.put(b"k010".to_vec(), b"v2_10".to_vec());
    tbl.delete(b"k020".to_vec());
    tbl.put(b"k025".to_vec(), b"v2_25".to_vec());
    assert_eq!(
        tbl.get_with(b"k010", <[u8]>::to_vec).expect("get"),
        Some(b"v2_10".to_vec())
    );
    assert_eq!(tbl.get_with(b"k020", <[u8]>::to_vec).expect("get"), None);
    assert_eq!(
        tbl.get_with(b"k015", <[u8]>::to_vec).expect("get"),
        Some(b"v1_15".to_vec())
    );

    let scan_before = scan_table(&tbl, b"k010", b"k026");
    assert_eq!(scan_before.len(), 15);
    assert!(scan_before.iter().all(|(k, _)| k.as_slice() != b"k020"));
    assert_eq!(scan_before[0], (b"k010".to_vec(), b"v2_10".to_vec()));

    let id2 = tbl.flush(dir.path(), 2).expect("flush 2").expect("id2");
    assert_eq!(id2, 2);

    let level_readers = vec![
        SstReader::open(&dir.path().join("edges.000002.sst"), 2, Arc::clone(&cache))
            .expect("reopen 2"),
        SstReader::open(&dir.path().join("edges.000001.sst"), 1, Arc::clone(&cache))
            .expect("reopen 1"),
    ];
    let reopened = LsmTable::from_levels(
        "edges".to_owned(),
        profile,
        level_readers,
        Arc::clone(&cache),
    );
    assert_eq!(
        reopened
            .get_with(b"k010", <[u8]>::to_vec)
            .expect("reopen get"),
        Some(b"v2_10".to_vec())
    );
    assert_eq!(
        reopened
            .get_with(b"k020", <[u8]>::to_vec)
            .expect("reopen tomb"),
        None
    );
    assert_eq!(
        reopened
            .get_with(b"k099", <[u8]>::to_vec)
            .expect("reopen base"),
        Some(b"v1_99".to_vec())
    );
}

#[test]
fn sst_store_manifest_reopen_autocompact_and_budget_flush() {
    let dir = tempdir().expect("tempdir");
    let budget = MemoryBudget {
        total_bytes: 16 * 1024,
        max_threads: 2,
        wave_size: 16,
    };
    assert_eq!(budget.share(10), 1638);
    assert_eq!(budget.share(5), 819);
    assert_eq!(budget.share(40), 6553);
    assert!(
        budget.share(40)
            + budget.share(12)
            + budget.share(15)
            + budget.share(13)
            + budget.share(10)
            + budget.share(5)
            + budget.share(5)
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
        assert_eq!(
            t.get_with(b"base_0010", <[u8]>::to_vec)
                .expect("deleted base"),
            None
        );
        assert!(t.contains_key(b"base_0011").expect("live base"));
        assert_eq!(
            t.get_with(b"tiny_6", <[u8]>::to_vec).expect("tiny"),
            Some(b"v".to_vec())
        );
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
        assert_eq!(
            tbl.get_with(b"w0_k05", <[u8]>::to_vec).expect("deleted"),
            None
        );
        assert_eq!(
            tbl.get_with(b"w7_k19", <[u8]>::to_vec).expect("live"),
            Some(b"val_7_19".to_vec())
        );
        assert_eq!(scan_table(tbl, b"w0_", b"w8_").len(), 159);
    }

    {
        let big = reopened.table("big", TableProfile::default()).expect("big");
        for n in 0..80u32 {
            big.put(format!("big_{n:04}").into_bytes(), vec![b'x'; 80]);
        }
        assert!(big.mem_bytes() > budget.share(10));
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
    assert_eq!(
        reopened
            .table("big", TableProfile::default())
            .expect("big")
            .mem_bytes(),
        0
    );
    assert!(
        reopened
            .table("small", TableProfile::default())
            .expect("small")
            .mem_bytes()
            > 0
    );
    assert_eq!(
        reopened
            .table("big", TableProfile::default())
            .expect("big")
            .get_with(b"big_0042", <[u8]>::to_vec)
            .expect("get big"),
        Some(vec![b'x'; 80])
    );

    let mut mem = SstStore::in_memory(budget);
    assert!(mem.get_table("k").is_none());
    mem.table("k", TableProfile::default())
        .expect("mem table")
        .put(b"a".to_vec(), b"1".to_vec());
    mem.flush_all().expect("in-memory flush_all noop");
    assert!(mem.flush_if_over_budget().expect("noop").is_empty());
    assert_eq!(
        mem.get_table("k")
            .expect("get_table")
            .get_with(b"a", <[u8]>::to_vec)
            .expect("get"),
        Some(b"1".to_vec())
    );
}

#[test]
fn cache_dynamic_gate_pressure_recovery_decay_and_pin() {
    let gated = |budget, buckets| {
        let mut c = Cache::<u64, Vec<u8>, 64>::new(budget);
        c.reset_gate(buckets);
        c
    };
    let disabled = gated(0, 2);
    assert!(!disabled.is_useful(0));

    let cache = gated(64 * 1024, 3);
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
    for _ in 0..40 {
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

    let mut empty_clear = gated(64 * 1024, 2);
    for n in 0..300u64 {
        assert!(empty_clear.get_gated(0, n, |_| true).is_none());
    }
    assert_eq!(empty_clear.bytes(), 0);
    empty_clear.clear();
    for n in 0..256u64 {
        let _ = empty_clear.insert_clean(n + 1, Arc::new(vec![0u8; 200]), 200);
    }
    assert!(empty_clear.bytes() * 2 >= 64 * 1024);
    assert!(empty_clear.is_useful(0));
}
