use std::fs;
use std::sync::Arc;
use std::time::Instant;

use tempfile::tempdir;
use tree_vm_next::sst::{
    BlockCache, FilterKind, HotCache, LsmTable, Manifest, MemoryBudget, PackReader, PackWriter,
    Store, TableProfile,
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
fn pack_round_trip_and_block_compression() {
    let dir = tempdir().expect("tempdir");
    let count = 12_000usize;
    let path = dir.path().join("round_trip.pack");
    let profile = TableProfile {
        block_bytes: 2048,
        filter: FilterKind::Xor8,
    };
    let mut writer = PackWriter::create(&path).expect("create writer");
    writer.begin_section("items", profile).expect("section");
    for n in 0..count {
        let key = format!("shared/prefix/bucket_{:02}/item_{:06}", n / 500, n);
        let val = format!("payload_{n:06}_data");
        writer.add(key.as_bytes(), val.as_bytes()).expect("add");
    }
    writer.finish().expect("finish");

    let cache = Arc::new(BlockCache::new(1024 * 1024));
    let (_, sections) = PackReader::open(&path, 1, Arc::clone(&cache)).expect("open");
    let reader = sections.get("items").expect("section");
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
    let xor_path = dir.path().join("xor_skip.pack");
    let mut xw = PackWriter::create(&xor_path).expect("xor writer");
    xw.begin_section(
        "xor",
        TableProfile {
            block_bytes: 1024,
            filter: FilterKind::Xor8,
        },
    )
    .expect("section");
    let mut present = Vec::with_capacity(2000);
    for n in 0..2000u32 {
        let key = format!("grp{:04}:key_{n:06}", n / 10).into_bytes();
        xw.add(&key, b"v").expect("add");
        present.push(key);
    }
    xw.finish().expect("finish");
    let xcache = Arc::new(BlockCache::new(64 * 1024));
    let (_, xsecs) = PackReader::open(&xor_path, 1, Arc::clone(&xcache)).expect("open xor");
    let xr = xsecs.get("xor").expect("xor section");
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

    let path = dir.path().join("prefix_skip.pack");
    let profile = TableProfile {
        block_bytes: 1024,
        filter: FilterKind::PrefixBloom(8),
    };
    let mut writer = PackWriter::create(&path).expect("writer");
    writer.begin_section("pfx", profile).expect("section");
    for n in 0..500u32 {
        let key = format!("pfx_{:04}_item_{n:04}", (n / 10) * 2);
        writer.add(key.as_bytes(), b"v").expect("add");
    }
    writer.finish().expect("finish");

    let cache = Arc::new(BlockCache::new(64 * 1024));
    let (_, secs) = PackReader::open(&path, 1, Arc::clone(&cache)).expect("open");
    let reader = secs.get("pfx").expect("pfx section");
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
    let noop = HotCache::new(0);
    noop.insert(1, 0, Arc::new(vec![7u8; 64]), 128);
    assert_eq!(noop.bytes(), 0);
    assert_eq!(noop.budget(), 0);
    assert!(noop.get::<Vec<u8>>(1, 0).is_none());

    let budget = 16 * 1024;
    let cache = HotCache::new(budget);
    assert_eq!(cache.budget(), budget);
    for block_no in 0..400u64 {
        cache.insert(1, block_no, Arc::new(vec![block_no as u8; 256]), 320);
        assert!(
            cache.bytes() <= budget,
            "cache bytes {} exceeded budget {}",
            cache.bytes(),
            budget
        );
    }
    assert!(cache.bytes() > 0);
    let mut hits = 0usize;
    for block_no in 0..400u64 {
        if cache.get::<Vec<u8>>(1, block_no).is_some() {
            hits += 1;
        }
    }
    assert!(hits > 0 && hits < 400);
}

#[test]
fn lsm_table_shadowing_tombstones_reopen_and_compact() {
    let dir = tempdir().expect("tempdir");
    let budget = MemoryBudget::default();
    let profile = TableProfile::default();

    {
        let mut store = Store::open_or_create(dir.path(), budget).expect("open");
        {
            let tbl = store.table("edges", profile).expect("table");
            for n in 0..100u32 {
                tbl.put(
                    format!("k{n:03}").into_bytes(),
                    format!("v1_{n}").into_bytes(),
                );
            }
            assert!(tbl.mem_bytes() > 0);
        }
        store.flush_all().expect("flush 1");
        assert_eq!(store.get_table("edges").expect("edges").mem_bytes(), 0);

        {
            let tbl = store.table("edges", profile).expect("table");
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

            let scan_before = scan_table(tbl, b"k010", b"k026");
            assert_eq!(scan_before.len(), 15);
            assert!(scan_before.iter().all(|(k, _)| k.as_slice() != b"k020"));
            assert_eq!(scan_before[0], (b"k010".to_vec(), b"v2_10".to_vec()));
        }
        store.flush_all().expect("flush 2");
    }

    let mut reopened = Store::open_or_create(dir.path(), budget).expect("reopen");
    let tbl = reopened.table("edges", profile).expect("reopen table");
    assert_eq!(
        tbl.get_with(b"k010", <[u8]>::to_vec).expect("reopen get"),
        Some(b"v2_10".to_vec())
    );
    assert_eq!(
        tbl.get_with(b"k020", <[u8]>::to_vec).expect("reopen tomb"),
        None
    );
    assert_eq!(
        tbl.get_with(b"k099", <[u8]>::to_vec).expect("reopen base"),
        Some(b"v1_99".to_vec())
    );
}

#[test]
fn store_manifest_reopen_autocompact_and_budget_flush() {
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
        let mut store = Store::open_or_create(dir.path(), budget).expect("open store");
        store.manifest_mut().program_hash = 0xdead_beef_cafe_1234;
        store.manifest_mut().completed_phase = 3;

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

        assert!(store.manifest().packs.len() <= 4);
        let pack_files: Vec<_> = fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("pack"))
            .collect();
        assert_eq!(pack_files.len(), store.manifest().packs.len());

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
        assert!(store.manifest().packs.len() <= 4);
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
    let manifest: Manifest = Store::read_manifest(dir.path()).expect("read manifest");
    let elapsed = t0.elapsed();
    assert!(elapsed.as_millis() < 50, "read_manifest took {:?}", elapsed);
    assert_eq!(manifest.program_hash, 0xdead_beef_cafe_1234);
    assert_eq!(manifest.completed_phase, 3);

    let mut reopened = Store::open_or_create(dir.path(), budget).expect("reopen store");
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

    let mut mem = Store::in_memory(budget);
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
