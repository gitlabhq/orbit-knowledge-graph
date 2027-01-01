use std::fs;
use std::sync::Arc;
use std::time::Instant;

use tempfile::tempdir;
use tree_vm_next::sst::{
    EDGE_PREFIX_LEN, EDGE_PREFIX_TAG, HotCache, LsmTable, Manifest, MemoryBudget, SstReader,
    SstWriter, Store,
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
fn sst_round_trip_and_block_compression() {
    let dir = tempdir().expect("tempdir");
    let count = 12_000usize;
    let path = dir.path().join("round_trip.sst");
    let mut writer = SstWriter::create_with(&path, 2048).expect("create writer");
    for n in 0..count {
        let key = format!("shared/prefix/bucket_{:02}/item_{:06}", n / 500, n);
        let val = format!("payload_{n:06}_data");
        writer.add(key.as_bytes(), val.as_bytes()).expect("add");
    }
    let written = writer.finish().expect("finish");

    let cache = Arc::new(HotCache::new(1024 * 1024));
    let reader = SstReader::open(&path, 1, Arc::clone(&cache)).expect("open");
    assert_eq!(cache.bytes(), 0);
    assert_eq!(reader.id(), 1);
    assert_eq!(reader.file_bytes(), written);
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
fn filters_full_key_skip_and_edge_prefix_range_skip() {
    let dir = tempdir().expect("tempdir");
    let path = dir.path().join("mixed_filter.sst");
    let mut writer = SstWriter::create_with(&path, 1024).expect("writer");

    let mut edge_keys = Vec::new();
    for group in (0..100u32).step_by(2) {
        for phase in 0..10u16 {
            let mut key = Vec::with_capacity(EDGE_PREFIX_LEN + 2);
            key.push(EDGE_PREFIX_TAG);
            key.extend_from_slice(&1u16.to_be_bytes());
            key.push(0u8);
            key.extend_from_slice(&7u32.to_be_bytes());
            key.extend_from_slice(&group.to_be_bytes());
            assert_eq!(key.len(), EDGE_PREFIX_LEN);
            key.extend_from_slice(&phase.to_be_bytes());
            writer.add(&key, b"e").expect("add edge");
            edge_keys.push(key);
        }
    }

    let mut kv_keys = Vec::with_capacity(2000);
    for n in 0..2000u32 {
        let key = format!("Ogrp{:04}:key_{n:06}", n / 10).into_bytes();
        writer.add(&key, b"v").expect("add kv");
        kv_keys.push(key);
    }
    writer.finish().expect("finish");

    let cache = Arc::new(HotCache::new(64 * 1024));
    let reader = SstReader::open(&path, 1, Arc::clone(&cache)).expect("open");

    let mut kv_skipped = 0usize;
    for n in 0..1000u32 {
        let absent = format!("Ogrp{:04}:absent_{n:06}", n / 10);
        assert!(
            reader
                .get_with(absent.as_bytes(), |_| ())
                .expect("get")
                .is_none()
        );
        if cache.bytes() == 0 {
            kv_skipped += 1;
        }
    }
    assert!(
        kv_skipped > 0,
        "full-key bloom should skip absent non-E keys without I/O"
    );

    let cache_pfx = Arc::new(HotCache::new(64 * 1024));
    let reader_pfx = SstReader::open(&path, 2, Arc::clone(&cache_pfx)).expect("open pfx");
    let mut edge_skipped = 0usize;
    for odd in (1..99u32).step_by(2) {
        let mut start = Vec::with_capacity(EDGE_PREFIX_LEN + 2);
        start.push(EDGE_PREFIX_TAG);
        start.extend_from_slice(&1u16.to_be_bytes());
        start.push(0u8);
        start.extend_from_slice(&7u32.to_be_bytes());
        start.extend_from_slice(&odd.to_be_bytes());
        let mut end = start.clone();
        start.extend_from_slice(&0u16.to_be_bytes());
        end.extend_from_slice(&10u16.to_be_bytes());
        let rows: Vec<_> = reader_pfx
            .scan(Some(&start), Some(&end))
            .expect("scan")
            .collect::<Result<Vec<_>, _>>()
            .expect("collect");
        assert!(rows.is_empty());
        if cache_pfx.bytes() == 0 {
            edge_skipped += 1;
        }
    }
    assert!(
        edge_skipped > 0,
        "12-byte E-prefix bloom should skip absent edge ranges without loading blocks"
    );

    for key in kv_keys.iter().step_by(29) {
        assert!(reader.get_with(key, |_| ()).expect("kv hit").is_some());
    }
    for key in edge_keys.iter().step_by(19) {
        assert!(reader.get_with(key, |_| ()).expect("edge hit").is_some());
    }

    let mut present_start = Vec::with_capacity(EDGE_PREFIX_LEN + 2);
    present_start.push(EDGE_PREFIX_TAG);
    present_start.extend_from_slice(&1u16.to_be_bytes());
    present_start.push(0u8);
    present_start.extend_from_slice(&7u32.to_be_bytes());
    present_start.extend_from_slice(&4u32.to_be_bytes());
    let mut present_end = present_start.clone();
    present_start.extend_from_slice(&0u16.to_be_bytes());
    present_end.extend_from_slice(&10u16.to_be_bytes());
    let present_rows: Vec<_> = reader
        .scan(Some(&present_start), Some(&present_end))
        .expect("present edge scan")
        .collect::<Result<Vec<_>, _>>()
        .expect("collect");
    assert_eq!(present_rows.len(), 10);

    let o_rows: Vec<_> = reader
        .scan(Some(b"Ogrp0004:"), Some(b"Ogrp0005:"))
        .expect("non-E range scan")
        .collect::<Result<Vec<_>, _>>()
        .expect("collect");
    assert_eq!(o_rows.len(), 10);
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

    {
        let mut store = Store::open_or_create(dir.path(), budget).expect("open");
        {
            let tbl = store.table_mut();
            for n in 0..100u32 {
                tbl.put(
                    format!("k{n:03}").into_bytes(),
                    format!("v1_{n}").into_bytes(),
                );
            }
            assert!(tbl.mem_bytes() > 0);
        }
        store.flush_all().expect("flush 1");
        assert_eq!(store.table().mem_bytes(), 0);

        {
            let tbl = store.table_mut();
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

    let manifest = Store::read_manifest(dir.path()).expect("manifest");
    assert_eq!(
        Store::read_persisted(dir.path(), &manifest, b"k010").expect("persisted"),
        Some(b"v2_10".to_vec())
    );
    assert_eq!(
        Store::read_persisted(dir.path(), &manifest, b"k020").expect("persisted tomb"),
        None
    );

    let reopened = Store::open_or_create(dir.path(), budget).expect("reopen");
    let tbl = reopened.table();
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

        for wave in 0..20u32 {
            let tbl = store.table_mut();
            for n in 0..20u32 {
                let key = format!("w{wave:02}_k{n:02}").into_bytes();
                let val = format!("val_{wave}_{n}").into_bytes();
                tbl.put(key, val);
            }
            if wave == 2 {
                tbl.delete(b"w00_k05".to_vec());
            }
            store.flush_all().expect("flush wave");
        }

        assert!(store.manifest().segments.len() <= 16);
        let sst_files: Vec<_> = fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("sst"))
            .collect();
        assert_eq!(sst_files.len(), store.manifest().segments.len());

        let tiered = store.table_mut();
        for n in 0..400u32 {
            tiered.put(
                format!("base_{n:04}").into_bytes(),
                format!("payload_{n:04}_{:040}", n * 17).into_bytes(),
            );
        }
        store.flush_all().expect("flush base");
        for wave in 0..19u32 {
            let t = store.table_mut();
            t.put(format!("tiny_{wave}").into_bytes(), b"v".to_vec());
            if wave == 3 {
                t.delete(b"base_0010".to_vec());
            }
            store.flush_all().expect("flush tiny");
        }
        assert!(store.manifest().segments.len() <= 16);
        let t = store.table();
        assert_eq!(
            t.get_with(b"base_0010", <[u8]>::to_vec)
                .expect("deleted base"),
            None
        );
        assert!(t.contains_key(b"base_0011").expect("live base"));
        assert_eq!(
            t.get_with(b"tiny_10", <[u8]>::to_vec).expect("tiny"),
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
        let tbl = reopened.table();
        assert_eq!(
            tbl.get_with(b"w00_k05", <[u8]>::to_vec).expect("deleted"),
            None
        );
        assert_eq!(
            tbl.get_with(b"w11_k19", <[u8]>::to_vec).expect("live"),
            Some(b"val_11_19".to_vec())
        );
        assert_eq!(scan_table(tbl, b"w00_", b"w12_").len(), 239);
        assert_eq!(scan_table(tbl, b"w00_", b"w20_").len(), 399);
    }

    {
        let tbl = reopened.table_mut();
        tbl.put(b"small_1".to_vec(), b"v1".to_vec());
        assert!(tbl.mem_bytes() <= budget.share(10));
    }
    assert!(
        reopened
            .flush_if_over_budget()
            .expect("under budget noop")
            .is_empty()
    );
    assert!(reopened.table().mem_bytes() > 0);

    {
        let tbl = reopened.table_mut();
        for n in 0..80u32 {
            tbl.put(format!("big_{n:04}").into_bytes(), vec![b'x'; 80]);
        }
        assert!(tbl.mem_bytes() > budget.share(10));
    }
    assert!(
        !reopened
            .flush_if_over_budget()
            .expect("over budget flush")
            .is_empty()
    );
    assert_eq!(reopened.table().mem_bytes(), 0);
    assert_eq!(
        reopened
            .table()
            .get_with(b"big_0042", <[u8]>::to_vec)
            .expect("get big"),
        Some(vec![b'x'; 80])
    );
    assert_eq!(
        reopened
            .table()
            .get_with(b"small_1", <[u8]>::to_vec)
            .expect("get small"),
        Some(b"v1".to_vec())
    );

    let mut mem = Store::in_memory(budget);
    mem.table_mut().put(b"a".to_vec(), b"1".to_vec());
    mem.flush_all().expect("in-memory flush_all noop");
    assert!(mem.flush_if_over_budget().expect("noop").is_empty());
    assert_eq!(
        mem.table().get_with(b"a", <[u8]>::to_vec).expect("get"),
        Some(b"1".to_vec())
    );
}
