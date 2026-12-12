use blocklog_core::config::BlockLogConfig;
use blocklog_core::dict::AIR_SYMBOL_ID;
use blocklog_core::model::ActionKind;
use blocklog_core::query::{LookupQuery, QueryMode, QueryOrigin, parse_duration_secs, parse_query};
use blocklog_core::rollback_log::RollbackLedger;
use blocklog_core::segment::{decode_segment, decode_wal_tolerant, encode_wal_frame, wal_path};
use blocklog_core::store::{BlockLogStore, FileBackend, MemFileBackend};
use uuid::Uuid;

#[test]
fn round_trip_wal_crash_recovery_and_segment_compaction() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig {
        segment_target_events: 256,
        ..Default::default()
    };

    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let w_overworld = store.dict.intern_world("minecraft:overworld", "world");
    let alice_uuid = Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);
    let alice = store.dict.intern_player(alice_uuid, "Alice", 1_700_000_000, true);
    let tnt = store.dict.intern_cause("#tnt");
    let stone = store.dict.intern_symbol("minecraft:stone");
    let chest = store.dict.intern_symbol("minecraft:chest[facing=north]");
    let diamond = store.dict.intern_symbol("minecraft:diamond");
    let zombie = store.dict.intern_symbol("minecraft:zombie");
    let sword = store.dict.intern_symbol("minecraft:player_attack");

    store.record(w_overworld, 1_700_000_001, alice, 10, 64, -5, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    store.record(w_overworld, 1_700_000_002, alice, 10, 64, -5, ActionKind::BlockPlace, AIR_SYMBOL_ID, chest, 0, String::new());
    store.record(w_overworld, 1_700_000_003, alice, 10, 64, -5, ActionKind::ContainerAdd, chest, diamond, 16, String::new());
    store.record(w_overworld, 1_700_000_004, tnt, 12, 64, -5, ActionKind::BlockExplode, stone, AIR_SYMBOL_ID, 0, String::new());
    store.record(w_overworld, 1_700_000_005, alice, 15, 65, -2, ActionKind::EntityKill, zombie, sword, 0, String::new());
    store.record(w_overworld, 1_700_000_006, alice, 15, 65, -2, ActionKind::PlayerChat, 0, 0, 0, "hello <world>".into());
    store.record(w_overworld, 1_700_000_007, alice, 15, 65, -2, ActionKind::PlayerCommand, 0, 0, 0, "/co status".into());
    store.record(w_overworld, 1_700_000_008, alice, 15, 65, -2, ActionKind::SignText, 0, 0, 0, "Line 1\nLine 2".into());

    store.flush_wal(&mut backend).unwrap();

    // Simulate a torn trailing write at the end of wal.bcp (crash mid-append).
    backend.append_file(&wal_path(w_overworld), b"BCPW\x99\x00\x00\x00corrupt").unwrap();
    let recovered = decode_wal_tolerant(&backend.read_file(&wal_path(w_overworld)).unwrap());
    assert_eq!(recovered.len(), 8);

    // Reopen from scratch — all 8 events survive WAL replay!
    let mut reopened = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(reopened.stats().total_events, 8);

    // Seal into an immutable compressed .bcp segment and reopen again.
    let meta = reopened.seal_world(&mut backend, w_overworld).unwrap().unwrap();
    assert_eq!(meta.event_count, 8);
    let seg_bytes = backend.read_file(&meta.file_path()).unwrap();
    let (_, decoded) = decode_segment(&seg_bytes).unwrap();
    assert_eq!(decoded.len(), 8);
    assert_eq!(decoded[2].kind, ActionKind::ContainerAdd);
    assert_eq!(decoded[2].amount, 16);
    assert_eq!(decoded[5].text, "hello <world>");
    assert_eq!(decoded[7].text, "Line 1\nLine 2");

    // Verify player rename history works in actor lookups.
    reopened.dict.intern_player(alice_uuid, "AliceRenamed", 1_700_000_100, true);
    assert_eq!(reopened.dict.find_actors("Alice"), vec![alice]);
    assert_eq!(reopened.dict.find_actors("AliceRenamed"), vec![alice]);

    // Inspect exact block (10, 64, -5).
    let inspect = reopened.query_sync(&backend, LookupQuery::inspect_block(w_overworld, 10, 64, -5, false));
    assert_eq!(inspect.matches.len(), 3);
    assert_eq!(inspect.matches[0].kind, ActionKind::ContainerAdd);
    assert_eq!(inspect.matches[0].amount, 16);
    assert_eq!(inspect.matches[1].kind, ActionKind::BlockPlace);
    assert_eq!(inspect.matches[2].kind, ActionKind::BlockBreak);

    // Make sure encode_wal_frame on empty is empty.
    assert!(encode_wal_frame(&[]).is_empty());
}

#[test]
fn bloom_pruning_skips_distant_segments_and_purge_drops_segments_o1() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let bob = store.dict.intern_cause("Bob");
    let stone = store.dict.intern_symbol("minecraft:stone");

    // Create 12 distinct segments in far-apart chunks with increasing timestamps.
    for seg_i in 0..12 {
        let base_x = seg_i * 512;
        let base_t = 1_700_000_000 + i64::from(seg_i) * 3_600;
        for j in 0..100 {
            store.record(
                wid,
                base_t + j,
                bob,
                base_x + (j as i32 % 16),
                64,
                0,
                ActionKind::BlockBreak,
                stone,
                AIR_SYMBOL_ID,
                0,
                String::new(),
            );
        }
        store.seal_world(&mut backend, wid).unwrap();
    }

    assert_eq!(store.stats().segment_count, 12);

    // Inspect a block in segment 0 — Bloom + bbox must prune all 11 other segments!
    let job = store.query_sync(&backend, LookupQuery::inspect_block(wid, 5, 64, 0, false));
    assert_eq!(job.pruned_segments, 11, "expected 11/12 segments pruned");
    assert_eq!(job.scanned_segments, 1);
    assert!(!job.matches.is_empty());

    // Purge segments strictly older than seg 6 (6 whole segments dropped O(1)).
    let cutoff = 1_700_000_000 + 6 * 3_600;
    let rep = store.purge(&mut backend, cutoff, Some(wid), false).unwrap();
    assert_eq!(rep.segments_dropped, 6);
    assert_eq!(rep.events_removed, 600);
    assert!(rep.bytes_freed > 0);
    assert_eq!(store.stats().segment_count, 6);
}

#[test]
fn rollback_ledger_coalesce_split_and_roundtrip() {
    let mut rb = RollbackLedger::new();
    rb.mark_many(&[1, 2, 3, 4, 5, 10, 11, 12]);
    assert_eq!(rb.range_count(), 2);
    assert_eq!(rb.rolled_back_count(), 8);
    assert!(rb.is_rolled_back(3));
    assert!(!rb.is_rolled_back(6));

    // Restore middle IDs -> splits (1..=5) into (1..=2) and (5..=5).
    rb.clear_many(&[3, 4, 10]);
    assert!(rb.is_rolled_back(2));
    assert!(!rb.is_rolled_back(3));
    assert!(!rb.is_rolled_back(4));
    assert!(rb.is_rolled_back(5));
    assert!(!rb.is_rolled_back(10));
    assert!(rb.is_rolled_back(11));

    let enc = rb.encode();
    let dec = RollbackLedger::decode(&enc).unwrap();
    assert_eq!(dec.rolled_back_count(), 5);
    assert!(dec.is_rolled_back(12));
    assert!(!dec.is_rolled_back(3));
}

#[test]
fn query_parser_and_ephemeral_world_filtering() {
    let cfg = BlockLogConfig::default();
    assert!(cfg.is_world_tracked("minecraft:overworld", "world"));
    assert!(cfg.is_world_tracked("minecraft:the_nether", "world_nether"));
    assert!(cfg.is_world_tracked("uhcmundo:lobby", "uhcmundo_lobby"));
    assert!(!cfg.is_world_tracked("beichen:uhc_17", "uhc_17"));
    assert!(!cfg.is_world_tracked("beichen:arena_03", "arena_03"));
    assert!(!cfg.is_world_tracked("beichen:meetup_9", "meetup_9"));

    assert_eq!(parse_duration_secs("30s").unwrap(), 30);
    assert_eq!(parse_duration_secs("1.5h").unwrap(), 5400);
    assert_eq!(parse_duration_secs("1w2d3h4m5s").unwrap(), 604800 + 172800 + 10800 + 240 + 5);

    let mut store = BlockLogStore::open(&MemFileBackend::default(), cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let _alice = store.dict.intern_cause("Alice");
    let _stone = store.dict.intern_symbol("minecraft:stone");
    let _oak = store.dict.intern_symbol("minecraft:oak_stairs[facing=north]");

    let origin = QueryOrigin { world_id: Some(wid), x: 100, y: 64, z: -50 };
    let args: Vec<String> = ["u:Alice", "t:2h-1h", "r:25", "a:+block,-container", "i:oak_stairs", "#preview"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let now = 1_700_010_000;
    let q = parse_query(&args, Some(&origin), &store.dict, &cfg, now, QueryMode::Rollback).unwrap();
    assert_eq!(q.time_from, Some(now - 7200));
    assert_eq!(q.time_to, Some(now - 3600));
    assert!(q.preview);
    assert_eq!(q.include_actors.len(), 1);
    assert_eq!(q.include_symbols.len(), 1);
}

#[test]
fn benchmark_100k_realistic_minecraft_events_compression_density() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default(); // 65,536 events/segment, deflate level 6
    let mut store = BlockLogStore::open(&backend, cfg);
    let wid = store.dict.intern_world("minecraft:overworld", "world");

    let players: Vec<u32> = (0..25)
        .map(|i| {
            store.dict.intern_player(
                Uuid::from_u128(1000 + i as u128),
                &format!("Player{i:02}"),
                1_700_000_000,
                true,
            )
        })
        .collect();
    let tnt = store.dict.intern_cause("#tnt");

    let blocks: Vec<u32> = [
        "minecraft:stone",
        "minecraft:deepslate",
        "minecraft:cobblestone",
        "minecraft:dirt",
        "minecraft:oak_planks",
        "minecraft:oak_log[axis=y]",
        "minecraft:iron_ore",
        "minecraft:coal_ore",
        "minecraft:torch",
        "minecraft:glass",
        "minecraft:oak_stairs[facing=north,half=bottom]",
        "minecraft:chest[facing=east]",
    ]
    .iter()
    .map(|s| store.dict.intern_symbol(s))
    .collect();
    let diamond = store.dict.intern_symbol("minecraft:diamond");

    // Simulate 100,000 realistic mixed events:
    // - 55% strip-mining / cave mining bursts (correlated positions & blocks)
    // - 25% building / placing structures
    // - 15% TNT explosion craters
    // - 3% container looting
    // - 2% chat/commands
    let mut t = 1_700_000_000i64;
    let total_events = 100_000usize;
    let mut px = 0i32;
    let mut pz = 0i32;

    for i in 0..total_events {
        if i % 4 == 0 {
            t += 1;
        }
        let actor = players[(i / 64) % players.len()];
        let bucket = i % 100;
        if bucket < 55 {
            // Strip mining 1x2 tunnel.
            px += (i % 2) as i32;
            let py = 12 + ((i % 2) as i32);
            if i % 1024 == 0 {
                pz += 3;
                px = 0;
            }
            let blk = if i % 17 == 0 { blocks[6] } else if i % 9 == 0 { blocks[1] } else { blocks[0] };
            store.record(wid, t, actor, px, py, pz, ActionKind::BlockBreak, blk, AIR_SYMBOL_ID, 0, String::new());
        } else if bucket < 80 {
            // Building wall / floor.
            let bx = 500 + ((i % 32) as i32);
            let by = 64 + (((i / 32) % 8) as i32);
            let bz = -200 + (((i / 256) % 32) as i32);
            let blk = blocks[4 + (i % 4)];
            store.record(wid, t, actor, bx, by, bz, ActionKind::BlockPlace, AIR_SYMBOL_ID, blk, 0, String::new());
        } else if bucket < 95 {
            // TNT crater.
            let ex = -300 + ((i % 7) as i32);
            let ey = 62 + (((i / 7) % 5) as i32);
            let ez = 300 + (((i / 35) % 7) as i32);
            store.record(wid, t, tnt, ex, ey, ez, ActionKind::BlockExplode, blocks[3], AIR_SYMBOL_ID, 0, String::new());
        } else if bucket < 98 {
            store.record(wid, t, actor, 505, 65, -195, ActionKind::ContainerRemove, blocks[11], diamond, ((i % 8) + 1) as u32, String::new());
        } else {
            store.record(wid, t, actor, 505, 65, -195, ActionKind::PlayerChat, 0, 0, 0, format!("gg nice fight #{i}"));
        }

        store.maybe_seal_one(&mut backend).unwrap();
    }
    store.seal_world(&mut backend, wid).unwrap();

    let stats = store.stats();
    let actual_disk_bytes = backend.total_bytes();
    let bpe = actual_disk_bytes as f64 / total_events as f64;
    println!(
        "[BCP1 BENCH] 100,000 mixed MC events -> {} bytes ({:.2} bytes/event, {} segments, ratio vs 150B SQLite = {:.1}x smaller)",
        actual_disk_bytes,
        bpe,
        stats.segment_count,
        150.0 / bpe
    );
    assert_eq!(stats.total_events, total_events as u64);
    assert!(bpe < 10.0, "expected <10 B/event, got {bpe:.2} B/event");
}

#[test]
fn benchmark_100k_chaotic_50_player_interleaved_density() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg);
    let wid = store.dict.intern_world("minecraft:overworld", "world");

    let players: Vec<u32> = (0..50)
        .map(|i| {
            store.dict.intern_player(
                Uuid::from_u128(5000 + i as u128),
                &format!("SurvivalPlayer_{i:02}"),
                1_700_000_000,
                true,
            )
        })
        .collect();
    let blocks: Vec<u32> = [
        "minecraft:stone",
        "minecraft:deepslate",
        "minecraft:dirt",
        "minecraft:grass_block[snowy=false]",
        "minecraft:cobblestone",
        "minecraft:oak_planks",
        "minecraft:spruce_log[axis=y]",
        "minecraft:sand",
        "minecraft:gravel",
        "minecraft:iron_ore",
        "minecraft:coal_ore",
        "minecraft:diamond_ore",
        "minecraft:oak_stairs[facing=north,half=bottom]",
        "minecraft:oak_stairs[facing=east,half=bottom]",
        "minecraft:torch",
        "minecraft:glass_pane[north=true,south=true]",
        "minecraft:chest[facing=south]",
        "minecraft:water[level=0]",
    ]
    .iter()
    .map(|s| store.dict.intern_symbol(s))
    .collect();

    // Track 50 independent players walking/mining/building around 50 distant bases in [-2000, 2000],
    // interleaved round-robin / pseudo-randomly EVERY SINGLE EVENT (worst case for delta coding!).
    let mut pos: Vec<(i32, i32, i32)> = (0..50)
        .map(|i| ((i * 197 % 4000) - 2000, 12 + (i * 7 % 70), (i * 313 % 4000) - 2000))
        .collect();

    let mut rng: u64 = 0xDEAD_BEEF_CAFE_BABEu64;
    let mut next_u64 = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let mut t = 1_700_000_000i64;
    let total_events = 100_000usize;
    for i in 0..total_events {
        if i % 8 == 0 {
            t += 1;
        }
        let r = next_u64();
        let pidx = (r as usize) % players.len();
        let actor = players[pidx];
        let (x, y, z) = &mut pos[pidx];
        *x += ((r >> 8) % 3) as i32 - 1;
        *y = (*y + (((r >> 12) % 3) as i32 - 1)).clamp(-60, 200);
        *z += ((r >> 16) % 3) as i32 - 1;

        let blk = blocks[((r >> 20) as usize) % blocks.len()];
        let kind = match (r >> 28) % 20 {
            0..=9 => ActionKind::BlockBreak,
            10..=16 => ActionKind::BlockPlace,
            17 => ActionKind::BlockInteract,
            18 => ActionKind::ContainerRemove,
            _ => ActionKind::PlayerChat,
        };
        match kind {
            ActionKind::BlockPlace => {
                store.record(wid, t, actor, *x, *y, *z, kind, AIR_SYMBOL_ID, blk, 0, String::new());
            }
            ActionKind::ContainerRemove => {
                store.record(wid, t, actor, *x, *y, *z, kind, blocks[16], blk, (((r >> 36) % 64) + 1) as u32, String::new());
            }
            ActionKind::PlayerChat => {
                store.record(wid, t, actor, *x, *y, *z, kind, 0, 0, 0, format!("msg {} at {},{}", r & 0xFFFF, *x, *z));
            }
            _ => {
                store.record(wid, t, actor, *x, *y, *z, kind, blk, AIR_SYMBOL_ID, 0, String::new());
            }
        }
        store.maybe_seal_one(&mut backend).unwrap();
    }
    store.seal_world(&mut backend, wid).unwrap();

    let actual_disk_bytes = backend.total_bytes();
    let bpe = actual_disk_bytes as f64 / total_events as f64;
    println!(
        "[BCP1 BENCH CHAOTIC 50p] 100,000 interleaved 50-player events -> {} bytes ({:.2} bytes/event, ratio vs 150B SQLite = {:.1}x smaller)",
        actual_disk_bytes,
        bpe,
        150.0 / bpe
    );
    assert!(bpe < 14.0, "expected <14 B/event even for chaotic 50-player interleaved stream, got {bpe:.2}");
}

#[test]
fn wal_replay_deduplicates_already_sealed_events_after_crash_mid_seal() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");

    for i in 0..5 {
        store.record(
            wid,
            1_700_000_000 + i,
            alice,
            i as i32,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
    store.flush_wal(&mut backend).unwrap();
    // Save a copy of the WAL as if `remove_file(wal.bcp)` never completed after `seal_world`.
    let stale_wal = backend.read_file(&wal_path(wid)).unwrap();
    store.seal_world(&mut backend, wid).unwrap();

    // Record 2 new events after the seal and flush them, then prepend the stale WAL.
    for i in 5..7 {
        store.record(
            wid,
            1_700_000_000 + i,
            alice,
            i as i32,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
    store.flush_wal(&mut backend).unwrap();
    let new_wal = backend.read_file(&wal_path(wid)).unwrap();
    let mut combined_wal = stale_wal;
    combined_wal.extend_from_slice(&new_wal);
    backend.write_file(&wal_path(wid), combined_wal).unwrap();

    // Reopening must replay ONLY the 2 unsealed events, not duplicate the 5 sealed ones.
    let reopened = BlockLogStore::open(&backend, cfg);
    let stats = reopened.stats();
    assert_eq!(stats.total_events, 7);
    assert_eq!(stats.hot_events, 2);
}

#[test]
fn decoders_reject_corrupted_and_oversized_headers_without_panicking() {
    use blocklog_core::bloom::AdaptiveBloom;
    use blocklog_core::dict::GlobalDict;

    // RollbackLedger with huge count (would overflow 9 + count * 16 on 32-bit targets).
    let mut bad_rb = Vec::new();
    bad_rb.extend_from_slice(b"BCPR");
    bad_rb.push(1);
    bad_rb.extend_from_slice(&0x1000_0001u32.to_le_bytes());
    let crc = crc32fast::hash(&bad_rb);
    bad_rb.extend_from_slice(&crc.to_le_bytes());
    assert!(RollbackLedger::decode(&bad_rb).is_err());

    // Bloom with truncated payload.
    let mut c = 0usize;
    assert!(AdaptiveBloom::decode(&[4, 0xFF, 0xFF, 0x00], &mut c).is_err());

    // Dict with huge string length.
    let mut bad_dict = Vec::new();
    bad_dict.extend_from_slice(b"BCPD");
    bad_dict.push(1);
    bad_dict.extend_from_slice(&1u32.to_le_bytes()); // 1 world
    bad_dict.extend_from_slice(&u32::MAX.to_le_bytes()); // impossible string len
    let crc = crc32fast::hash(&bad_dict);
    bad_dict.extend_from_slice(&crc.to_le_bytes());
    assert!(GlobalDict::decode(&bad_dict).is_err());

    // Segment with mismatched/huge event_count in header must fail before allocating.
    let mut backend = MemFileBackend::default();
    let mut store = BlockLogStore::open(&backend, BlockLogConfig::default());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");
    store.record(wid, 1_700_000_000, alice, 0, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    let meta = store.seal_world(&mut backend, wid).unwrap().unwrap();
    let mut bytes = backend.read_file(&meta.file_path()).unwrap();
    // Corrupt event_count (at offset 6 + 6 = 12) to u32::MAX and recompute CRC.
    bytes[12..16].copy_from_slice(&u32::MAX.to_le_bytes());
    let body_len = bytes.len() - 4;
    let new_crc = crc32fast::hash(&bytes[..body_len]);
    bytes[body_len..].copy_from_slice(&new_crc.to_le_bytes());
    assert!(decode_segment(&bytes).is_err());
}

#[test]
fn wal_rewrites_cleanly_after_torn_tail_so_subsequent_appends_survive_restart() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");

    // 1. Write 3 events and flush to WAL.
    for i in 0..3 {
        store.record(wid, 1_700_000_000 + i, alice, i as i32, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    store.flush_wal(&mut backend).unwrap();

    // 2. Simulate crash leaving torn bytes at the end of wal.bcp.
    backend.append_file(&wal_path(wid), b"BCPW\x50\x00\x00\x00torn_tail").unwrap();

    // 3. Reopen, record 2 more events, and flush WAL (must rewrite, not append behind torn tail).
    let mut reopened = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(reopened.stats().total_events, 3);
    for i in 3..5 {
        reopened.record(wid, 1_700_000_000 + i, alice, i as i32, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    reopened.flush_wal(&mut backend).unwrap();

    // 4. Reopen a second time — all 5 events must survive!
    let reopened2 = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(reopened2.stats().total_events, 5);
    assert_eq!(reopened2.stats().hot_events, 5);

    // 5. Stale WAL containing only already-sealed events must be removed on next flush_wal.
    let stale_wal = backend.read_file(&wal_path(wid)).unwrap();
    let mut store3 = reopened2;
    store3.seal_world(&mut backend, wid).unwrap();
    backend.write_file(&wal_path(wid), stale_wal).unwrap();
    let mut store4 = BlockLogStore::open(&backend, cfg);
    assert_eq!(store4.stats().total_events, 5);
    assert_eq!(store4.stats().hot_events, 0);
    store4.flush_wal(&mut backend).unwrap();
    assert!(backend.read_file(&wal_path(wid)).is_none());
}

#[test]
fn lookup_result_cap_sets_truncated_flag_and_bounds_memory() {
    use blocklog_core::format::format_page_with_cap;

    let mut backend = MemFileBackend::default();
    let mut cfg = BlockLogConfig::default();
    cfg.max_lookup_results = 100;
    cfg.clamp();

    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");

    // 250 events split across 2 sealed segments + hot tail.
    for i in 0..250 {
        store.record(
            wid,
            1_700_000_000 + i,
            alice,
            i as i32,
            64,
            0,
            ActionKind::BlockBreak,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
        if i == 99 || i == 199 {
            store.seal_world(&mut backend, wid).unwrap();
        }
    }

    let now = 1_700_001_000;
    let args: Vec<String> = ["t:1h", "r:#global"].iter().map(|s| (*s).to_string()).collect();
    let q = parse_query(&args, None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    assert_eq!(q.limit, Some(100));

    let job = store.query_sync(&backend, q);
    assert_eq!(job.matches.len(), 100);
    assert!(job.truncated);
    // Newest events first.
    assert_eq!(job.matches[0].time_sec, 1_700_000_249);

    let page = format_page_with_cap("Lookup", &job.matches, 1, 7, now, true, "/co l", job.truncated);
    assert!(page.last().unwrap().contains("100+ results"));

    // `#count` must NOT cap and must count all 250 events without storing ResolvedEvents.
    let count_args: Vec<String> = ["t:1h", "r:#global", "#count"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let q_count = parse_query(&count_args, None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    assert_eq!(q_count.limit, None);
    let count_job = store.query_sync(&backend, q_count);
    assert_eq!(count_job.total_matched, 250);
    assert!(count_job.matches.is_empty());
    assert!(!count_job.truncated);
}

#[test]
fn cube_radius_extreme_coords_and_symbol_filter_excludes_chat_events() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let tnt1 = store.dict.intern_cause("#tnt");
    let tnt2 = store.dict.intern_cause("#TNT");
    assert_eq!(tnt1, tnt2);
    let stone = store.dict.intern_symbol("minecraft:stone");

    let now = 1_700_001_000;
    // Event at extreme negative coordinate + chat event at origin.
    store.record(wid, now - 10, alice, i32::MIN + 5, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    store.record(wid, now - 5, alice, 0, 64, 0, ActionKind::PlayerChat, 0, 0, 0, "hello".into());
    store.record(wid, now - 4, alice, 0, 64, 0, ActionKind::SessionLogin, 0, 0, 0, String::new());
    store.seal_world(&mut backend, wid).unwrap();

    // CubeRadius at extreme positive coordinate must not overflow i32 subtraction.
    let origin = QueryOrigin { world_id: Some(wid), x: i32::MAX - 5, y: 64, z: 0 };
    let args: Vec<String> = ["t:1h", "r:10"].iter().map(|s| (*s).to_string()).collect();
    let q = parse_query(&args, Some(&origin), &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    let job = store.query_sync(&backend, q);
    assert!(job.matches.is_empty());

    // `i:air` must NOT match PlayerChat or SessionLogin (which carry no symbols).
    let air_args: Vec<String> = ["t:1h", "r:#global", "i:air"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let q_air = parse_query(&air_args, None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    let air_job = store.query_sync(&backend, q_air);
    assert_eq!(air_job.matches.len(), 1);
    assert_eq!(air_job.matches[0].kind, ActionKind::BlockBreak);

    // `e:air` must NOT exclude PlayerChat.
    let ex_air_args: Vec<String> = ["t:1h", "r:#global", "a:chat", "e:air"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let q_ex = parse_query(&ex_air_args, None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    let ex_job = store.query_sync(&backend, q_ex);
    assert_eq!(ex_job.matches.len(), 1);
    assert_eq!(ex_job.matches[0].kind, ActionKind::PlayerChat);

    // Purge must reject time ranges (`t:2h-1h`).
    let bad_purge: Vec<String> = ["t:2h-1h"].iter().map(|s| (*s).to_string()).collect();
    assert!(parse_query(&bad_purge, None, &store.dict, &cfg, now, QueryMode::Purge).is_err());
    let good_purge: Vec<String> = ["t:30d"].iter().map(|s| (*s).to_string()).collect();
    assert!(parse_query(&good_purge, None, &store.dict, &cfg, now, QueryMode::Purge).is_ok());
}

#[test]
fn chunked_wal_flush_and_rewrite_roundtrip_burst() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    assert_eq!(cfg.segment_target_events, 16_384);

    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let tnt = store.dict.intern_cause("#tnt");
    let stone = store.dict.intern_symbol("minecraft:stone");

    // Record 10,000 events (> 2 WAL chunks of 4,096) in one burst before flushing.
    let burst = 10_000usize;
    for i in 0..burst {
        store.record(
            wid,
            1_700_000_000 + (i as i64 / 100),
            tnt,
            (i % 64) as i32,
            64,
            (i / 64) as i32,
            ActionKind::BlockExplode,
            stone,
            AIR_SYMBOL_ID,
            0,
            String::new(),
        );
    }
    assert_eq!(store.flush_wal(&mut backend).unwrap(), burst);

    // Append trailing garbage so reopen triggers the chunked `wal_needs_rewrite` path.
    backend.append_file(&wal_path(wid), b"BCPW\xff\x00\x00\x00torn").unwrap();
    let mut reopened = BlockLogStore::open(&backend, cfg.clone());
    assert_eq!(reopened.stats().hot_events, burst);
    reopened.record(wid, 1_700_000_999, tnt, 0, 64, 0, ActionKind::BlockExplode, stone, AIR_SYMBOL_ID, 0, String::new());
    assert_eq!(reopened.flush_wal(&mut backend).unwrap(), 1);

    let reopened2 = BlockLogStore::open(&backend, cfg);
    assert_eq!(reopened2.stats().hot_events, burst + 1);
}

#[test]
fn multi_world_scan_limit_keeps_newest_events_and_early_exits_older_segments() {
    let mut backend = MemFileBackend::default();
    let mut cfg = BlockLogConfig::default();
    cfg.max_lookup_results = 100;
    cfg.clamp();

    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let w0 = store.dict.intern_world("minecraft:overworld", "world");
    let w1 = store.dict.intern_world("minecraft:the_nether", "world_nether");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");

    // 1. World 0 ancient segment: t = 500..599 (100 events).
    for i in 0..100 {
        store.record(w0, 500 + i, alice, i as i32, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    store.seal_world(&mut backend, w0).unwrap();

    // 2. World 0 wide segment: 120 older events at t = 1100..1219 + 1 newer event at t = 2000.
    for i in 0..120 {
        store.record(w0, 1100 + i, alice, i as i32, 64, 1, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    store.record(w0, 2000, alice, 0, 64, 1, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    store.seal_world(&mut backend, w0).unwrap();

    // 3. World 1 segment: 100 events at t = 1500..1599 (newer than w0's 1100..1219, older than 2000).
    for i in 0..100 {
        store.record(w1, 1500 + i, alice, i as i32, 64, 2, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    store.seal_world(&mut backend, w1).unwrap();

    // Query across all worlds (sealed segments only, no hot events):
    // Must scan w0 wide (max_time=2000) AND w1 (max_time=1599), return t=2000 + 99 from w1 (1599..1501),
    // and early-exit before scanning w0 ancient (max_time=599 < 1501).
    let args: Vec<String> = ["t:10h", "r:#global"].iter().map(|s| (*s).to_string()).collect();
    let q_sealed = parse_query(&args, None, &store.dict, &cfg, 3000, QueryMode::Lookup).unwrap();
    let job_sealed = store.query_sync(&backend, q_sealed);
    assert_eq!(job_sealed.matches.len(), 100);
    assert!(job_sealed.truncated);
    assert_eq!(job_sealed.scanned_segments, 2, "ancient segment must be skipped via early-exit");
    assert_eq!(job_sealed.matches[0].time_sec, 2000);
    assert_eq!(job_sealed.matches[0].world_id, w0);
    assert_eq!(job_sealed.matches[1].time_sec, 1599);
    assert_eq!(job_sealed.matches[1].world_id, w1);
    assert_eq!(job_sealed.matches[99].time_sec, 1501);
    assert_eq!(job_sealed.matches[99].world_id, w1);

    // Now add hot events in both worlds: w0 has 100 older hot events (2100..2199), w1 has 60 newer hot events (2500..2559).
    for i in 0..100 {
        store.record(w0, 2100 + i, alice, i as i32, 64, 3, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    for i in 0..60 {
        store.record(w1, 2500 + i, alice, i as i32, 64, 4, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    let q_hot = parse_query(&args, None, &store.dict, &cfg, 3000, QueryMode::Lookup).unwrap();
    let job_hot = store.query_sync(&backend, q_hot);
    assert_eq!(job_hot.matches.len(), 100);
    assert!(job_hot.truncated);
    assert_eq!(job_hot.scanned_segments, 0, "hot buffers alone satisfy top-100; all sealed segments skipped");
    assert_eq!(job_hot.matches[0].time_sec, 2559);
    assert_eq!(job_hot.matches[0].world_id, w1);
    assert_eq!(job_hot.matches[59].time_sec, 2500);
    assert_eq!(job_hot.matches[59].world_id, w1);
    assert_eq!(job_hot.matches[60].time_sec, 2199);
    assert_eq!(job_hot.matches[60].world_id, w0);
    assert_eq!(job_hot.matches[99].time_sec, 2160);
    assert_eq!(job_hot.matches[99].world_id, w0);
}

#[test]
fn purge_optimize_repacks_boundary_segment_rewrites_chunked_wal_and_prunes_rollbacks() {
    let mut backend = MemFileBackend::default();
    let cfg = BlockLogConfig::default();
    let mut store = BlockLogStore::open(&backend, cfg.clone());
    let wid = store.dict.intern_world("minecraft:overworld", "world");
    let alice = store.dict.intern_cause("Alice");
    let stone = store.dict.intern_symbol("minecraft:stone");

    let cutoff = 1_700_005_000i64;

    // Segment 0: entirely older than cutoff (50 events, seq 1..=50).
    let mut old_seqs = Vec::new();
    for i in 0..50 {
        old_seqs.push(store.record(wid, cutoff - 1000 + i, alice, i as i32, 64, 0, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new()));
    }
    store.seal_world(&mut backend, wid).unwrap();

    // Segment 1: straddles cutoff (30 old + 40 surviving, seq 51..=120).
    let mut boundary_old_seqs = Vec::new();
    for i in 0..30 {
        boundary_old_seqs.push(store.record(wid, cutoff - 100 + i, alice, i as i32, 64, 1, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new()));
    }
    let mut boundary_keep_seqs = Vec::new();
    for i in 0..40 {
        boundary_keep_seqs.push(store.record(wid, cutoff + i, alice, i as i32, 64, 1, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new()));
    }
    store.seal_world(&mut backend, wid).unwrap();

    // Hot buffer: 500 old + 4,500 surviving (> WAL_FRAME_CHUNK_EVENTS=4,096) to exercise chunked WAL rewrite on purge.
    for i in 0..500 {
        store.record(wid, cutoff - 500 + i, alice, (i % 64) as i32, 64, 2, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    for i in 0..4_500 {
        store.record(wid, cutoff + 100 + (i / 100), alice, (i % 64) as i32, 64, 3, ActionKind::BlockBreak, stone, AIR_SYMBOL_ID, 0, String::new());
    }
    store.flush_wal(&mut backend).unwrap();

    // Mark seq_ids in both dropped and surviving ranges as rolled back.
    store.mark_rolled_back(&mut backend, wid, &[old_seqs[0], boundary_old_seqs[0], boundary_keep_seqs[0]]).unwrap();
    assert!(store.is_rolled_back(wid, old_seqs[0]));
    assert!(store.is_rolled_back(wid, boundary_old_seqs[0]));
    assert!(store.is_rolled_back(wid, boundary_keep_seqs[0]));

    let rep = store.purge(&mut backend, cutoff, Some(wid), true).unwrap();
    assert_eq!(rep.segments_dropped, 1);
    assert_eq!(rep.segments_repacked, 1);
    assert_eq!(rep.events_removed, 50 + 30 + 500);
    assert_eq!(store.stats().segment_count, 1);
    assert_eq!(store.stats().hot_events, 4_500);
    assert_eq!(store.stats().total_events, 40 + 4_500);

    // Reopen from storage to verify repacked segment, chunked WAL, and pruned rollback ledger persisted cleanly.
    let reopened = BlockLogStore::open(&backend, cfg);
    assert_eq!(reopened.stats().segment_count, 1);
    assert_eq!(reopened.stats().hot_events, 4_500);
    assert_eq!(reopened.stats().total_events, 40 + 4_500);
    assert!(!reopened.is_rolled_back(wid, old_seqs[0]), "dropped segment rollback marker should be pruned");
    assert!(!reopened.is_rolled_back(wid, boundary_old_seqs[0]), "dropped boundary prefix rollback marker should be pruned");
    assert!(reopened.is_rolled_back(wid, boundary_keep_seqs[0]), "surviving rollback marker must be preserved");
}

#[test]
fn granular_lookup_permission_mask_enforcement() {
    use blocklog_core::query::{LOOKUP_PERMISSION_MASKS, apply_lookup_permission_mask};

    // Every ActionKind bit must be represented by at least one granular lookup permission node.
    let union_mask = LOOKUP_PERMISSION_MASKS.iter().fold(0u32, |acc, &(_, m)| acc | m);
    assert_eq!(union_mask, ActionKind::ALL_MASK);

    let cfg = BlockLogConfig::default();
    let store = BlockLogStore::open(&MemFileBackend::default(), cfg.clone());
    let now = 1_700_000_000;

    let chat_mask = LOOKUP_PERMISSION_MASKS
        .iter()
        .find(|&&(n, _)| n == "coreprotect.lookup.chat")
        .unwrap()
        .1;
    let block_mask = LOOKUP_PERMISSION_MASKS
        .iter()
        .find(|&&(n, _)| n == "coreprotect.lookup.block")
        .unwrap()
        .1;

    // 1. No permissions at all -> rejected.
    let mut q_none = parse_query(&["t:1h".into()], None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    assert!(apply_lookup_permission_mask(&mut q_none, 0).is_err());

    // 2. Implicit lookup with only `coreprotect.lookup.chat` -> narrowed to PlayerChat.
    let mut q_implicit = parse_query(&["t:1h".into()], None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    assert!(!q_implicit.explicit_action_filter);
    apply_lookup_permission_mask(&mut q_implicit, chat_mask).unwrap();
    assert_eq!(q_implicit.action_mask, ActionKind::PlayerChat.bit());

    // 3. Explicit `a:chat` with chat perm -> allowed.
    let mut q_chat = parse_query(&["t:1h".into(), "a:chat".into()], None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    assert!(q_chat.explicit_action_filter);
    assert!(apply_lookup_permission_mask(&mut q_chat, chat_mask).is_ok());

    // 4. Explicit `a:block` or `a:chat,command` with only chat perm -> rejected.
    let mut q_block = parse_query(&["t:1h".into(), "a:block".into()], None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    assert!(apply_lookup_permission_mask(&mut q_block, chat_mask).is_err());
    let mut q_mixed = parse_query(&["t:1h".into(), "a:chat,command".into()], None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    assert!(apply_lookup_permission_mask(&mut q_mixed, chat_mask).is_err());

    // 5. Full `coreprotect.lookup` (ALL_MASK) allows everything unchanged.
    let mut q_all = parse_query(&["t:1h".into(), "a:block,chat".into()], None, &store.dict, &cfg, now, QueryMode::Lookup).unwrap();
    apply_lookup_permission_mask(&mut q_all, ActionKind::ALL_MASK).unwrap();
    assert_eq!(q_all.action_mask, block_mask & !ActionKind::BlockInteract.bit() & !ActionKind::SignText.bit() | ActionKind::PlayerChat.bit());
}
