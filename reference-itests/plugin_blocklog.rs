//! End-to-end integration test for `blocklog` (`blocklog.wasm`)
//! running inside a real `TestServer` with real `FakeClient` gameplay packets:
//! 1. Boot + default `config.yml` generation + `/co status`
//! 2. Block place & block break logging + `/co inspect` click interception (non-destructive)
//! 3. Chest container transaction logging (`ContainerOpen` -> `shift_click_open` -> `MenuClose`)
//! 4. Chat, command, and session logging (`/co lookup a:chat|command|session`)
//! 5. `#preview`, `/co rollback`, `/co restore`, and `/co undo` mutating real world blocks
//! 6. `/co compact` sealing a real `.bcp` columnar segment on disk + `/co purge` O(1) drop

use std::path::{Path, PathBuf};
use std::time::Duration;

use beichen_net::offline_uuid;
use beichen_player::PermSnapshot;
use beichen_server::level::LevelId;
use beichen_testkit::{FakeClient, TestServer};
use mc_data::math::BlockPos;
use mc_protocol::item::{ItemStack, Slot};
use mc_protocol::packets::play_clientbound_ui as up;
use mc_protocol::text::{Text, TextContent};

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/profiles")
}

fn blocklog_wasm_built() -> bool {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    ["release", "debug"].into_iter().any(|p| {
        beichen_testkit::plugin_wasm_dir(&root)
            .join(p)
            .join("blocklog.wasm")
            .is_file()
    })
}

fn grant(srv: &mut TestServer, name: &str, nodes: &[(&str, bool)]) {
    srv.server.set_player_perms(
        offline_uuid(name),
        Some(PermSnapshot::from_nodes(nodes.iter().copied())),
    );
    srv.tick();
}

fn set_hotbar(srv: &mut TestServer, name: &str, hotbar_idx: usize, item: &str, count: i32) {
    let flat = 36 + hotbar_idx;
    let stack = ItemStack {
        item: mc_data::item::Item::from_name(item).expect("valid item"),
        count,
        patch: Default::default(),
    };
    let p = srv.player_mut(name);
    p.inventory.slots[flat] = Slot(Some(stack));
    p.inventory.dirty.insert(flat);
    srv.tick();
}

fn block_name(srv: &TestServer, pos: BlockPos) -> String {
    let state = srv.server.get_block(LevelId::OVERWORLD, pos);
    state.block().name().to_string()
}

fn text_to_plain(t: &Text) -> String {
    let mut out = String::new();
    if let TextContent::Text(s) = &t.content {
        out.push_str(s);
    }
    for child in &t.extra {
        out.push_str(&text_to_plain(child));
    }
    out
}

fn system_chat_text(c: &FakeClient) -> String {
    c.all::<up::SystemChat>()
        .into_iter()
        .map(|m| text_to_plain(&m.content))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn blocklog_wasm_full_e2e_logging_inspect_containers_rollback_restore_compact_purge() {
    if !blocklog_wasm_built() {
        assert!(
            std::env::var("BEICHEN_REQUIRE_PLUGIN_WASM").is_err(),
            "blocklog.wasm absent"
        );
        eprintln!("skipping: blocklog.wasm absent");
        return;
    }

    let mut srv = TestServer::with_profile_dir("test-blocklog", fixtures_dir())
        .expect("boot test-blocklog profile");
    beichen_server::plugins::install(&mut srv.server);
    srv.setup_platform();

    // Verify auto-generated config.yml and `/co status`.
    beichen_world::fswriter::drain();
    let cp_dir = srv
        .server
        .core.config
        .plugins_dir
        .as_ref()
        .expect("plugins_dir")
        .join("blocklog");
    assert!(
        cp_dir.join("config.yml").is_file(),
        "default config.yml should be written on first enable"
    );
    let status0 = srv.cmd("co status");
    assert!(
        status0.contains("BCP1") && status0.contains("Columnar DEFLATE"),
        "unexpected /co status output: {status0}"
    );

    // Connect Alice (player) and Staff (inspector/admin).
    let mut alice = FakeClient::connect(&mut srv, "Alice");
    let mut staff = FakeClient::connect(&mut srv, "Staff");
    grant(&mut srv, "Staff", &[("coreprotect.*", true)]);

    // Place a stable stone platform at y=64 and clear y=65..67 around (10, 64, 10).
    let floor_pos = BlockPos { x: 10, y: 64, z: 10 };
    let placed_pos = BlockPos { x: 10, y: 65, z: 10 };
    let break_pos = BlockPos { x: 12, y: 65, z: 10 };
    let chest_pos = BlockPos { x: 11, y: 65, z: 10 };
    let _ = srv.cmd("setblock 10 64 10 minecraft:stone");
    let _ = srv.cmd("setblock 11 64 10 minecraft:stone");
    let _ = srv.cmd("setblock 12 64 10 minecraft:stone");
    let _ = srv.cmd("setblock 10 65 10 minecraft:air");
    let _ = srv.cmd("setblock 12 65 10 minecraft:dirt");
    let _ = srv.cmd("setblock 11 65 10 minecraft:chest");
    srv.tick();

    // Seed 16 diamonds into slot 0 of the chest at (11, 65, 10).
    {
        let be = mc_nbt::snbt::parse_compound(
            "{id:\"minecraft:chest\",x:11,y:65,z:10,Items:[{Slot:0b,id:\"minecraft:diamond\",count:16}]}",
        )
        .expect("chest block entity nbt");
        srv.server
            .level_mut(LevelId::OVERWORLD)
            .world
            .set_block_entity(chest_pos, be);
    }

    // Position Alice & Staff right next to the test blocks.
    alice.move_to(&mut srv, 10.5, 65.0, 12.5, true);
    staff.move_to(&mut srv, 12.5, 65.0, 12.5, true);
    let _ = srv.cmd("gamemode survival Alice");
    let _ = srv.cmd("gamemode creative Staff");
    srv.tick();

    // 1. Alice places cobblestone on top of (10, 64, 10) -> lands at (10, 65, 10).
    set_hotbar(&mut srv, "Alice", 0, "minecraft:cobblestone", 16);
    alice.set_held(&mut srv, 0);
    alice.place(&mut srv, floor_pos, 1); // face 1 = Up
    srv.tick();
    assert_eq!(
        block_name(&srv, placed_pos),
        "minecraft:cobblestone",
        "Alice should have placed cobblestone"
    );

    // 2. Alice breaks the dirt block at (12, 65, 10).
    alice.dig_ticks(&mut srv, break_pos, 1, 20);
    srv.tick();
    assert_eq!(
        block_name(&srv, break_pos),
        "minecraft:air",
        "Alice should have broken the dirt block"
    );

    // 3. Alice opens the chest at (11, 65, 10), shift-clicks the 16 diamonds out, and closes it!
    alice.place(&mut srv, chest_pos, 1);
    srv.tick();
    alice.shift_click_open(&mut srv, 0);
    srv.tick();
    alice.close_menu(&mut srv);
    srv.tick();

    // 4. Alice chats and runs a command.
    alice.chat_send(&mut srv, "hello blocklog test");
    alice.command(&mut srv, "help");
    srv.tick();

    // 5. Verify `/co lookup` across blocks, containers, chat, commands, and sessions!
    let l_block = srv.cmd("co lookup u:Alice a:block r:#global");
    assert!(
        l_block.contains("placed") && l_block.contains("#cobblestone") && l_block.contains("broke") && l_block.contains("#dirt"),
        "expected Alice block place + break in lookup, got:\n{l_block}"
    );
    let l_cont = srv.cmd("co lookup u:Alice a:container r:#global");
    assert!(
        l_cont.contains("removed") && l_cont.contains("x16") && l_cont.contains("#diamond"),
        "expected Alice container remove x16 #diamond in lookup, got:\n{l_cont}"
    );
    let l_chat = srv.cmd("co lookup u:Alice a:chat r:#global");
    assert!(
        l_chat.contains("hello blocklog test"),
        "expected Alice chat in lookup, got:\n{l_chat}"
    );
    let l_cmd = srv.cmd("co lookup u:Alice a:command r:#global");
    assert!(
        l_cmd.contains("/help"),
        "expected Alice command in lookup, got:\n{l_cmd}"
    );
    let l_sess = srv.cmd("co lookup u:Alice a:session r:#global");
    assert!(
        l_sess.contains("logged in"),
        "expected Alice login session in lookup, got:\n{l_sess}"
    );

    // 6. Staff toggles `/co i` and left-clicks Alice's cobblestone in creative mode:
    //    must cancel break (block stays cobblestone!) AND show Alice's history in chat!
    staff.clear_journal();
    staff.command(&mut srv, "co i");
    srv.tick();
    staff.start_dig(&mut srv, placed_pos, 1);
    srv.tick();
    assert_eq!(
        block_name(&srv, placed_pos),
        "minecraft:cobblestone",
        "inspect left-click must NOT break the inspected block"
    );
    let staff_chat = system_chat_text(&staff);
    assert!(
        staff_chat.contains("Inspector enabled") && staff_chat.contains("Alice") && staff_chat.contains("cobblestone"),
        "expected inspect chat output for Staff, got:\n{staff_chat}"
    );

    // 7. Preview rollback must NOT mutate blocks.
    let preview = srv.cmd("co rollback u:Alice t:1h r:#global #preview");
    assert!(
        preview.contains("Preview") && preview.contains("2 blocks"),
        "expected preview showing 2 blocks, got:\n{preview}"
    );
    assert_eq!(block_name(&srv, placed_pos), "minecraft:cobblestone");
    assert_eq!(block_name(&srv, break_pos), "minecraft:air");

    // 8. Real `/co rollback` reverts cobblestone -> air AND air -> dirt!
    let rb = srv.cmd("co rollback u:Alice t:1h r:#global");
    assert!(
        rb.contains("Rollback finished") && rb.contains("2 blocks"),
        "expected Rollback finished 2 blocks, got:\n{rb}"
    );
    assert_eq!(
        block_name(&srv, placed_pos),
        "minecraft:air",
        "rollback must remove Alice's placed cobblestone"
    );
    assert_eq!(
        block_name(&srv, break_pos),
        "minecraft:dirt",
        "rollback must restore Alice's broken dirt"
    );

    // 9. Real `/co restore` re-applies Alice's changes!
    let rs = srv.cmd("co restore u:Alice t:1h r:#global");
    assert!(
        rs.contains("Restore finished") && rs.contains("2 blocks"),
        "expected Restore finished 2 blocks, got:\n{rs}"
    );
    assert_eq!(block_name(&srv, placed_pos), "minecraft:cobblestone");
    assert_eq!(block_name(&srv, break_pos), "minecraft:air");

    // 10. `/co undo` flips the restore back!
    let undo = srv.cmd("co undo");
    assert!(
        undo.contains("Rollback finished") && undo.contains("2 blocks"),
        "expected /co undo to roll back the restore, got:\n{undo}"
    );
    assert_eq!(block_name(&srv, placed_pos), "minecraft:air");
    assert_eq!(block_name(&srv, break_pos), "minecraft:dirt");

    // 11. `/co compact` seals a real BCP1 segment on disk + `/co purge t:0s` drops it in O(1).
    let compact = srv.cmd("co compact");
    assert!(
        compact.contains("Compacted 1 world"),
        "expected Compacted 1 world, got:\n{compact}"
    );
    beichen_world::fswriter::drain();
    assert!(cp_dir.join("dict.bin").is_file(), "dict.bin missing");
    assert!(cp_dir.join("manifest.bin").is_file(), "manifest.bin missing");
    assert!(
        cp_dir.join("w/0/seg_00000000.bcp").is_file(),
        "compressed columnar segment missing"
    );
    assert!(cp_dir.join("w/0/rb.bin").is_file(), "rollback ledger rb.bin missing");

    // Verify lookup still reads cleanly from the compressed `.bcp` segment on disk!
    let l_after_compact = srv.cmd("co lookup u:Alice a:block r:#global");
    assert!(
        l_after_compact.contains("#cobblestone") && l_after_compact.contains("#dirt"),
        "lookup from compacted .bcp segment failed:\n{l_after_compact}"
    );

    // Verify O(1) purge unlinks the old segment file off disk cleanly!
    std::thread::sleep(Duration::from_millis(1100));
    let purge = srv.cmd("co purge t:0s");
    assert!(
        purge.contains("Purge complete") && purge.contains("1 segments dropped"),
        "expected /co purge t:0s to drop 1 segment, got:\n{purge}"
    );
    beichen_world::fswriter::drain();
    assert!(
        !cp_dir.join("w/0/seg_00000000.bcp").exists(),
        "purged segment file must be removed from disk"
    );
}

#[test]
fn blocklog_wasm_persists_wal_and_segments_across_plugin_restart() {
    if !blocklog_wasm_built() {
        assert!(
            std::env::var("BEICHEN_REQUIRE_PLUGIN_WASM").is_err(),
            "blocklog.wasm absent"
        );
        return;
    }

    let mut srv = TestServer::with_profile_dir("test-blocklog", fixtures_dir())
        .expect("boot test-blocklog profile");
    beichen_server::plugins::install(&mut srv.server);
    srv.setup_platform();

    let mut bob = FakeClient::connect(&mut srv, "Bob");
    let floor = BlockPos { x: 20, y: 64, z: 20 };
    let placed = BlockPos { x: 20, y: 65, z: 20 };
    let _ = srv.cmd("setblock 20 64 20 minecraft:stone");
    let _ = srv.cmd("setblock 20 65 20 minecraft:air");
    bob.move_to(&mut srv, 20.5, 65.0, 22.5, true);
    let _ = srv.cmd("gamemode survival Bob");
    set_hotbar(&mut srv, "Bob", 0, "minecraft:oak_planks", 8);
    bob.set_held(&mut srv, 0);
    bob.place(&mut srv, floor, 1);
    srv.tick();
    assert_eq!(block_name(&srv, placed), "minecraft:oak_planks");

    // Rollback Bob's planks, then gracefully disable + reinstall plugins (simulates server restart).
    let rb = srv.cmd("co rollback u:Bob t:1h r:#global");
    assert!(rb.contains("Rollback finished"), "unexpected rb: {rb}");
    assert_eq!(block_name(&srv, placed), "minecraft:air");

    // Disable `srv` (triggers `on_disable` WAL + manifest + dict + rb.bin flush) and drain async fs writes.
    let mut game = srv
        .server
        .services.game
        .take()
        .into_inner()
        .expect("blocklog guest installed");
    game.on_shutdown(&mut srv.server);
    beichen_world::fswriter::drain();

    let dir1 = srv
        .server
        .core.config
        .plugins_dir
        .clone()
        .expect("plugins_dir")
        .join("blocklog");
    assert!(dir1.join("dict.bin").is_file(), "dict.bin must be flushed on shutdown");
    assert!(dir1.join("w/0/wal.bcp").is_file(), "wal.bcp must be flushed on shutdown");
    assert!(dir1.join("w/0/rb.bin").is_file(), "rb.bin must be flushed on shutdown");

    // Cold-boot a completely fresh TestServer + fresh Wasmtime instance seeded with the persisted files!
    let mut srv2 = TestServer::with_profile_dir("test-blocklog", fixtures_dir())
        .expect("cold-boot second test-blocklog server");
    let dir2 = srv2
        .server
        .core.config
        .plugins_dir
        .clone()
        .expect("plugins_dir")
        .join("blocklog");
    copy_dir_recursive(&dir1, &dir2);
    beichen_server::plugins::install(&mut srv2.server);
    srv2.setup_platform();
    let _ = srv2.cmd("setblock 20 65 20 minecraft:air");
    srv2.tick();

    // After cold restart, lookup sees Bob's oak_planks from replayed WAL AND `/co restore` reads `rb.bin`!
    let l = srv2.cmd("co lookup u:Bob a:block r:#global");
    assert!(
        l.contains("#oak_planks") && l.contains("placed"),
        "WAL replay after cold restart failed:\n{l}"
    );
    let rs = srv2.cmd("co restore u:Bob t:1h r:#global");
    assert!(
        rs.contains("Restore finished") && rs.contains("1 blocks"),
        "restore after cold restart failed:\n{rs}"
    );
    assert_eq!(block_name(&srv2, placed), "minecraft:oak_planks");
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let target = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_recursive(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}
