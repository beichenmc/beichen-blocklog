//! Global string/actor/world dictionary (`dict.bin`).
//!
//! Interns world keys, players/causes, and block states / item IDs / entity types
//! once into dense integer IDs so segments store 1-2 byte varints instead of repeated strings.

use std::collections::HashMap;
use uuid::Uuid;

const DICT_MAGIC: &[u8; 4] = b"BCPD";
const DICT_VERSION: u8 = 1;

pub const AIR_SYMBOL_ID: u32 = 0;
pub const AIR_SYMBOL_NAME: &str = "minecraft:air";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorldEntry {
    pub id: u16,
    /// Dimension key, e.g. `"minecraft:overworld"`.
    pub key: String,
    /// Bukkit-style folder name, e.g. `"world"`, `"world_nether"`.
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorEntry {
    pub id: u32,
    pub name: String,
    pub uuid: Option<[u8; 16]>,
    /// Historical `(changed_at_sec, old_name)` records when a player renames.
    pub past_names: Vec<(i64, String)>,
}

#[derive(Debug, Clone)]
pub struct GlobalDict {
    worlds: Vec<WorldEntry>,
    world_by_key: HashMap<String, u16>,
    world_by_name: HashMap<String, u16>,

    actors: Vec<ActorEntry>,
    actor_by_uuid: HashMap<[u8; 16], u32>,
    actor_by_name: HashMap<String, u32>,

    symbols: Vec<String>,
    symbol_by_str: HashMap<String, u32>,

    dirty: bool,
}

impl Default for GlobalDict {
    fn default() -> Self {
        Self::new()
    }
}

impl GlobalDict {
    pub fn new() -> Self {
        let mut dict = Self {
            worlds: Vec::new(),
            world_by_key: HashMap::new(),
            world_by_name: HashMap::new(),
            actors: Vec::new(),
            actor_by_uuid: HashMap::new(),
            actor_by_name: HashMap::new(),
            symbols: Vec::new(),
            symbol_by_str: HashMap::new(),
            dirty: false,
        };
        // Reserve symbol ID 0 for minecraft:air so air always encodes as 0x00.
        dict.symbols.push(AIR_SYMBOL_NAME.to_string());
        dict.symbol_by_str
            .insert(AIR_SYMBOL_NAME.to_string(), AIR_SYMBOL_ID);
        dict
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    pub fn clear_dirty(&mut self) {
        self.dirty = false;
    }

    pub fn world_count(&self) -> usize {
        self.worlds.len()
    }

    pub fn actor_count(&self) -> usize {
        self.actors.len()
    }

    pub fn symbol_count(&self) -> usize {
        self.symbols.len()
    }

    pub fn worlds(&self) -> &[WorldEntry] {
        &self.worlds
    }

    pub fn actors(&self) -> &[ActorEntry] {
        &self.actors
    }

    pub fn symbols(&self) -> &[String] {
        &self.symbols
    }

    /// Intern a world by dimension key + Bukkit name.
    pub fn intern_world(&mut self, key: &str, name: &str) -> u16 {
        let key_lc = key.to_ascii_lowercase();
        if let Some(&id) = self.world_by_key.get(&key_lc) {
            if let Some(entry) = self.worlds.get_mut(id as usize)
                && !name.is_empty()
                && entry.name != name
            {
                entry.name = name.to_string();
                self.world_by_name.insert(name.to_ascii_lowercase(), id);
                self.dirty = true;
            }
            return id;
        }
        let id = self.worlds.len() as u16;
        let resolved_name = if name.is_empty() {
            default_world_name(key)
        } else {
            name.to_string()
        };
        self.worlds.push(WorldEntry {
            id,
            key: key.to_string(),
            name: resolved_name.clone(),
        });
        self.world_by_key.insert(key_lc, id);
        self.world_by_name
            .insert(resolved_name.to_ascii_lowercase(), id);
        self.dirty = true;
        id
    }

    pub fn world(&self, id: u16) -> Option<&WorldEntry> {
        self.worlds.get(id as usize)
    }

    /// Find world ID by dimension key OR Bukkit name (case-insensitive).
    pub fn find_world(&self, query: &str) -> Option<u16> {
        let q = query.to_ascii_lowercase();
        if let Some(&id) = self.world_by_key.get(&q) {
            return Some(id);
        }
        if let Some(&id) = self.world_by_name.get(&q) {
            return Some(id);
        }
        // Also try prefixing minecraft: (e.g., "overworld" -> "minecraft:overworld").
        let prefixed = format!("minecraft:{q}");
        self.world_by_key.get(&prefixed).copied()
    }

    /// Intern a real player by UUID + username. Records username changes automatically.
    pub fn intern_player(&mut self, uuid: Uuid, name: &str, now_sec: i64, track_renames: bool) -> u32 {
        let bytes = *uuid.as_bytes();
        if let Some(&id) = self.actor_by_uuid.get(&bytes) {
            let entry = &mut self.actors[id as usize];
            if !name.is_empty() && entry.name != name {
                if track_renames {
                    entry.past_names.push((now_sec, entry.name.clone()));
                }
                entry.name = name.to_string();
                self.actor_by_name.insert(name.to_ascii_lowercase(), id);
                self.dirty = true;
            }
            return id;
        }
        let id = self.actors.len() as u32;
        self.actors.push(ActorEntry {
            id,
            name: name.to_string(),
            uuid: Some(bytes),
            past_names: Vec::new(),
        });
        self.actor_by_uuid.insert(bytes, id);
        self.actor_by_name.insert(name.to_ascii_lowercase(), id);
        self.dirty = true;
        id
    }

    /// Intern a synthetic cause (e.g. `#tnt`, `#creeper`, `#explosion`, `#decay`, `#portal`).
    pub fn intern_cause(&mut self, name: &str) -> u32 {
        if !name.bytes().any(|b| b.is_ascii_uppercase())
            && let Some(&id) = self.actor_by_name.get(name)
        {
            return id;
        }
        let key = name.to_ascii_lowercase();
        if let Some(&id) = self.actor_by_name.get(&key) {
            return id;
        }
        let id = self.actors.len() as u32;
        self.actors.push(ActorEntry {
            id,
            name: name.to_string(),
            uuid: None,
            past_names: Vec::new(),
        });
        self.actor_by_name.insert(key, id);
        self.dirty = true;
        id
    }

    pub fn actor_name(&self, id: u32) -> &str {
        self.actors
            .get(id as usize)
            .map(|a| a.name.as_str())
            .unwrap_or("#unknown")
    }

    pub fn actor(&self, id: u32) -> Option<&ActorEntry> {
        self.actors.get(id as usize)
    }

    /// Resolve an actor query string (current name, historical name, or UUID) to matching actor IDs.
    pub fn find_actors(&self, query: &str) -> Vec<u32> {
        let q = query.trim().to_ascii_lowercase();
        if q.is_empty() {
            return Vec::new();
        }
        if let Ok(uuid) = Uuid::parse_str(&q)
            && let Some(&id) = self.actor_by_uuid.get(uuid.as_bytes())
        {
            return vec![id];
        }
        let mut out = Vec::new();
        for a in &self.actors {
            if a.name.eq_ignore_ascii_case(&q)
                || a.past_names.iter().any(|(_, old)| old.eq_ignore_ascii_case(&q))
            {
                out.push(a.id);
            }
        }
        out
    }

    /// Intern a block state, item ID, or entity type string.
    pub fn intern_symbol(&mut self, sym: &str) -> u32 {
        if sym.is_empty() || sym == AIR_SYMBOL_NAME {
            return AIR_SYMBOL_ID;
        }
        if let Some(&id) = self.symbol_by_str.get(sym) {
            return id;
        }
        let id = self.symbols.len() as u32;
        self.symbols.push(sym.to_string());
        self.symbol_by_str.insert(sym.to_string(), id);
        self.dirty = true;
        id
    }

    pub fn symbol(&self, id: u32) -> &str {
        self.symbols
            .get(id as usize)
            .map(|s| s.as_str())
            .unwrap_or(AIR_SYMBOL_NAME)
    }

    /// Find every symbol ID matching a user filter like `"stone"`, `"minecraft:stone"`,
    /// or `"oak_stairs[facing=north]"`.
    ///
    /// A filter without `[...]` matches both the bare block/item name and any state with
    /// properties (`stone` matches `minecraft:stone` and `minecraft:stone[...]` if any;
    /// `oak_stairs` matches `minecraft:oak_stairs[facing=north,half=bottom]`).
    pub fn matching_symbols(&self, filter: &str) -> Vec<u32> {
        let raw = filter.trim().to_ascii_lowercase();
        if raw.is_empty() {
            return Vec::new();
        }
        let normalized = if raw.contains(':') {
            raw
        } else {
            format!("minecraft:{raw}")
        };
        let has_props = normalized.contains('[');
        let mut out = Vec::new();
        for (idx, s) in self.symbols.iter().enumerate() {
            let s_lc = s.to_ascii_lowercase();
            let matched = if has_props {
                s_lc == normalized
            } else {
                let base = s_lc.split_once('[').map(|(b, _)| b).unwrap_or(&s_lc);
                base == normalized
            };
            if matched {
                out.push(idx as u32);
            }
        }
        out
    }

    /// Strip `"minecraft:"` prefix and optional blockstate properties for concise chat display.
    pub fn short_symbol(sym: &str) -> String {
        let base = sym.split_once('[').map(|(b, _)| b).unwrap_or(sym);
        base.strip_prefix("minecraft:").unwrap_or(base).to_string()
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(4096);
        buf.extend_from_slice(DICT_MAGIC);
        buf.push(DICT_VERSION);

        write_u32(&mut buf, self.worlds.len() as u32);
        for w in &self.worlds {
            write_str(&mut buf, &w.key);
            write_str(&mut buf, &w.name);
        }

        write_u32(&mut buf, self.actors.len() as u32);
        for a in &self.actors {
            write_str(&mut buf, &a.name);
            match a.uuid {
                Some(u) => {
                    buf.push(1);
                    buf.extend_from_slice(&u);
                }
                None => buf.push(0),
            }
            write_u32(&mut buf, a.past_names.len() as u32);
            for (ts, old) in &a.past_names {
                buf.extend_from_slice(&ts.to_le_bytes());
                write_str(&mut buf, old);
            }
        }

        write_u32(&mut buf, self.symbols.len() as u32);
        for s in &self.symbols {
            write_str(&mut buf, s);
        }

        let crc = crc32fast::hash(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode(data: &[u8]) -> Result<Self, String> {
        if data.len() < 9 {
            return Err("dict.bin too short".into());
        }
        let body = &data[..data.len() - 4];
        let expected_crc = u32::from_le_bytes(
            data[data.len() - 4..]
                .try_into()
                .map_err(|_| "dict crc")?,
        );
        if crc32fast::hash(body) != expected_crc {
            return Err("dict.bin crc mismatch".into());
        }
        if &body[0..4] != DICT_MAGIC {
            return Err("dict.bin bad magic".into());
        }
        if body[4] != DICT_VERSION {
            return Err(format!("dict.bin unsupported version {}", body[4]));
        }
        let mut c = 5usize;

        let mut dict = Self {
            worlds: Vec::new(),
            world_by_key: HashMap::new(),
            world_by_name: HashMap::new(),
            actors: Vec::new(),
            actor_by_uuid: HashMap::new(),
            actor_by_name: HashMap::new(),
            symbols: Vec::new(),
            symbol_by_str: HashMap::new(),
            dirty: false,
        };

        let n_worlds = read_u32(body, &mut c)? as usize;
        if n_worlds > 65_535 {
            return Err("dict.bin world count overflow".into());
        }
        for i in 0..n_worlds {
            let key = read_str(body, &mut c)?;
            let name = read_str(body, &mut c)?;
            let id = i as u16;
            dict.world_by_key.insert(key.to_ascii_lowercase(), id);
            dict.world_by_name.insert(name.to_ascii_lowercase(), id);
            dict.worlds.push(WorldEntry { id, key, name });
        }

        let n_actors = read_u32(body, &mut c)? as usize;
        if n_actors > 10_000_000 {
            return Err("dict.bin actor count overflow".into());
        }
        for i in 0..n_actors {
            let name = read_str(body, &mut c)?;
            if c >= body.len() {
                return Err("dict.bin truncated actor uuid flag".into());
            }
            let has_uuid = body[c];
            c += 1;
            let uuid = if has_uuid != 0 {
                if 16 > body.len().saturating_sub(c) {
                    return Err("dict.bin truncated actor uuid".into());
                }
                let mut u = [0u8; 16];
                u.copy_from_slice(&body[c..c + 16]);
                c += 16;
                Some(u)
            } else {
                None
            };
            let n_past = read_u32(body, &mut c)? as usize;
            let mut past_names = Vec::with_capacity(n_past.min(64));
            for _ in 0..n_past {
                if 8 > body.len().saturating_sub(c) {
                    return Err("dict.bin truncated past name ts".into());
                }
                let ts = i64::from_le_bytes(body[c..c + 8].try_into().unwrap());
                c += 8;
                let old = read_str(body, &mut c)?;
                past_names.push((ts, old));
            }
            let id = i as u32;
            if let Some(u) = uuid {
                dict.actor_by_uuid.insert(u, id);
            }
            dict.actor_by_name.insert(name.to_ascii_lowercase(), id);
            dict.actors.push(ActorEntry {
                id,
                name,
                uuid,
                past_names,
            });
        }

        let n_syms = read_u32(body, &mut c)? as usize;
        if n_syms > 10_000_000 {
            return Err("dict.bin symbol count overflow".into());
        }
        for i in 0..n_syms {
            let s = read_str(body, &mut c)?;
            dict.symbol_by_str.insert(s.clone(), i as u32);
            dict.symbols.push(s);
        }
        if dict.symbols.is_empty() {
            dict.symbols.push(AIR_SYMBOL_NAME.to_string());
            dict.symbol_by_str
                .insert(AIR_SYMBOL_NAME.to_string(), AIR_SYMBOL_ID);
        }
        Ok(dict)
    }
}

fn default_world_name(key: &str) -> String {
    match key {
        "minecraft:overworld" => "world".to_string(),
        "minecraft:the_nether" => "world_nether".to_string(),
        "minecraft:the_end" => "world_the_end".to_string(),
        other => other
            .split_once(':')
            .map(|(ns, p)| format!("{ns}_{p}"))
            .unwrap_or_else(|| other.to_string()),
    }
}

fn write_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn write_str(buf: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    buf.extend_from_slice(bytes);
}

fn read_u32(data: &[u8], c: &mut usize) -> Result<u32, String> {
    if 4 > data.len().saturating_sub(*c) {
        return Err("dict.bin unexpected EOF (u32)".into());
    }
    let v = u32::from_le_bytes(data[*c..*c + 4].try_into().unwrap());
    *c += 4;
    Ok(v)
}

fn read_str(data: &[u8], c: &mut usize) -> Result<String, String> {
    let len = read_u32(data, c)? as usize;
    if len > data.len().saturating_sub(*c) {
        return Err("dict.bin unexpected EOF (str)".into());
    }
    let s = std::str::from_utf8(&data[*c..*c + len])
        .map_err(|_| "dict.bin invalid utf-8")?
        .to_string();
    *c += len;
    Ok(s)
}
