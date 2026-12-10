//! Core event model and action kinds.

/// Every logged action kind (fits in 1 byte + 32-bit bitmask).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ActionKind {
    BlockBreak = 0,
    BlockPlace = 1,
    BlockExplode = 2,
    BlockDecay = 3,
    BlockInteract = 4,
    ContainerAdd = 5,
    ContainerRemove = 6,
    ItemDrop = 7,
    ItemPickup = 8,
    EntityKill = 9,
    PlayerChat = 10,
    PlayerCommand = 11,
    SessionLogin = 12,
    SessionLogout = 13,
    SignText = 14,
    PortalCreate = 15,
}

impl ActionKind {
    pub const ALL_MASK: u32 = (1 << 16) - 1;

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::BlockBreak),
            1 => Some(Self::BlockPlace),
            2 => Some(Self::BlockExplode),
            3 => Some(Self::BlockDecay),
            4 => Some(Self::BlockInteract),
            5 => Some(Self::ContainerAdd),
            6 => Some(Self::ContainerRemove),
            7 => Some(Self::ItemDrop),
            8 => Some(Self::ItemPickup),
            9 => Some(Self::EntityKill),
            10 => Some(Self::PlayerChat),
            11 => Some(Self::PlayerCommand),
            12 => Some(Self::SessionLogin),
            13 => Some(Self::SessionLogout),
            14 => Some(Self::SignText),
            15 => Some(Self::PortalCreate),
            _ => None,
        }
    }

    #[inline]
    pub const fn bit(self) -> u32 {
        1u32 << (self as u8)
    }

    /// True if this event carries a meaningful item stack `amount`.
    #[inline]
    pub const fn has_amount(self) -> bool {
        matches!(
            self,
            Self::ContainerAdd | Self::ContainerRemove | Self::ItemDrop | Self::ItemPickup
        )
    }

    /// True if this event carries a UTF-8 `text` payload.
    #[inline]
    pub const fn has_text(self) -> bool {
        matches!(self, Self::PlayerChat | Self::PlayerCommand | Self::SignText)
    }

    /// True if `old_sym` or `new_sym` carries a meaningful block/item/entity symbol.
    #[inline]
    pub const fn has_symbols(self) -> bool {
        !matches!(
            self,
            Self::PlayerChat
                | Self::PlayerCommand
                | Self::SignText
                | Self::SessionLogin
                | Self::SessionLogout
        )
    }

    /// True if this event mutates a block state in the world (eligible for rollback/restore).
    #[inline]
    pub const fn is_block_mutation(self) -> bool {
        matches!(
            self,
            Self::BlockBreak
                | Self::BlockPlace
                | Self::BlockExplode
                | Self::BlockDecay
                | Self::PortalCreate
        )
    }

    /// True if this event is a container add/remove transaction.
    #[inline]
    pub const fn is_container(self) -> bool {
        matches!(self, Self::ContainerAdd | Self::ContainerRemove)
    }

    /// Event sign marker (`+`, `-`, `*`).
    pub const fn marker(self) -> &'static str {
        match self {
            Self::BlockPlace
            | Self::ContainerAdd
            | Self::ItemPickup
            | Self::SessionLogin
            | Self::PortalCreate => "+",
            Self::BlockBreak
            | Self::BlockExplode
            | Self::BlockDecay
            | Self::ContainerRemove
            | Self::ItemDrop
            | Self::EntityKill
            | Self::SessionLogout => "-",
            Self::BlockInteract | Self::PlayerChat | Self::PlayerCommand | Self::SignText => "*",
        }
    }

    /// Human-readable verb shown in lookup/inspect lines.
    pub const fn verb(self) -> &'static str {
        match self {
            Self::BlockBreak => "broke",
            Self::BlockPlace => "placed",
            Self::BlockExplode => "exploded",
            Self::BlockDecay => "decayed",
            Self::BlockInteract => "clicked",
            Self::ContainerAdd => "added",
            Self::ContainerRemove => "removed",
            Self::ItemDrop => "dropped",
            Self::ItemPickup => "picked up",
            Self::EntityKill => "killed",
            Self::PlayerChat => "said",
            Self::PlayerCommand => "ran",
            Self::SessionLogin => "logged in",
            Self::SessionLogout => "logged out",
            Self::SignText => "wrote sign",
            Self::PortalCreate => "created portal",
        }
    }
}

/// Compact internal event representation using dictionary-interned IDs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawEvent {
    /// Per-world monotonically increasing event sequence ID (starts at 1).
    pub seq_id: u64,
    /// Unix timestamp in whole seconds (UTC).
    pub time_sec: i64,
    /// Interned actor ID (player or synthetic cause like `#tnt`, `#decay`).
    pub actor_id: u32,
    pub x: i32,
    pub y: i32,
    pub z: i32,
    pub kind: ActionKind,
    /// Previous block state, container block, item ID, or killed entity type.
    pub old_sym: u32,
    /// New block state, item ID (for container tx), or damage cause.
    pub new_sym: u32,
    /// Item stack amount (0 for non-item events).
    pub amount: u32,
    /// Chat message, command text, or sign text (empty for block/item events).
    pub text: String,
}

/// Resolved, display/execution-ready event returned by lookups and rollbacks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedEvent {
    pub world_id: u16,
    pub world_key: String,
    pub world_name: String,
    pub seq_id: u64,
    pub time_sec: i64,
    pub actor_id: u32,
    pub actor_name: String,
    pub x: i32,
    pub y: i32,
    pub z: i32,
    pub kind: ActionKind,
    pub old_symbol: String,
    pub new_symbol: String,
    pub amount: u32,
    pub text: String,
    pub rolled_back: bool,
}
