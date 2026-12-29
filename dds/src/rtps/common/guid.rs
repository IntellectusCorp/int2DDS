//! GUID - Globally Unique Identifier for RTPS entities.
//!
//! This module defines `Guid` which uniquely identifies RTPS entities across the entire
//! DDS domain. A GUID consists of a GuidPrefix (12 bytes, unique per participant) and
//! an EntityId (4 bytes, unique within the participant).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::dcps::topic::type_support::DdsType;
use crate::rtps::common::entity_id::EntityId;
use crate::rtps::common::entity_kind::EntityKind;

// guidPrefix[0] = vendorId[0] && guidPrefix[1] = vendorId[1]
pub const GUIDPREFIX_UNKNOWN: GuidPrefix = [0x00; 12];
pub type GuidPrefix = [u8; 12];

#[derive(DdsType, Copy, Eq, PartialOrd, Ord)]
#[dds_type(crate_path = "crate")]
pub struct Guid {
    prefix: GuidPrefix,  // [u8; 12]
    entity_id: EntityId, // [u8; 4]
}

// One write instead of the derive's five: receive-path maps hash a GUID per sample. DdsType's
// PartialEq compares every field, so equal GUIDs feed equal bytes.
impl Hash for Guid {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let mut bytes = [0u8; 16];
        bytes[..12].copy_from_slice(&self.prefix);
        bytes[12..15].copy_from_slice(&self.entity_id.entity_key);
        bytes[15] = self.entity_id.entity_kind.0;
        state.write_u128(u128::from_ne_bytes(bytes));
    }
}

impl Guid {
    pub const UNKNOWN: Guid = Guid { prefix: GUIDPREFIX_UNKNOWN, entity_id: EntityId::UNKNOWN };
    pub fn new(prefix: GuidPrefix, entity_id: EntityId) -> Self {
        Self { prefix, entity_id }
    }

    pub fn prefix(&self) -> GuidPrefix {
        self.prefix
    }

    pub fn entity_id(&self) -> EntityId {
        self.entity_id
    }
    pub fn entity_kind(&self) -> EntityKind {
        self.entity_id.entity_kind
    }

    pub fn to_bytes(&self) -> [u8; 16] {
        let mut bytes = [0u8; 16];

        bytes[0..12].copy_from_slice(&self.prefix);

        let entity_bytes = self.entity_id.to_bytes();
        bytes[12..16].copy_from_slice(&entity_bytes);

        bytes
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        let mut prefix = [0u8; 12];
        prefix.copy_from_slice(&bytes[0..12]);

        let mut entity_bytes = [0u8; 4];
        entity_bytes.copy_from_slice(&bytes[12..16]);

        Guid { prefix, entity_id: EntityId::from_bytes(entity_bytes) }
    }

    pub fn generate_unique_guid_prefix() -> GuidPrefix {
        let mut prefix = [0u8; 12];

        // Vendor ID (INT2)
        prefix[0] = 0x01;
        prefix[1] = 0x19;

        let (hash, now) = Self::local_hash();

        // Hash → 64 bits + partial timestamp → total 10 bytes generated
        for i in 0..8 {
            prefix[i + 2] = ((hash >> (i * 8)) & 0xFF) as u8;
        }

        // Remaining 2 bytes use high bits of timestamp
        let ts_high = (now >> 56) as u16;
        prefix[10] = (ts_high & 0xFF) as u8;
        prefix[11] = (ts_high >> 8) as u8;

        prefix
    }

    /// Bytes 2..8 carry `identity` verbatim so a peer can check them against the
    /// authenticated sender, and only the last 4 bytes separate participants
    /// sharing one identity.
    pub fn guid_prefix_from_identity(identity: [u8; 6]) -> GuidPrefix {
        let mut prefix = [0u8; 12];

        // Vendor ID (INT2)
        prefix[0] = 0x01;
        prefix[1] = 0x19;

        prefix[2..8].copy_from_slice(&identity);
        let (hash, _) = Self::local_hash();
        prefix[8..12].copy_from_slice(&(hash as u32).to_le_bytes());

        prefix
    }

    /// Hashes time + PID + address, and returns the time alongside the hash.
    fn local_hash() -> (u64, u128) {
        let mut hasher = DefaultHasher::new();

        // Current time
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        now.hash(&mut hasher);

        // Process ID
        std::process::id().hash(&mut hasher);

        // Hash stack address
        let local = 0u8;
        (&local as *const u8 as usize).hash(&mut hasher);

        // Participants born in the same process within one clock tick would
        // otherwise hash identically.
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        COUNTER.fetch_add(1, Ordering::Relaxed).hash(&mut hasher);

        (hasher.finish(), now)
    }

    pub fn guid_prefix_to_string(prefix: &GuidPrefix) -> String {
        prefix.iter().map(|b| format!("{:02x}", b)).collect()
    }

    pub fn to_hex_string(&self) -> String {
        self.to_bytes().iter().map(|b| format!("{:02x}", b)).collect()
    }
}
impl std::fmt::Display for Guid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.to_hex_string())
    }
}

pub type EntityName = String;

#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
struct EntityIdSet {
    entity_ids: Vec<EntityId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupDigest([u8; 4]);
impl GroupDigest {
    // The empty group, which is the zero value rather than a hash.
    pub const EMPTY: Self = Self([0; 4]);

    pub fn new(bytes: [u8; 4]) -> Self {
        Self(bytes)
    }

    // Leading 4 octets of the MD5 over the big-endian CDR EntityIdSet_t, ids sorted as
    // little-endian i32. The empty set is all zeros, not a hash.
    pub fn from_entity_ids(entity_ids: &[EntityId]) -> Self {
        // The empty group is the zero value, not the hash of an empty sequence.
        if entity_ids.is_empty() {
            return Self([0; 4]);
        }

        // Sort ascending by the 4 octets reinterpreted as a little-endian int32.
        let mut sorted_ids: Vec<[u8; 4]> = entity_ids.iter().map(EntityId::to_bytes).collect();
        sorted_ids.sort_by_key(|bytes| i32::from_le_bytes(*bytes));

        // CDR big-endian EntityIdSet_t: sequence length, then each EntityId_t as 4 octets.
        let mut serialized_set = Vec::with_capacity(4 + 4 * sorted_ids.len());
        serialized_set.extend_from_slice(&(sorted_ids.len() as u32).to_be_bytes());
        for bytes in &sorted_ids {
            serialized_set.extend_from_slice(bytes);
        }

        // MD5 over the serialized set, keeping the leading 4 octets.
        let md5_digest = md5::compute(&serialized_set).0;
        Self([md5_digest[0], md5_digest[1], md5_digest[2], md5_digest[3]])
    }

    pub fn to_bytes(&self) -> [u8; 4] {
        self.0
    }
}
impl std::fmt::Display for GroupDigest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for b in &self.0 {
            write!(f, "{:02x}", b)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::rtps::common::entity_kind::EntityKind;

    use super::*;

    #[test]
    fn group_digest_of_empty_set_is_zero() {
        assert_eq!(GroupDigest::from_entity_ids(&[]).to_bytes(), [0; 4]);
    }

    #[test]
    fn group_digest_matches_fixed_vectors() {
        let first = EntityId::from_bytes([0x00, 0x00, 0x01, 0x02]);
        let second = EntityId::from_bytes([0x00, 0x00, 0x02, 0x02]);

        assert_eq!(GroupDigest::from_entity_ids(&[first]).to_bytes(), [0xfe, 0x84, 0xc0, 0x2b]);
        assert_eq!(
            GroupDigest::from_entity_ids(&[first, second]).to_bytes(),
            [0x6f, 0x62, 0x13, 0x62]
        );
    }

    #[test]
    fn group_digest_ignores_input_order() {
        let first = EntityId::from_bytes([0x00, 0x00, 0x01, 0x02]);
        let second = EntityId::from_bytes([0x00, 0x00, 0x02, 0x02]);

        let ascending = GroupDigest::from_entity_ids(&[first, second]);
        assert_eq!(GroupDigest::from_entity_ids(&[second, first]), ascending);
    }

    #[test]
    fn group_digest_sorts_ids_as_little_endian_i32() {
        // As little-endian i32, [01 00 01 02] (0x02010001) sorts before [00 00 02 02] (0x02020000),
        // the reverse of a big-endian or lexicographic comparison.
        let lexicographically_first = EntityId::from_bytes([0x00, 0x00, 0x02, 0x02]);
        let little_endian_first = EntityId::from_bytes([0x01, 0x00, 0x01, 0x02]);

        let digest = GroupDigest::from_entity_ids(&[lexicographically_first, little_endian_first]);
        assert_eq!(digest.to_bytes(), [0x8b, 0x40, 0x2c, 0x2e]);
        assert_ne!(digest.to_bytes(), [0xfb, 0x55, 0x00, 0x43], "must not sort lexicographically");
    }

    #[test]
    fn test_entity_kind_to_bytes() {
        // Test that EntityKind values are correctly represented as bytes
        assert_eq!(EntityKind::BUILT_IN_PARTICIPANT.0, 0xC1);
        assert_eq!(EntityKind::USER_DEFINED_WRITER_WITH_KEY.0, 0x02);
        assert_eq!(EntityKind::BUILT_IN_READER_NO_KEY.0, 0xC4);
    }

    #[test]
    fn test_entity_id_to_from_bytes() {
        // Create an EntityId with some test values
        let entity_id = EntityId {
            entity_key: [0x01, 0x02, 0x03],
            entity_kind: EntityKind::BUILT_IN_PARTICIPANT,
        };

        // Convert to bytes
        let bytes = entity_id.to_bytes();

        // Verify byte representation
        assert_eq!(bytes, [0x01, 0x02, 0x03, 0xC1]);

        // Convert back from bytes
        let reconstructed = EntityId::from_bytes(bytes);

        // Verify the reconstructed object equals the original
        assert_eq!(entity_id.entity_key, reconstructed.entity_key);
        assert_eq!(entity_id.entity_kind, reconstructed.entity_kind);
        assert_eq!(entity_id, reconstructed);
    }

    #[test]
    fn test_guid_to_from_bytes() {
        // Create a test GuidPrefix (12 bytes)
        let prefix: GuidPrefix =
            [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C];

        // Create a test EntityId
        let entity_id = EntityId {
            entity_key: [0x0D, 0x0E, 0x0F],
            entity_kind: EntityKind::BUILT_IN_WRITER_NO_KEY,
        };

        // Create a GUID
        let guid = Guid::new(prefix, entity_id);

        // Convert to bytes
        let bytes = guid.to_bytes();

        // Expected byte representation (prefix followed by entity_id bytes)
        let expected = [
            0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E,
            0x0F, 0xC3,
        ];

        // Verify byte representation
        assert_eq!(bytes, expected);

        // Convert back from bytes
        let reconstructed = Guid::from_bytes(bytes);

        // Verify reconstructed object equals original
        assert_eq!(guid.prefix, reconstructed.prefix);
        assert_eq!(guid.entity_id.entity_key, reconstructed.entity_id.entity_key);
        assert_eq!(guid.entity_id.entity_kind, reconstructed.entity_id.entity_kind);
        assert_eq!(guid, reconstructed);
    }

    #[test]
    fn test_entity_kind_methods() {
        // Test is_valid() - should return true for built-in entities (0xC0-0xFF)
        assert!(EntityKind::BUILT_IN_UNKNOWN.is_valid());
        assert!(EntityKind::BUILT_IN_PARTICIPANT.is_valid());
        assert!(EntityKind(0xFF).is_valid());
        assert!(!EntityKind::USER_DEFINED_WRITER_WITH_KEY.is_valid());
        assert!(!EntityKind(0x99).is_valid());

        // Test is_reader()
        assert!(EntityKind::USER_DEFINED_READER_NO_KEY.is_reader());
        assert!(EntityKind::USER_DEFINED_READER_WITH_KEY.is_reader());
        assert!(EntityKind::USER_DEFINED_READER_GROUP.is_reader());
        assert!(EntityKind::BUILT_IN_READER_NO_KEY.is_reader());
        assert!(EntityKind::BUILT_IN_READER_WITH_KEY.is_reader());
        assert!(EntityKind::BUILT_IN_READER_GROUP.is_reader());
        assert!(!EntityKind::USER_DEFINED_WRITER_WITH_KEY.is_reader());
        assert!(!EntityKind::BUILT_IN_PARTICIPANT.is_reader());

        // Test is_writer()
        assert!(EntityKind::USER_DEFINED_WRITER_WITH_KEY.is_writer());
        assert!(EntityKind::USER_DEFINED_WRITER_NO_KEY.is_writer());
        assert!(EntityKind::USER_DEFINED_WRITER_GROUP.is_writer());
        assert!(EntityKind::BUILT_IN_WRITER_WITH_KEY.is_writer());
        assert!(EntityKind::BUILT_IN_WRITER_NO_KEY.is_writer());
        assert!(EntityKind::BUILT_IN_WRITER_GROUP.is_writer());
        assert!(!EntityKind::USER_DEFINED_READER_NO_KEY.is_writer());
        assert!(!EntityKind::BUILT_IN_PARTICIPANT.is_writer());

        // Test is_built_in()
        assert!(EntityKind::BUILT_IN_UNKNOWN.is_built_in());
        assert!(EntityKind::BUILT_IN_PARTICIPANT.is_built_in());
        assert!(EntityKind::BUILT_IN_READER_GROUP.is_built_in());
        assert!(!EntityKind::USER_DEFINED_WRITER_GROUP.is_built_in());
        assert!(!EntityKind::USER_DEFINED_UNKNOWN.is_built_in());

        // Test is_user_defined()
        assert!(EntityKind::USER_DEFINED_UNKNOWN.is_user_defined());
        assert!(EntityKind::USER_DEFINED_WRITER_WITH_KEY.is_user_defined());
        assert!(EntityKind::USER_DEFINED_READER_NO_KEY.is_user_defined());
        assert!(!EntityKind::BUILT_IN_PARTICIPANT.is_user_defined());
        assert!(!EntityKind::BUILT_IN_READER_GROUP.is_user_defined());

        // Test is_with_key()
        assert!(EntityKind::USER_DEFINED_WRITER_WITH_KEY.is_with_key());
        assert!(EntityKind::BUILT_IN_WRITER_WITH_KEY.is_with_key());
        assert!(EntityKind::USER_DEFINED_READER_WITH_KEY.is_with_key());
        assert!(EntityKind::BUILT_IN_READER_WITH_KEY.is_with_key());
        assert!(!EntityKind::USER_DEFINED_WRITER_NO_KEY.is_with_key());
        assert!(!EntityKind::BUILT_IN_READER_NO_KEY.is_with_key());
        assert!(!EntityKind::USER_DEFINED_WRITER_GROUP.is_with_key());
    }

    #[test]
    fn test_edge_cases() {
        // Test EntityId with all zeros
        let zero_entity_id = EntityId { entity_key: [0, 0, 0], entity_kind: EntityKind(0) };
        let bytes = zero_entity_id.to_bytes();
        assert_eq!(bytes, [0, 0, 0, 0]);
        let reconstructed = EntityId::from_bytes(bytes);
        assert_eq!(zero_entity_id, reconstructed);

        // Test EntityId with all 0xFF
        let max_entity_id =
            EntityId { entity_key: [0xFF, 0xFF, 0xFF], entity_kind: EntityKind(0xFF) };
        let bytes = max_entity_id.to_bytes();
        assert_eq!(bytes, [0xFF, 0xFF, 0xFF, 0xFF]);
        let reconstructed = EntityId::from_bytes(bytes);
        assert_eq!(max_entity_id, reconstructed);

        // Test GUID with all zeros
        let zero_prefix = [0u8; 12];
        let zero_guid = Guid::new(zero_prefix, zero_entity_id);
        let bytes = zero_guid.to_bytes();
        assert_eq!(bytes, [0; 16]);
        let reconstructed = Guid::from_bytes(bytes);
        assert_eq!(zero_guid, reconstructed);

        // Test GUID with alternating pattern
        let alt_prefix = [0xAA, 0x55, 0xAA, 0x55, 0xAA, 0x55, 0xAA, 0x55, 0xAA, 0x55, 0xAA, 0x55];
        let alt_entity_id =
            EntityId { entity_key: [0xAA, 0x55, 0xAA], entity_kind: EntityKind(0x55) };
        let alt_guid = Guid::new(alt_prefix, alt_entity_id);
        let bytes = alt_guid.to_bytes();
        assert_eq!(
            bytes,
            [
                0xAA, 0x55, 0xAA, 0x55, 0xAA, 0x55, 0xAA, 0x55, 0xAA, 0x55, 0xAA, 0x55, 0xAA, 0x55,
                0xAA, 0x55
            ]
        );
        let reconstructed = Guid::from_bytes(bytes);
        assert_eq!(alt_guid, reconstructed);
    }

    #[test]
    fn identity_lands_in_prefix_bytes_2_to_8() {
        let identity = [0x11, 0x22, 0x33, 0x44, 0x55, 0x66];
        let first = Guid::guid_prefix_from_identity(identity);
        let second = Guid::guid_prefix_from_identity(identity);

        assert_eq!(&first[0..2], &[0x01, 0x19]);
        assert_eq!(&first[2..8], &identity);
        assert_eq!(&first[0..8], &second[0..8]);
        assert_ne!(first[8..12], second[8..12]);
    }

    #[test]
    fn prefix_without_identity_is_unique_past_the_vendor_id() {
        let first = Guid::generate_unique_guid_prefix();
        let second = Guid::generate_unique_guid_prefix();

        assert_eq!(&first[0..2], &[0x01, 0x19]);
        assert_ne!(first[2..12], second[2..12]);
    }

    #[test]
    fn a_guid_hashes_in_one_write() {
        use crate::rtps::common::hash_probe::probe;
        let guid = Guid::new(
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            EntityId::new([13, 14, 15], EntityKind(16)),
        );
        let probe = probe(&guid);
        assert_eq!(probe.writes, 1);
        assert_eq!(probe.bytes, (1..=16).collect::<Vec<u8>>());
    }

    #[test]
    fn equal_guids_hash_equal() {
        use crate::rtps::common::hash_probe::std_hash;
        let a = Guid::new([7; 12], EntityId::new([1, 2, 3], EntityKind(4)));
        let b = Guid::new([7; 12], EntityId::new([1, 2, 3], EntityKind(4)));
        assert_eq!(std_hash(&a), std_hash(&b));
    }
}
