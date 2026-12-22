//! Hash maps for the receive path: a seeded foldhash instead of SipHash.
//!
//! Some keys (instance handles) come from remote writers, so the hasher keeps a random seed per
//! process and per map against crafted collisions.

/// Randomly seeded foldhash builder.
pub(crate) type FastBuildHasher = foldhash::fast::RandomState;
/// `HashMap` with [`FastBuildHasher`].
pub(crate) type FastHashMap<K, V> = std::collections::HashMap<K, V, FastBuildHasher>;
/// `DashMap` with [`FastBuildHasher`].
pub(crate) type FastDashMap<K, V> = dashmap::DashMap<K, V, FastBuildHasher>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::instance_handle::InstanceHandle;
    use crate::rtps::common::{entity_id::EntityId, entity_kind::EntityKind, guid::Guid};
    use std::hash::BuildHasher;

    #[test]
    fn fast_maps_are_seeded_per_map() {
        let guid = Guid::new([3; 12], EntityId::new([1, 2, 3], EntityKind(4)));
        for _ in 0..8 {
            let a = FastBuildHasher::default().hash_one(guid);
            let b = FastBuildHasher::default().hash_one(guid);
            assert_ne!(a, b, "two maps hashed a key the same way");
        }
    }

    #[test]
    fn fast_maps_find_equal_keys() {
        let handle = |i: u32| {
            let mut value = [0u8; 16];
            value[..4].copy_from_slice(&i.to_le_bytes());
            InstanceHandle::new(value)
        };
        let mut map = FastHashMap::default();
        for i in 0..1000 {
            map.insert(handle(i), i);
        }
        assert_eq!(map.len(), 1000);
        for i in 0..1000 {
            assert_eq!(map.get(&handle(i)), Some(&i));
        }
        let dash: FastDashMap<InstanceHandle, u32> = FastDashMap::default();
        dash.insert(handle(7), 7);
        assert_eq!(dash.get(&handle(7)).map(|v| *v), Some(7));
    }
}
