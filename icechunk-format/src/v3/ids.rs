//! Icechunk 3 identifiers: snapshot ids, commit stamps, node ids, index ids, writer
//! ids and the computed names of native chunks.

use chrono::{DateTime, Utc};
use rand::{RngExt as _, rng};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::{V3Error, V3Result};
use crate::{NodeId, SnapshotId};

/// The generation field of a session-local handle. No committed id carries it.
pub const HANDLE_GENERATION: u64 = (1 << 40) - 1;
pub const MAX_GENERATION: u64 = HANDLE_GENERATION - 1;

/// The bytes of a [`CommitStamp`].
pub const STAMP_LEN: usize = 16;
/// The bytes of a node id or an index id: a stamp and a u32 counter.
pub const NODE_ID_LEN: usize = STAMP_LEN + 4;

const SALT_MASK: u128 = (1 << 88) - 1;
/// The seven salt bytes that follow the generation in a stamp.
const SALT_TOP_MASK: u128 = SALT_MASK & !0xFFFF_FFFF;

pub const SNAPSHOTS_DIR: &str = "snapshots";
pub const NODES_DIR: &str = "nodes";
pub const CHUNK_REFS_DIR: &str = "chunk-refs";
pub const INDEX_BASE_DIR: &str = "indexes/base";
pub const INDEX_DELTA_DIR: &str = "indexes/delta";
pub const CHUNKS_DIR: &str = "chunks";
pub const CATALOG_ROOTS_DIR: &str = "catalog/roots";
/// Holds the repository's first version number, in canonical decimal, a space and the
/// token its first root is built on, in hex.
pub const CATALOG_CREATED: &str = "catalog/created";
/// A copy of a recent root.
pub const RECENT: &str = "recent";
pub const CATALOG_SNAPSHOTS_DIR: &str = "catalog/snapshots";
pub const CATALOG_OPS_DIR: &str = "catalog/ops";

/// One commit attempt: generation (40 bits) ‖ salt (88 bits), big-endian.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct CommitStamp(pub [u8; STAMP_LEN]);

impl CommitStamp {
    /// Fails if `generation` exceeds [`MAX_GENERATION`]; `salt` is masked to 88 bits.
    pub fn new(generation: u64, salt: u128) -> V3Result<Self> {
        if generation > MAX_GENERATION {
            return Err(V3Error::Invalid(format!(
                "generation {generation} exceeds the maximum {MAX_GENERATION}"
            )));
        }
        let mut buf = [0u8; STAMP_LEN];
        buf[0..5].copy_from_slice(&generation.to_be_bytes()[3..8]);
        buf[5..16].copy_from_slice(&(salt & SALT_MASK).to_be_bytes()[5..16]);
        Ok(Self(buf))
    }

    /// A stamp with a random salt whose top seven bytes are not all zero. Stamps
    /// with those seven bytes zero belong to converted Icechunk 2 nodes
    /// ([`converted_node_id`]).
    pub fn random(generation: u64) -> V3Result<Self> {
        Self::new(generation, native_salt(|| rng().random()))
    }

    pub fn generation(&self) -> u64 {
        generation_of(&self.0)
    }

    pub fn salt(&self) -> u128 {
        let mut buf = [0u8; 16];
        buf[5..16].copy_from_slice(&self.0[5..16]);
        u128::from_be_bytes(buf)
    }
}

/// The first salt `draw` gives whose top seven bytes are not all zero.
fn native_salt(mut draw: impl FnMut() -> u128) -> u128 {
    loop {
        let salt = draw() & SALT_MASK;
        if salt & SALT_TOP_MASK != 0 {
            return salt;
        }
    }
}

fn generation_of(bytes: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    buf[3..8].copy_from_slice(&bytes[0..5]);
    u64::from_be_bytes(buf)
}

/// `stamp ‖ index` (u32 big-endian).
pub fn node_id(stamp: &CommitStamp, index: u32) -> NodeId {
    NodeId::new(stamp_and_counter(stamp, index))
}

/// A random id whose generation field is [`HANDLE_GENERATION`].
pub fn new_handle() -> NodeId {
    let mut buf = [0u8; NODE_ID_LEN];
    rng().fill(&mut buf[..]);
    buf[0..5].copy_from_slice(&HANDLE_GENERATION.to_be_bytes()[3..8]);
    NodeId::new(buf)
}

pub fn is_handle(id: &NodeId) -> bool {
    node_generation(id) == HANDLE_GENERATION
}

pub fn node_generation(id: &NodeId) -> u64 {
    generation_of(&id.0)
}

/// The id of a node converted from Icechunk 2: `generation ‖ 7 zero bytes ‖ v2`.
pub fn converted_node_id(generation: u64, v2: [u8; 8]) -> V3Result<NodeId> {
    let [a, b, c, d, e, f, g, h] = v2;
    let salt = u128::from(u32::from_be_bytes([a, b, c, d]));
    Ok(node_id(&CommitStamp::new(generation, salt)?, u32::from_be_bytes([e, f, g, h])))
}

/// The Icechunk 2 id inside a converted node id; `None` for a native id or a handle.
pub fn v2_node_id_of(id: &NodeId) -> Option<[u8; 8]> {
    if is_handle(id) || id.0[5..12] != [0; 7] {
        return None;
    }
    let mut v2 = [0u8; 8];
    v2.copy_from_slice(&id.0[12..20]);
    Some(v2)
}

/// The refs stamp of an array in a converted snapshot: `generation ‖` the first 11
/// bytes of SHA-256 of the snapshot id.
pub fn converted_refs_stamp(
    generation: u64,
    snapshot: &SnapshotId,
) -> V3Result<CommitStamp> {
    let digest = Sha256::digest(snapshot.0);
    let mut salt = [0u8; 16];
    salt[5..16].copy_from_slice(&digest[0..11]);
    CommitStamp::new(generation, u128::from_be_bytes(salt))
}

fn stamp_and_counter(stamp: &CommitStamp, counter: u32) -> [u8; NODE_ID_LEN] {
    let mut buf = [0u8; NODE_ID_LEN];
    buf[0..STAMP_LEN].copy_from_slice(&stamp.0);
    buf[STAMP_LEN..].copy_from_slice(&counter.to_be_bytes());
    buf
}

/// The commit stamp a node id starts with.
pub fn stamp_bytes(id: &NodeId) -> &[u8] {
    &id.0[..STAMP_LEN]
}

/// `stamp ‖ counter` (u32 big-endian) over the indexes one commit creates.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct IndexId(pub [u8; NODE_ID_LEN]);

impl IndexId {
    pub fn new(stamp: &CommitStamp, counter: u32) -> Self {
        Self(stamp_and_counter(stamp, counter))
    }
}

/// The random id of one process, forked session or worker that uploads chunks.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct WriterId(pub [u8; 16]);

impl WriterId {
    pub fn random() -> Self {
        let mut buf = [0u8; 16];
        rng().fill(&mut buf[..]);
        Self(buf)
    }
}

/// Crockford base32 (no padding) of H₃ ‖ writer ‖ seq (u64 BE), where
/// H₃ = SHA-256(writer ‖ seq)[0..3]. 44 characters.
pub fn chunk_name(writer: &WriterId, seq: u64) -> String {
    let mut key = [0u8; 27];
    key[3..19].copy_from_slice(&writer.0);
    key[19..27].copy_from_slice(&seq.to_be_bytes());
    let digest = Sha256::digest(&key[3..27]);
    key[0..3].copy_from_slice(&digest[0..3]);
    base32::encode(base32::Alphabet::Crockford, &key)
}

/// The writer and sequence number of a native chunk's name. `None` unless `name` is
/// exactly the name [`chunk_name`] computes for them: GC deletes a listed chunk by
/// the name it computes, so a lenient parse could delete another object.
pub fn parse_chunk_name(name: &str) -> Option<(WriterId, u64)> {
    let key: [u8; 27] =
        base32::decode(base32::Alphabet::Crockford, name)?.try_into().ok()?;
    let mut writer = [0u8; 16];
    writer.copy_from_slice(&key[3..19]);
    let mut seq = [0u8; 8];
    seq.copy_from_slice(&key[19..27]);
    let (writer, seq) = (WriterId(writer), u64::from_be_bytes(seq));
    (chunk_name(&writer, seq) == name).then_some((writer, seq))
}

/// A snapshot id that sorts by creation time: `at` in milliseconds since the epoch
/// (6 bytes, big-endian), then 6 random bytes.
pub fn new_snapshot_id(at: DateTime<Utc>) -> V3Result<SnapshotId> {
    let millis = u64::try_from(at.timestamp_millis())
        .ok()
        .filter(|millis| *millis < 1 << 48)
        .ok_or_else(|| {
            V3Error::Invalid(format!("snapshot time {at} is out of the id's range"))
        })?;
    Ok(snapshot_id_from(millis, rng().random()))
}

fn snapshot_id_from(millis: u64, random: [u8; 6]) -> SnapshotId {
    let mut buf = [0u8; 12];
    buf[0..6].copy_from_slice(&millis.to_be_bytes()[2..8]);
    buf[6..12].copy_from_slice(&random);
    SnapshotId::new(buf)
}

/// `<xx>/<yy>/<id>`, the key of a snapshot under `snapshots/`: `xx` and `yy` are
/// `text[10..12]` and `text[12..14]` of the id's text, which come from its random half.
pub fn snapshot_fanout_name(id: &SnapshotId) -> String {
    let name = id.to_string();
    let xx = name.get(10..12).unwrap_or_default();
    let yy = name.get(12..14).unwrap_or_default();
    format!("{xx}/{yy}/{name}")
}

/// `snapshots/<xx>/<yy>/<id>`, see [`snapshot_fanout_name`].
pub fn snapshot_path(id: &SnapshotId) -> String {
    format!("{SNAPSHOTS_DIR}/{}", snapshot_fanout_name(id))
}

/// `catalog/roots/<xx>/<yy>/<n>`, `n` in canonical decimal: `xx` and `yy` are the first
/// four characters of the Crockford base32 of SHA-256(`n` as u64 big-endian).
pub fn catalog_root_path(n: u64) -> String {
    let digest = Sha256::digest(n.to_be_bytes());
    let hash = base32::encode(base32::Alphabet::Crockford, &digest[0..3]);
    let xx = hash.get(0..2).unwrap_or_default();
    let yy = hash.get(2..4).unwrap_or_default();
    format!("{CATALOG_ROOTS_DIR}/{xx}/{yy}/{n}")
}

/// `<name[0..2]>/<name[2..4]>/<name>`, the key of `name` under its directory. `name`
/// is base32, so ASCII.
pub fn fanout_name(name: &str) -> String {
    let xx = name.get(0..2).unwrap_or_default();
    let yy = name.get(2..4).unwrap_or_default();
    format!("{xx}/{yy}/{name}")
}

/// `"{dir}/{name[0..2]}/{name[2..4]}/{name}"`.
pub fn fanout_path(dir: &str, name: &str) -> String {
    format!("{dir}/{}", fanout_name(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_id_round_trips_its_fields() -> V3Result<()> {
        let (generation, salt) = (0x12_3456_789A, 0x00AB_CDEF_0123_4567_89AB_CDEF);
        let stamp = CommitStamp::new(generation, salt)?;
        assert_eq!(stamp.generation(), generation);
        assert_eq!(stamp.salt(), salt);

        let id = node_id(&stamp, 0xDEAD_BEEF);
        assert_eq!(node_generation(&id), generation);
        assert_eq!(&id.0[0..16], &stamp.0);
        assert_eq!(stamp_bytes(&id), &stamp.0);
        assert_eq!(
            u32::from_be_bytes([id.0[16], id.0[17], id.0[18], id.0[19]]),
            0xDEAD_BEEF
        );

        let ids: Vec<NodeId> = [0u32, 1, 2, 255, 256, u32::MAX]
            .into_iter()
            .map(|i| node_id(&stamp, i))
            .collect();
        assert!(ids.is_sorted());
        Ok(())
    }

    #[test]
    fn salt_is_masked_to_88_bits() -> V3Result<()> {
        let stamp = CommitStamp::new(MAX_GENERATION, u128::MAX)?;
        assert_eq!(stamp.generation(), MAX_GENERATION);
        assert_eq!(stamp.salt(), SALT_MASK);
        Ok(())
    }

    #[test]
    fn handles() -> V3Result<()> {
        let handle = new_handle();
        assert!(is_handle(&handle));
        assert_ne!(handle, new_handle());
        assert!(!is_handle(&node_id(&CommitStamp::random(MAX_GENERATION)?, u32::MAX)));
        assert!(!is_handle(&node_id(&CommitStamp::random(0)?, 0)));
        assert!(CommitStamp::new(HANDLE_GENERATION, 0).is_err());
        assert!(CommitStamp::random(HANDLE_GENERATION).is_err());
        Ok(())
    }

    #[test]
    fn converted_node_ids_hold_the_generation_and_the_v2_id() -> V3Result<()> {
        let v2 = [0xA1, 0xA2, 0xA3, 0xA4, 0xA5, 0xA6, 0xA7, 0xA8];
        let id = converted_node_id(0x12_3456_789A, v2)?;
        assert_eq!(
            id.0,
            [
                0x12, 0x34, 0x56, 0x78, 0x9A, 0, 0, 0, 0, 0, 0, 0, 0xA1, 0xA2, 0xA3,
                0xA4, 0xA5, 0xA6, 0xA7, 0xA8
            ]
        );
        assert_eq!(node_generation(&id), 0x12_3456_789A);
        assert_eq!(v2_node_id_of(&id), Some(v2));
        assert!(!is_handle(&id));
        // generation 0: the id Icechunk 2 nodes have in memory
        assert_eq!(converted_node_id(0, v2)?, NodeId::from_v2_bytes(v2));
        assert_eq!(v2_node_id_of(&NodeId::from_v2_bytes(v2)), Some(v2));
        assert_eq!(
            node_generation(&converted_node_id(MAX_GENERATION, v2)?),
            MAX_GENERATION
        );
        assert!(converted_node_id(HANDLE_GENERATION, v2).is_err());
        // within a generation they sort as the Icechunk 2 ids do
        let low = converted_node_id(7, [0, 0, 0, 1, 0xFF, 0xFF, 0xFF, 0xFF])?;
        let high = converted_node_id(7, [0, 0, 0, 2, 0, 0, 0, 0])?;
        assert!(low < high);
        Ok(())
    }

    #[test]
    fn native_ids_and_handles_hold_no_v2_id() -> V3Result<()> {
        for _ in 0..1000 {
            assert_eq!(v2_node_id_of(&node_id(&CommitStamp::random(7)?, 3)), None);
        }
        // a handle, even one whose bytes 5..12 are zero
        let mut handle = new_handle().0;
        handle[5..12].fill(0);
        assert_eq!(v2_node_id_of(&NodeId::new(handle)), None);
        // the smallest salt a native stamp may have, and the largest it may not
        assert_eq!(v2_node_id_of(&node_id(&CommitStamp::new(7, 1 << 32)?, 0)), None);
        assert!(
            v2_node_id_of(&node_id(&CommitStamp::new(7, (1 << 32) - 1)?, 0)).is_some()
        );
        Ok(())
    }

    #[test]
    fn native_salts_never_start_with_seven_zero_bytes() -> V3Result<()> {
        // drawn again: 0, the largest salt with seven zero top bytes, and a value
        // that has bits only above the salt and in its low bytes
        let mut draws = [0u128, 0xFFFF_FFFF, 0xFF << 120 | 1, 1 << 32, 5].into_iter();
        assert_eq!(native_salt(|| draws.next().unwrap_or(u128::MAX)), 1 << 32);
        assert_eq!(draws.next(), Some(5));
        assert_eq!(native_salt(|| u128::MAX), SALT_MASK);
        for _ in 0..1000 {
            assert_ne!(CommitStamp::random(3)?.0[5..12], [0; 7]);
        }
        Ok(())
    }

    #[test]
    fn converted_refs_stamps_come_from_the_snapshot_id() -> V3Result<()> {
        let snapshot = SnapshotId::new([7; 12]);
        let stamp = converted_refs_stamp(9, &snapshot)?;
        assert_eq!(stamp.generation(), 9);
        assert_eq!(&stamp.0[5..16], &Sha256::digest([7u8; 12])[0..11]);
        assert_eq!(converted_refs_stamp(9, &snapshot)?, stamp);
        assert_ne!(converted_refs_stamp(9, &SnapshotId::new([8; 12]))?, stamp);
        assert_ne!(converted_refs_stamp(10, &snapshot)?, stamp);
        assert!(converted_refs_stamp(HANDLE_GENERATION, &snapshot).is_err());
        Ok(())
    }

    #[test]
    fn index_id_layout() -> V3Result<()> {
        let stamp = CommitStamp::new(7, 9)?;
        let id = IndexId::new(&stamp, 3);
        assert_eq!(&id.0[0..16], &stamp.0);
        assert_eq!(&id.0[16..20], &3u32.to_be_bytes());
        Ok(())
    }

    #[test]
    fn chunk_names() {
        let writer = WriterId::random();
        let other = WriterId::random();
        let name = chunk_name(&writer, 0);
        assert_eq!(name.len(), 44);
        assert_eq!(name, chunk_name(&writer, 0));
        assert_ne!(name, chunk_name(&writer, 1));
        assert_ne!(name, chunk_name(&other, 0));

        // H₃ spreads one writer's uploads over the fan-out directories.
        let prefixes: std::collections::HashSet<String> =
            (0..64).map(|seq| chunk_name(&writer, seq)[0..4].to_string()).collect();
        assert!(prefixes.len() > 60);
    }

    #[test]
    fn chunk_name_encodes_writer_and_seq() {
        let writer = WriterId([0xAB; 16]);
        let name = chunk_name(&writer, 0x0102_0304_0506_0708);
        let decoded = base32::decode(base32::Alphabet::Crockford, &name).unwrap();
        assert_eq!(decoded.len(), 27);
        assert_eq!(&decoded[3..19], &writer.0);
        assert_eq!(&decoded[19..27], &0x0102_0304_0506_0708u64.to_be_bytes());
    }

    fn at_millis(millis: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(millis).unwrap()
    }

    #[test]
    fn snapshot_ids_sort_by_time() -> V3Result<()> {
        let start = 1_765_000_000_000;
        let ids: Vec<SnapshotId> = (0..64)
            .map(|i| new_snapshot_id(at_millis(start + i)))
            .collect::<V3Result<_>>()?;
        assert!(ids.is_sorted());
        assert!(ids.iter().map(|id| id.to_string()).is_sorted());
        Ok(())
    }

    #[test]
    fn snapshot_ids_hold_their_time() -> V3Result<()> {
        for millis in [0, 1, 1_765_000_000_123, (1 << 48) - 1] {
            let id = new_snapshot_id(at_millis(millis))?;
            let mut buf = [0u8; 8];
            buf[2..8].copy_from_slice(&id.0[0..6]);
            assert_eq!(u64::from_be_bytes(buf), millis as u64);
        }
        Ok(())
    }

    #[test]
    fn snapshot_ids_need_a_time_in_range() {
        for millis in [-1, 1 << 48] {
            assert!(matches!(
                new_snapshot_id(at_millis(millis)),
                Err(V3Error::Invalid(_))
            ));
        }
    }

    #[test]
    fn snapshot_paths_use_the_random_half() {
        assert_eq!(
            snapshot_path(&crate::snapshot::Snapshot::INITIAL_SNAPSHOT_ID),
            "snapshots/0F/1R/1CECHNKREP0F1RSTCMT0"
        );
        let millis = 1_765_000_000_000;
        let a = snapshot_id_from(millis, [0x00; 6]);
        let b = snapshot_id_from(millis, [0xFF; 6]);
        assert_eq!(&a.0[0..6], &b.0[0..6]);
        for id in [&a, &b] {
            let text = id.to_string();
            assert_eq!(
                snapshot_path(id),
                format!("snapshots/{}/{}/{text}", &text[10..12], &text[12..14])
            );
        }
        assert_ne!(snapshot_path(&a)[10..15], snapshot_path(&b)[10..15]);
    }

    #[test]
    fn catalog_root_paths() {
        assert_eq!(catalog_root_path(7), "catalog/roots/MF/NR/7");
        assert_eq!(
            catalog_root_path(1_765_000_000_000),
            "catalog/roots/16/1Q/1765000000000"
        );
        // consecutive versions spread over the fan-out directories
        let start = 1_765_000_000_000;
        let prefixes: std::collections::HashSet<String> = (start..start + 64)
            .map(|n| catalog_root_path(n)[14..19].to_string())
            .collect();
        assert!(prefixes.len() > 60);
    }

    #[test]
    fn fanout() {
        assert_eq!(
            fanout_path("nodes", "XP44D64XGR6Y157T7B7G"),
            "nodes/XP/44/XP44D64XGR6Y157T7B7G"
        );
    }

    #[test]
    fn fanout_names() {
        assert_eq!(fanout_name("XP44D64XGR6Y157T7B7G"), "XP/44/XP44D64XGR6Y157T7B7G");
        assert_eq!(
            snapshot_fanout_name(&crate::snapshot::Snapshot::INITIAL_SNAPSHOT_ID),
            "0F/1R/1CECHNKREP0F1RSTCMT0"
        );
    }

    #[test]
    fn chunk_names_parse_back() {
        let writer = WriterId([0xAB; 16]);
        for seq in [0, 1, 0x0102_0304_0506_0708, u64::MAX] {
            assert_eq!(parse_chunk_name(&chunk_name(&writer, seq)), Some((writer, seq)));
        }
    }

    #[test]
    fn only_canonical_chunk_names_parse() {
        let name = chunk_name(&WriterId([0xAB; 16]), 7);
        // another hash prefix
        let first = if name.starts_with('0') { '1' } else { '0' };
        assert_eq!(parse_chunk_name(&format!("{first}{}", &name[1..])), None);
        assert_ne!(name, name.to_lowercase());
        assert_eq!(parse_chunk_name(&name.to_lowercase()), None);
        assert_eq!(parse_chunk_name(&name[..43]), None);
        assert_eq!(parse_chunk_name(&format!("{name}0")), None);
        assert_eq!(parse_chunk_name(""), None);
        assert_eq!(parse_chunk_name("not base32 !"), None);
        // an Icechunk 2 chunk id is not a chunk name
        assert_eq!(parse_chunk_name(&crate::ChunkId::random().to_string()), None);
    }

    proptest::proptest! {
        #[test]
        fn chunk_names_round_trip(writer: [u8; 16], seq: u64) {
            let writer = WriterId(writer);
            proptest::prop_assert_eq!(
                parse_chunk_name(&chunk_name(&writer, seq)),
                Some((writer, seq))
            );
        }
    }
}
