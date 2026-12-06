//! Index compaction (N§8.5): the deltas of a snapshot's indexes folded into their
//! trees, recorded as a maintenance snapshot.

use std::sync::Arc;

use chrono::{SubsecRound as _, Utc};
use futures::future::try_join_all;
use icechunk_types::error::ICResultCtxExt as _;

use super::{
    V3ResultExt as _,
    cow::{self, Mutation},
    index::{
        btree_data,
        delta::{DeltaEntry, delta_entries, merge_newest_wins},
        ensure_indexes_supported,
    },
    invalid, malformed,
    pack::TreePolicy,
    snapshot::{SnapshotV3, TreeSel},
    tree::TreeReader,
};
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    format::v3::{
        ids::new_snapshot_id,
        page::{BTreeIndexData, IndexData, IndexEntryData, SnapshotData, SnapshotKind},
    },
    session::{SessionError, SessionErrorKind, SessionResult},
};

pub const COMPACTION_MESSAGE: &str = "compaction";

/// Which deltas of each index a compaction folds into its tree.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CompactionScope {
    /// Every delta: queries read only the index trees afterwards.
    #[default]
    All,
    /// Only the top tier, the one tier merges never bound; lower tiers stay deltas.
    TopTier,
}

/// Folds the deltas of `tip` that `scope` selects into their index trees, index by
/// index: the selected deltas of an index merge newest wins, keeping tombstones; a
/// put is inserted if absent and a tombstone deletes its key. `indexes` names the
/// indexes to compact, all of them when `None`; a name `tip` doesn't have is an
/// error. Returns the maintenance snapshot on `tip`, with the node and chunk-refs
/// roots of `tip` and each index's deltas without the folded ones; `None` when
/// `scope` selects no delta of any of those indexes. Writes the index pages, not the
/// snapshot.
pub async fn compact(
    am: &Arc<AssetManager>,
    config: &RepositoryConfig,
    tip: &SnapshotV3,
    scope: CompactionScope,
    indexes: Option<&[&str]>,
) -> SessionResult<Option<SnapshotData>> {
    let cfg = config.ic3();
    // `>=`: deltas above the top tier remain after the tier count is lowered
    let top = cfg.delta_tiers().saturating_sub(1);
    ensure_indexes_supported(tip)?;
    if let Some(unknown) =
        indexes.into_iter().flatten().find(|name| tip.index_by_name(name).is_none())
    {
        return Err(invalid(format!("compaction of an unknown index: {unknown:?}")))
            .inject();
    }
    let selected = |name: &str| indexes.is_none_or(|names| names.contains(&name));
    // per index: its deltas, and how many of them, from the oldest, are folded
    let folded = tip
        .data
        .indexes
        .iter()
        .enumerate()
        .map(|(pos, entry)| {
            let btree = btree_data(tip, pos)?;
            let deltas = &btree.deltas;
            let in_scope = match scope {
                CompactionScope::All => deltas.len(),
                CompactionScope::TopTier => {
                    deltas.iter().take_while(|d| d.tier >= top).count()
                }
            };
            // folding a delta while an older one stays would reorder them
            if deltas[in_scope..].iter().any(|d| d.tier >= top) {
                return Err(malformed("a top-tier delta follows a lower-tier one"))
                    .inject();
            }
            Ok((btree, if selected(&entry.def.name) { in_scope } else { 0 }))
        })
        .collect::<SessionResult<Vec<_>>>()?;
    if folded.iter().all(|(_, n)| *n == 0) {
        return Ok(None);
    }

    let reader = TreeReader::new(Arc::clone(am), tip);
    let policy = TreePolicy::for_tree(cfg, TreeSel::Index(0));
    let indexes = try_join_all(tip.data.indexes.iter().zip(folded).enumerate().map(
        |(index, (entry, (btree, folded)))| {
            let (reader, policy) = (&reader, &policy);
            async move {
                let tree = if folded == 0 {
                    btree.tree.clone()
                } else {
                    let inputs = try_join_all((0..folded).map(|delta| {
                        let tree = TreeSel::Delta { index, delta };
                        delta_entries(reader, tree, Vec::new(), None)
                    }))
                    .await?;
                    let muts = am
                        .run_blocking(
                            move || Ok(merge_newest_wins(inputs).map(mutations)),
                        )
                        .await
                        .inject()??;
                    cow::apply(reader, am, TreeSel::Index(index), muts, policy)
                        .await?
                        .root
                };
                Ok::<_, SessionError>(IndexEntryData {
                    def: entry.def.clone(),
                    data: IndexData::BTree(BTreeIndexData {
                        tree,
                        deltas: btree.deltas[folded..].to_vec(),
                    }),
                })
            }
        },
    ))
    .await?;

    let generation = tip
        .data
        .generation
        .checked_add(1)
        .ok_or_else(|| invalid("snapshot generation overflow"))
        .inject()?;
    // FIXME(ic3): clock-drift check, as for commits.
    let flushed_at = Utc::now().trunc_subsecs(6);
    if flushed_at <= tip.data.flushed_at {
        return Err(SessionError::capture(
            SessionErrorKind::InvalidSnapshotTimestampOrdering {
                parent: tip.data.flushed_at,
                child: flushed_at,
            },
        ));
    }
    Ok(Some(SnapshotData {
        id: new_snapshot_id(flushed_at).or_repo().inject()?,
        flushed_at,
        message: COMPACTION_MESSAGE.to_string(),
        metadata: Vec::new(),
        kind: SnapshotKind::Maintenance,
        generation,
        parent_id: Some(tip.id().clone()),
        nodes: tip.data.nodes.clone(),
        chunk_refs: tip.data.chunk_refs.clone(),
        indexes,
    }))
}

fn mutations(merged: Vec<DeltaEntry>) -> Vec<Mutation<()>> {
    merged
        .into_iter()
        .map(|DeltaEntry { key, put }| match put {
            true => Mutation::PutIfAbsent(key, ()),
            false => Mutation::Delete(key),
        })
        .collect()
}
