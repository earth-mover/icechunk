//! Index compaction (N§8.5): the deltas of a snapshot folded into its index trees,
//! recorded as a maintenance snapshot.

use std::sync::Arc;

use chrono::{SubsecRound as _, Utc};
use futures::future::try_join_all;
use icechunk_types::error::ICResultCtxExt as _;

use super::{
    cow::{self, Mutation},
    index::delta::{DeltaEntry, merge_newest_wins, part_entries},
    invalid, malformed,
    pack::TreePolicy,
    snapshot::{SnapshotV3, TreeSel},
    tree::TreeReader,
};
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    format::{
        SnapshotId,
        v3::page::{SnapshotData, SnapshotKind},
    },
    session::{SessionError, SessionErrorKind, SessionResult},
};

pub const COMPACTION_MESSAGE: &str = "compaction";

/// Which deltas a compaction folds into the index trees.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CompactionScope {
    /// Every delta: queries read only the index trees afterwards.
    #[default]
    All,
    /// Only the top tier, the one tier merges never bound; lower tiers stay deltas.
    TopTier,
}

/// Folds the deltas of `tip` that `scope` selects into its index trees: per index, the
/// parts of those deltas merge newest wins, keeping tombstones; a put is inserted if
/// absent and a tombstone deletes its key. Returns the maintenance snapshot on `tip`,
/// with the node and chunk-refs roots of `tip` and its delta list without the consumed
/// deltas; `None` when `scope` selects no delta. Writes the index pages, not the
/// snapshot.
pub async fn compact(
    am: &Arc<AssetManager>,
    config: &RepositoryConfig,
    tip: &SnapshotV3,
    scope: CompactionScope,
) -> SessionResult<Option<SnapshotData>> {
    let cfg = config.ic3();
    // `>=`: deltas above the top tier remain after the tier count is lowered
    let top = cfg.delta_tiers().saturating_sub(1);
    let deltas = &tip.data.deltas;
    let consumed = match scope {
        CompactionScope::All => deltas.len(),
        CompactionScope::TopTier => deltas.iter().take_while(|d| d.tier >= top).count(),
    };
    if consumed == 0 {
        return Ok(None);
    }
    // folding a delta while an older one stays would reorder them
    if deltas[consumed..].iter().any(|d| d.tier >= top) {
        return Err(malformed("a top-tier delta follows a lower-tier one")).inject();
    }

    let indexes = &tip.data.indexes;
    let mut sources: Vec<Vec<TreeSel>> = vec![Vec::new(); indexes.len()];
    for (delta, d) in deltas[..consumed].iter().enumerate() {
        for (part, p) in d.parts.iter().enumerate() {
            let pos = indexes
                .iter()
                .position(|(def, _)| def.id == p.index)
                .ok_or_else(|| {
                    malformed(format!("a delta part of no index: {:?}", p.index))
                })
                .inject()?;
            sources[pos].push(TreeSel::DeltaPart { delta, part });
        }
    }

    let reader = TreeReader::new(Arc::clone(am), tip);
    let policy = TreePolicy::for_tree(cfg, TreeSel::Index(0));
    let indexes = try_join_all(indexes.iter().zip(sources).enumerate().map(
        |(i, ((def, root), parts))| {
            let (reader, policy) = (&reader, &policy);
            async move {
                if parts.is_empty() {
                    return Ok((def.clone(), root.clone()));
                }
                let inputs = try_join_all(
                    parts.into_iter().map(|t| part_entries(reader, t, Vec::new(), None)),
                )
                .await?;
                let muts = am
                    .run_blocking(move || Ok(merge_newest_wins(inputs).map(mutations)))
                    .await
                    .inject()??;
                let out = cow::apply(reader, am, TreeSel::Index(i), muts, policy).await?;
                Ok::<_, SessionError>((def.clone(), out.root))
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
        id: SnapshotId::random(),
        flushed_at,
        message: COMPACTION_MESSAGE.to_string(),
        metadata: Vec::new(),
        kind: SnapshotKind::Maintenance,
        generation,
        parent_id: Some(tip.id().clone()),
        nodes: tip.data.nodes.clone(),
        chunk_refs: tip.data.chunk_refs.clone(),
        indexes,
        deltas: deltas[consumed..].to_vec(),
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
