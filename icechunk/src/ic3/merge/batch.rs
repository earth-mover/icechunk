//! Batched merges of detached snapshots: the types of
//! [`Repository::merge_batch`](crate::Repository::merge_batch).

use std::{num::NonZeroU16, sync::Arc};

use super::resolver::{MergeConflictResolver, UnresolvedConflict};
use crate::format::{SnapshotId, snapshot::SnapshotProperties};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchAction {
    Skip,
    Abort,
}

/// Decides what happens to a source that keeps conflicts after the resolver. When
/// the target branch moves during the batch, the batch is redone from the new tip,
/// so the resolver and the policy run again for the same sources: both should be
/// deterministic and free of side effects.
pub trait BatchConflictPolicy: Send + Sync {
    /// Called with the conflicts the resolver left unresolved for one source.
    fn on_unresolved(
        &self,
        source: &SnapshotId,
        conflicts: &[UnresolvedConflict],
    ) -> BatchAction;
}

/// Skips every source with unresolved conflicts.
#[derive(Clone, Copy, Debug, Default)]
pub struct SkipConflicting;

impl BatchConflictPolicy for SkipConflicting {
    fn on_unresolved(&self, _: &SnapshotId, _: &[UnresolvedConflict]) -> BatchAction {
        BatchAction::Skip
    }
}

/// Aborts the batch at the first source with unresolved conflicts.
#[derive(Clone, Copy, Debug, Default)]
pub struct AbortOnConflict;

impl BatchConflictPolicy for AbortOnConflict {
    fn on_unresolved(&self, _: &SnapshotId, _: &[UnresolvedConflict]) -> BatchAction {
        BatchAction::Abort
    }
}

#[derive(Clone)]
pub struct MergeBatchOptions {
    /// Default: `Merge <n> snapshots into <branch>`.
    pub message: Option<String>,
    pub properties: Option<SnapshotProperties>,
    /// `None`: the strict resolver.
    pub resolver: Option<Arc<dyn MergeConflictResolver>>,
    /// Attempts when the target branch moves during the batch. Each attempt merges
    /// every source again from the new tip, running the resolver and the policy again.
    pub tries: NonZeroU16,
}

impl std::fmt::Debug for MergeBatchOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeBatchOptions")
            .field("message", &self.message)
            .field("properties", &self.properties)
            .field("resolver", &self.resolver.as_ref().map(|_| "custom"))
            .field("tries", &self.tries)
            .finish()
    }
}

impl Default for MergeBatchOptions {
    fn default() -> Self {
        Self {
            message: None,
            properties: None,
            resolver: None,
            // 10
            tries: NonZeroU16::MIN.saturating_add(9),
        }
    }
}

#[derive(Debug)]
pub struct BatchOutcome {
    /// The batch commit; `None` when no source was merged (no commit).
    pub tip: Option<SnapshotId>,
    /// In input order.
    pub merged: Vec<SnapshotId>,
    pub skipped: Vec<(SnapshotId, Vec<UnresolvedConflict>)>,
}
