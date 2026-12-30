//! [`Repository`] operations on a spec version 3 repository.

use std::{
    collections::{BTreeSet, HashSet},
    future::ready,
    pin::pin,
    sync::Arc,
};

use futures::{StreamExt as _, TryStreamExt as _};
use icechunk_types::error::ICResultCtxExt as _;

use crate::{
    asset_manager::{Modification, check_modifiable},
    compat::{MaybeSendBoxStream, maybe_send_boxed},
    feature_flags::{
        COMMIT_FLAG, FeatureFlag, MOVE_NODE_FLAG, feature_flags_of, find_feature_flag_id,
        raise_if_feature_flag_disabled,
    },
    format::{
        SnapshotId,
        repo_info::{RepoState as _, RepoStatus},
        snapshot::{SnapshotInfo, SnapshotProperties},
    },
    ic3::catalog::{
        RepoInfoV3,
        edit::RepoEdit,
        snapshots::{self, SnapshotTable},
        store,
    },
    refs::RefErrorKind,
    session::Session,
    storage,
};

use super::{
    Repository, RepositoryError, RepositoryErrorKind, RepositoryResult, VersionInfo,
    RefVersionInfo, version_named_from, UnresolvedVersionInfo,
};

fn ref_not_found(name: &str) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(
        name.to_string(),
    )))
}

impl Repository {
    pub(super) async fn repo_info_v3(&self) -> RepositoryResult<Arc<RepoInfoV3>> {
        self.asset_manager.fetch_repo_info_v3().await
    }

    async fn change_v3(&self, edit: RepoEdit) -> RepositoryResult<Arc<RepoInfoV3>> {
        self.asset_manager
            .update_repo_info_v3(self.config.repo_update_retries(), &edit)
            .await
    }

    pub(super) fn branch_tip_v3(
        info: &RepoInfoV3,
        branch: &str,
    ) -> RepositoryResult<SnapshotId> {
        info.data.branches.get(branch).cloned().ok_or_else(|| ref_not_found(branch))
    }

    fn tag_target_v3(info: &RepoInfoV3, tag: &str) -> RepositoryResult<SnapshotId> {
        info.data.tags.get(tag).cloned().ok_or_else(|| ref_not_found(tag))
    }

    /// The snapshot `version` names in `info`. A snapshot id must be in `info`; a
    /// branch or a tag resolves without reading a snapshot entry.
    async fn resolve_ref_version_v3(
        &self,
        info: &Arc<RepoInfoV3>,
        version: &RefVersionInfo,
    ) -> RepositoryResult<SnapshotId> {
        match version {
            RefVersionInfo::SnapshotId(id) => {
                SnapshotTable::new(Arc::clone(&self.asset_manager), &info.data)
                    .expect(id)
                    .await?;
                Ok(id.clone())
            }
            RefVersionInfo::TagRef(tag) => Self::tag_target_v3(info, tag),
            RefVersionInfo::BranchTipRef(branch) => Self::branch_tip_v3(info, branch),
            RefVersionInfo::AsOf { branch, at } => {
                let tip = Self::branch_tip_v3(info, branch)?;
                let ancestry = snapshots::ancestry(
                    Arc::clone(&self.asset_manager),
                    Arc::clone(info),
                    tip,
                );
                let mut at_or_before = pin!(
                    ancestry.try_skip_while(|snap| ready(Ok(snap.flushed_at > *at)))
                );
                match at_or_before.try_next().await? {
                    Some(snap) => Ok(snap.id),
                    None => Err(RepositoryError::capture(
                        RepositoryErrorKind::InvalidAsOfSpec {
                            branch: branch.clone(),
                            at: *at,
                        },
                    )),
                }
            },
        }
    }


    // pub(super) async fn resolve_in_v3(
    //     &self,
    //     info: &Arc<RepoInfoV3>,
    //     version: &VersionInfo,
    // ) -> RepositoryResult<SnapshotId> {
    //     match version {
    //         VersionInfo::SnapshotId(id) => {
    //             SnapshotTable::new(Arc::clone(&self.asset_manager), &info.data)
    //                 .expect(id)
    //                 .await?;
    //             Ok(id.clone())
    //         }
    //         VersionInfo::TagRef(tag) => Self::tag_target_v3(info, tag),
    //         VersionInfo::BranchTipRef(branch) => Self::branch_tip_v3(info, branch),
    //         VersionInfo::AsOf { branch, at } => {
    //             let tip = Self::branch_tip_v3(info, branch)?;
    //             let ancestry = snapshots::ancestry(
    //                 Arc::clone(&self.asset_manager),
    //                 Arc::clone(info),
    //                 tip,
    //             );
    //             let mut at_or_before = pin!(
    //                 ancestry.try_skip_while(|snap| ready(Ok(snap.flushed_at > *at)))
    //             );
    //             match at_or_before.try_next().await? {
    //                 Some(snap) => Ok(snap.id),
    //                 None => Err(RepositoryError::capture(
    //                     RepositoryErrorKind::InvalidAsOfSpec {
    //                         branch: branch.clone(),
    //                         at: *at,
    //                     },
    //                 )),
    //             }
    //         },
    //         VersionInfo::Relative { .. } => {todo!()}
    //     }
    // }

    /// Refuses unless the repository can be modified (see
    /// [`crate::asset_manager::check_modifiable`]). Returns the repo info
    /// it checked.
    pub(super) async fn fail_unless_modifiable_v3(
        &self,
        error_msg: &str,
    ) -> RepositoryResult<Arc<RepoInfoV3>> {
        let info = self.repo_info_v3().await?;
        check_modifiable(&info.data, Modification::Any, Some(error_msg))?;
        Ok(info)
    }

    pub(super) async fn save_config_v3(&self) -> RepositoryResult<storage::VersionInfo> {
        let new = self
            .change_v3(RepoEdit::SetConfig {
                config: Box::new(self.config().clone()),
                undecodable: self.undecodable_config.clone(),
            })
            .await?;
        Ok(store::version_info(new.n))
    }

    pub(super) async fn get_metadata_v3(&self) -> RepositoryResult<SnapshotProperties> {
        Ok(self.repo_info_v3().await?.data.metadata.clone())
    }

    pub(super) async fn update_metadata_v3(
        &self,
        metadata: &SnapshotProperties,
    ) -> RepositoryResult<SnapshotProperties> {
        let new = self
            .change_v3(RepoEdit::SetMetadata { metadata: metadata.clone(), merge: true })
            .await?;
        Ok(new.data.metadata.clone())
    }

    pub(super) async fn set_metadata_v3(
        &self,
        metadata: &SnapshotProperties,
    ) -> RepositoryResult<()> {
        self.change_v3(RepoEdit::SetMetadata {
            metadata: metadata.clone(),
            merge: false,
        })
        .await?;
        Ok(())
    }

    pub(super) async fn get_status_v3(&self) -> RepositoryResult<RepoStatus> {
        self.repo_info_v3().await?.data.status().inject()
    }

    pub(super) async fn set_status_v3(
        &self,
        status: &RepoStatus,
    ) -> RepositoryResult<()> {
        self.change_v3(RepoEdit::SetStatus(status.clone())).await?;
        Ok(())
    }

    pub(super) async fn feature_flags_v3(&self) -> RepositoryResult<Vec<FeatureFlag>> {
        let info = self.repo_info_v3().await?;
        let enabled_flags: HashSet<u16> =
            info.data.enabled_feature_flags.iter().copied().collect();
        let disabled_flags: HashSet<u16> =
            info.data.disabled_feature_flags.iter().copied().collect();
        Ok(feature_flags_of(self.spec_version)
            .map(|(name, id, default)| {
                let setting = enabled_flags
                    .get(&id)
                    .map(|_| true)
                    .or_else(|| disabled_flags.get(&id).map(|_| false));
                FeatureFlag::new(id, name, default, setting)
            })
            .collect())
    }

    pub(super) async fn set_feature_flag_v3(
        &self,
        feature_flag: &str,
        set_to: Option<bool>,
    ) -> RepositoryResult<()> {
        let id = find_feature_flag_id(feature_flag, self.spec_version).inject()?;
        self.change_v3(RepoEdit::SetFeatureFlag { id, value: set_to }).await?;
        Ok(())
    }

    pub(super) async fn create_branch_v3(
        &self,
        branch_name: &str,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<()> {
        self.change_v3(RepoEdit::CreateBranch {
            name: branch_name.to_string(),
            snapshot: snapshot_id.clone(),
        })
        .await?;
        Ok(())
    }

    pub(super) async fn list_branches_v3(&self) -> RepositoryResult<BTreeSet<String>> {
        Ok(self.repo_info_v3().await?.data.branches.keys().cloned().collect())
    }

    pub(super) async fn lookup_branch_v3(
        &self,
        branch: &str,
    ) -> RepositoryResult<SnapshotId> {
        Self::branch_tip_v3(&*self.repo_info_v3().await?, branch)
    }

    pub(super) async fn lookup_snapshot_v3(
        &self,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<SnapshotInfo> {
        let info = self.repo_info_v3().await?;
        let entry = SnapshotTable::new(Arc::clone(&self.asset_manager), &info.data)
            .expect(snapshot_id)
            .await?;
        Ok(snapshots::snapshot_info(snapshot_id.clone(), entry))
    }

    pub(super) async fn reset_branch_v3(
        &self,
        branch: &str,
        to_snapshot_id: &SnapshotId,
        from_snapshot_id: Option<&SnapshotId>,
    ) -> RepositoryResult<()> {
        self.change_v3(RepoEdit::ResetBranch {
            name: branch.to_string(),
            to: to_snapshot_id.clone(),
            from: from_snapshot_id.cloned(),
        })
        .await?;
        Ok(())
    }

    pub(super) async fn delete_branch_v3(&self, branch: &str) -> RepositoryResult<()> {
        self.change_v3(RepoEdit::DeleteBranch { name: branch.to_string() }).await?;
        Ok(())
    }

    pub(super) async fn create_tag_v3(
        &self,
        tag_name: &str,
        snapshot_id: &SnapshotId,
    ) -> RepositoryResult<()> {
        self.change_v3(RepoEdit::CreateTag {
            name: tag_name.to_string(),
            snapshot: snapshot_id.clone(),
        })
        .await?;
        Ok(())
    }

    pub(super) async fn delete_tag_v3(&self, tag: &str) -> RepositoryResult<()> {
        self.change_v3(RepoEdit::DeleteTag { name: tag.to_string() }).await?;
        Ok(())
    }

    pub(super) async fn list_tags_v3(&self) -> RepositoryResult<BTreeSet<String>> {
        Ok(self.repo_info_v3().await?.data.tags.keys().cloned().collect())
    }

    pub(super) async fn lookup_tag_v3(&self, tag: &str) -> RepositoryResult<SnapshotId> {
        Self::tag_target_v3(&*self.repo_info_v3().await?, tag)
    }

    pub(super) async fn resolve_version_v3(
        &self,
        info: &Arc<RepoInfoV3>,
        version: &VersionInfo,
    ) -> RepositoryResult<SnapshotId> {
        // let info = self.repo_info_v3().await?;
        // self.resolve_in_v3(&info, version).await
        match version.try_into() {
            Ok(ref_version_info) => { self.resolve_ref_version_v3(
                info, &ref_version_info
            ).await },
            Err(UnresolvedVersionInfo::Relative { base, offset }) => {
                let head_snapshot_id = self.resolve_ref_version_v3(
                    info, &base
                ).await?;
                let ancestry = snapshots::ancestry(
                    Arc::clone(&self.asset_manager),
                    Arc::clone(info),
                    head_snapshot_id.clone(),
                );
                let snap = pin!(ancestry.skip(offset)).next().await;

                match snap {
                    Some(relative_snapshot) => {
                        Ok(relative_snapshot?.id)
                    },
                    None => Err(RepositoryError::capture(
                        RepositoryErrorKind::InvalidRelativeOffset {
                            snapshot_id: head_snapshot_id.to_string(),
                            offset,
                        },
                    ))
                }
            }
        }
    }

    pub(super) async fn version_named_v3(
        &self,
        name: &str,
    ) -> RepositoryResult<VersionInfo> {
        let info = self.repo_info_v3().await?;
        version_named_from(
            name,
            info.data.branches.contains_key(name),
            info.data.tags.contains_key(name),
        )
    }

    pub(super) async fn ancestry_v3(
        &self,
        version: &VersionInfo,
    ) -> RepositoryResult<MaybeSendBoxStream<'static, RepositoryResult<SnapshotInfo>>>
    {
        let info = self.repo_info_v3().await?;
        let snapshot_id = self.resolve_version_v3(&info, version).await?;
        Ok(maybe_send_boxed!(snapshots::ancestry(
            Arc::clone(&self.asset_manager),
            info,
            snapshot_id
        )))
    }

    pub(super) async fn writable_session_v3(
        &self,
        branch: &str,
    ) -> RepositoryResult<Session> {
        let info =
            self.fail_unless_modifiable_v3("Cannot create writable session").await?;
        raise_if_feature_flag_disabled(
            &info.data,
            COMMIT_FLAG,
            "create writable session",
        )
        .inject()?;
        let snapshot_id = Self::branch_tip_v3(&info, branch)?;

        let session = Session::create_writable_session(
            self.config.clone(),
            self.storage_settings.clone(),
            Arc::clone(&self.storage),
            Arc::clone(&self.asset_manager),
            Arc::clone(&self.virtual_resolver),
            Some(branch.to_string()),
            snapshot_id.clone(),
            self.default_commit_metadata.clone(),
        );

        self.preload_manifests(snapshot_id);

        Ok(session)
    }

    pub(super) async fn rearrange_session_v3(
        &self,
        branch: &str,
    ) -> RepositoryResult<Session> {
        let info =
            self.fail_unless_modifiable_v3("Cannot create rearrange session").await?;
        raise_if_feature_flag_disabled(
            &info.data,
            COMMIT_FLAG,
            "create rearrange session",
        )
        .inject()?;
        raise_if_feature_flag_disabled(
            &info.data,
            MOVE_NODE_FLAG,
            "create rearrange session",
        )
        .inject()?;
        let snapshot_id = Self::branch_tip_v3(&info, branch)?;

        let session = Session::create_rearrange_session(
            self.config.clone(),
            self.storage_settings.clone(),
            Arc::clone(&self.storage),
            Arc::clone(&self.asset_manager),
            Arc::clone(&self.virtual_resolver),
            branch.to_string(),
            snapshot_id.clone(),
            self.default_commit_metadata.clone(),
        );

        self.preload_manifests(snapshot_id);

        Ok(session)
    }
}
