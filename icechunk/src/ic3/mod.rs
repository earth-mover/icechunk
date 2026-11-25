//! Icechunk 3 (spec version 3): page I/O and cache, tree packing, tree reads,
//! copy-on-write tree updates, node reads, commits, index compaction and merges.

pub mod commit;
pub mod compact;
pub mod cow;
pub mod diff;
pub mod index;
pub(crate) mod leaf_run;
pub mod logical;
pub mod merge;
pub mod moves;
pub mod pack;
pub mod pages;
pub mod query;
pub mod read;
pub mod repo_d;
#[cfg(test)]
mod request_count_tests;
pub mod snapshot;
pub mod tree;
#[cfg(test)]
mod unsupported_index_tests;

use std::fmt::Display;

use crate::{
    format::{IcechunkFormatErrorKind, v3::V3Error},
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
};

pub(crate) fn v3_error(e: V3Error) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::FormatError(
        IcechunkFormatErrorKind::V3(e),
    ))
}

pub(crate) fn malformed(m: impl Display) -> RepositoryError {
    v3_error(V3Error::Malformed(m.to_string()))
}

pub(crate) fn invalid(m: impl Display) -> RepositoryError {
    v3_error(V3Error::Invalid(m.to_string()))
}

pub(crate) trait V3ResultExt<T> {
    fn or_repo(self) -> RepositoryResult<T>;
}

impl<T> V3ResultExt<T> for Result<T, V3Error> {
    fn or_repo(self) -> RepositoryResult<T> {
        self.map_err(v3_error)
    }
}

#[cfg(test)]
pub(crate) mod test_utils {
    use std::sync::Arc;

    use super::{
        pack::{ClosePolicy, TreePolicy},
        snapshot::TreeSel,
    };
    use crate::{
        Storage,
        asset_manager::AssetManager,
        config::Ic3Config,
        format::{
            format_constants::SpecVersionBin,
            v3::page::{
                ChildRef, LeafOrInternal, ObjectKind, Page, PageId, TreeRootData,
            },
        },
        new_in_memory_storage,
        storage::{Settings, metering::MeteringStorage},
    };

    /// An asset manager over metered in-memory storage, with page caches.
    pub(crate) async fn metered_manager() -> (Arc<MeteringStorage>, AssetManager) {
        let backend = new_in_memory_storage().await.expect("in-memory storage");
        let metered = Arc::new(MeteringStorage::new(backend));
        let storage: Arc<dyn Storage + Send + Sync> = Arc::clone(&metered) as _;
        let am = AssetManager::new_no_cache(
            storage,
            Settings::default(),
            SpecVersionBin::V3,
            3,
            16,
        )
        .with_ic3_config(Ic3Config {
            page_cache_compressed_bytes: Some(64 << 20),
            page_cache_decoded_bytes: Some(64 << 20),
            ..Ic3Config::default()
        });
        (metered, am)
    }

    pub(crate) fn tiny_policy(leaf: u64, internal: u64, root_budget: u64) -> TreePolicy {
        let close = |stored_target| ClosePolicy {
            stored_target,
            decoded_cap: 16 << 20,
            zstd_level: 3,
        };
        TreePolicy { leaf: close(leaf), internal: close(internal), root_budget }
    }

    /// A stored tree, walked by [`walk_tree`].
    pub(crate) struct Walked {
        /// In order.
        pub keys: Vec<Vec<u8>>,
        /// In key order.
        pub leaves: Vec<PageId>,
        /// The stored pages, depth first in key order.
        pub pages: Vec<Arc<Page>>,
        pub objects: u64,
        pub stored_bytes: u64,
    }

    /// Walks the stored tree from its root, checking levels, first keys, entry counts,
    /// every child's objects and stored bytes and the root's totals against the stored
    /// pages, and key order.
    pub(crate) async fn walk_tree(
        am: &AssetManager,
        tree: TreeSel,
        root: &TreeRootData,
    ) -> Result<Walked, Box<dyn std::error::Error>> {
        let mut w = Walked {
            keys: Vec::new(),
            leaves: Vec::new(),
            pages: Vec::new(),
            objects: 0,
            stored_bytes: 0,
        };
        let children = match &root.root {
            LeafOrInternal::Leaf(e) => {
                assert_eq!(root.height, 0);
                assert_eq!((root.object_count, root.stored_bytes), (0, 0));
                w.keys.extend((0..e.len()).filter_map(|i| e.key(i).map(<[u8]>::to_vec)));
                return Ok(w);
            }
            LeafOrInternal::Internal { level, children } => {
                assert_eq!(*level, root.height);
                assert!(!children.is_empty());
                children.clone()
            }
        };
        // depth first, in key order
        let mut stack: Vec<(ChildRef, u8)> =
            children.into_iter().rev().map(|c| (c, root.height - 1)).collect();
        while let Some((child, level)) = stack.pop() {
            let kind = if level == 0 { tree.leaf_kind() } else { ObjectKind::Internal };
            let (page, stored_len) =
                am.fetch_ic3_page_sized(tree.dir(), kind, &child.id).await?;
            w.objects += 1;
            w.stored_bytes += stored_len;
            assert_eq!(page.level(), level);
            assert!(!page.is_empty());
            assert_eq!(page.keys()?.get(0)?, child.first_key);
            if level == 0 {
                assert_eq!(page.len() as u64, child.entries);
                assert_eq!((child.objects, child.stored_bytes), (1, stored_len));
                w.keys.extend(page.keys()?.iter_from(0).collect::<Result<Vec<_>, _>>()?);
                w.leaves.push(child.id);
            } else {
                assert_eq!(page.child_entries()?.iter().sum::<u64>(), child.entries);
                let grandchildren: Vec<ChildRef> =
                    (0..page.len()).map(|i| page.child(i)).collect::<Result<_, _>>()?;
                assert_eq!(
                    child.objects,
                    1 + grandchildren.iter().map(|c| c.objects).sum::<u64>()
                );
                assert_eq!(
                    child.stored_bytes,
                    stored_len
                        + grandchildren.iter().map(|c| c.stored_bytes).sum::<u64>()
                );
                stack.extend(grandchildren.into_iter().rev().map(|c| (c, level - 1)));
            }
            w.pages.push(page);
        }
        assert!(w.keys.windows(2).all(|p| p[0] < p[1]), "keys out of order");
        assert_eq!((root.object_count, root.stored_bytes), (w.objects, w.stored_bytes));
        Ok(w)
    }
}
