//! `Repository.diff`'s `Diff`. On spec version 3 it holds the lazy diff and reads
//! an array's changed chunk coordinates only when asked; earlier versions have
//! them all from the start.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::{StreamExt as _, TryStreamExt as _, stream::BoxStream};
use icechunk::diff::Diff;
use icechunk::format::format_constants::SpecVersionBin;
use icechunk::format::{ChunkIndices, Move, Path};
use icechunk::ic3::diff::LazyDiff;
use icechunk::repository::{Repository, RepositoryResult, VersionInfo};
use icechunk::session::SessionResult;
use tokio::sync::{Mutex, OnceCell};

use crate::errors::chain_message;
use crate::repository::JsMovedNode;

/// One array's changed chunk coordinates, read as consumed.
pub(crate) type Coords = BoxStream<'static, RepositoryResult<ChunkIndices>>;

/// Every changed chunk coordinate, by array path.
pub(crate) type AllChunks = BTreeMap<String, Vec<Vec<u32>>>;

enum Chunks {
    Read(BTreeMap<Path, BTreeSet<ChunkIndices>>),
    Lazy(LazyDiff),
}

pub(crate) struct DiffData {
    pub(crate) new_groups: Vec<String>,
    pub(crate) new_arrays: Vec<String>,
    pub(crate) deleted_groups: Vec<String>,
    pub(crate) deleted_arrays: Vec<String>,
    pub(crate) updated_groups: Vec<String>,
    pub(crate) updated_arrays: Vec<String>,
    pub(crate) arrays_with_updated_chunks: Vec<String>,
    pub(crate) moved_nodes: Vec<JsMovedNode>,
    chunks: Chunks,
    all: OnceCell<AllChunks>,
}

fn strings(paths: impl IntoIterator<Item = Path>) -> Vec<String> {
    paths.into_iter().map(|p| p.to_string()).collect()
}

fn moves(moves: Vec<Move>) -> Vec<JsMovedNode> {
    moves
        .into_iter()
        .map(|m| JsMovedNode { from: m.from.to_string(), to: m.to.to_string() })
        .collect()
}

fn all_chunks(chunks: &BTreeMap<Path, BTreeSet<ChunkIndices>>) -> AllChunks {
    chunks
        .iter()
        .map(|(path, coords)| {
            (path.to_string(), coords.iter().map(|c| c.0.clone()).collect())
        })
        .collect()
}

impl DiffData {
    /// The diff from `from` to `to`: lazy on spec version 3, which reads where the
    /// node trees differ and no chunk refs.
    pub(crate) async fn new(
        repo: &Repository,
        from: &VersionInfo,
        to: &VersionInfo,
    ) -> SessionResult<Self> {
        if repo.spec_version() >= SpecVersionBin::V3 {
            Ok(Self::lazy(repo.diff_lazy(from, to).await?))
        } else {
            Ok(Self::read(repo.diff(from, to).await?))
        }
    }

    fn lazy(mut diff: LazyDiff) -> Self {
        Self {
            new_groups: strings(std::mem::take(&mut diff.new_groups)),
            new_arrays: strings(std::mem::take(&mut diff.new_arrays)),
            deleted_groups: strings(std::mem::take(&mut diff.deleted_groups)),
            deleted_arrays: strings(std::mem::take(&mut diff.deleted_arrays)),
            updated_groups: strings(std::mem::take(&mut diff.updated_groups)),
            updated_arrays: strings(std::mem::take(&mut diff.updated_arrays)),
            arrays_with_updated_chunks: diff
                .arrays_with_updated_chunks()
                .map(|p| p.to_string())
                .collect(),
            moved_nodes: moves(std::mem::take(&mut diff.moved_nodes)),
            chunks: Chunks::Lazy(diff),
            all: OnceCell::new(),
        }
    }

    fn read(diff: Diff) -> Self {
        Self {
            new_groups: strings(diff.new_groups),
            new_arrays: strings(diff.new_arrays),
            deleted_groups: strings(diff.deleted_groups),
            deleted_arrays: strings(diff.deleted_arrays),
            updated_groups: strings(diff.updated_groups),
            updated_arrays: strings(diff.updated_arrays),
            arrays_with_updated_chunks: diff
                .updated_chunks
                .keys()
                .map(|p| p.to_string())
                .collect(),
            moved_nodes: moves(diff.moved_nodes),
            all: OnceCell::from(all_chunks(&diff.updated_chunks)),
            chunks: Chunks::Read(diff.updated_chunks),
        }
    }

    /// The changed chunk coordinates of the array at `path`, in key order; none for
    /// an array not in `arrays_with_updated_chunks`.
    pub(crate) fn chunks_of(&self, path: &str) -> Result<Coords, String> {
        let path = Path::try_from(path).map_err(|e| chain_message(&e))?;
        Ok(match &self.chunks {
            Chunks::Lazy(lazy) => lazy.updated_chunks_of(&path).boxed(),
            Chunks::Read(chunks) => {
                let coords: Vec<_> =
                    chunks.get(&path).into_iter().flatten().cloned().map(Ok).collect();
                futures::stream::iter(coords).boxed()
            }
        })
    }

    /// Every changed chunk coordinate, read on the first call for a lazy diff.
    pub(crate) async fn all_chunks(&self) -> Result<&AllChunks, String> {
        self.all
            .get_or_try_init(|| async {
                match &self.chunks {
                    Chunks::Lazy(lazy) => lazy
                        .updated_chunks()
                        .await
                        .map(|chunks| all_chunks(&chunks))
                        .map_err(|e| chain_message(&e)),
                    Chunks::Read(chunks) => Ok(all_chunks(chunks)),
                }
            })
            .await
    }
}

/// The comparison of two versions, from `Repository.diff`.
#[cfg_attr(not(browser), napi_derive::napi(js_name = "Diff"))]
#[cfg_attr(browser, wasm_bindgen::prelude::wasm_bindgen(js_name = Diff))]
pub struct JsDiff(pub(crate) Arc<DiffData>);

/// One array's changed chunk coordinates, read as iterated with `for await`.
#[cfg_attr(not(browser), napi_derive::napi(async_iterator, js_name = "UpdatedChunks"))]
#[cfg_attr(browser, wasm_bindgen::prelude::wasm_bindgen(js_name = UpdatedChunks))]
pub struct JsUpdatedChunks(pub(crate) Arc<Mutex<Coords>>);

impl JsUpdatedChunks {
    pub(crate) fn new(coords: Coords) -> Self {
        Self(Arc::new(Mutex::new(coords)))
    }

    /// The next coordinate, `None` once done.
    pub(crate) async fn next_coords(
        coords: Arc<Mutex<Coords>>,
    ) -> Result<Option<Vec<u32>>, String> {
        let next = coords.lock().await.try_next().await;
        next.map(|c| c.map(|c| c.0)).map_err(|e| chain_message(&e))
    }

    /// Ends the iteration: `break` out of `for await`.
    pub(crate) async fn finish(coords: Arc<Mutex<Coords>>) {
        *coords.lock().await = futures::stream::empty().boxed();
    }
}

#[cfg(not(browser))]
mod native {
    use std::future::Future;

    use napi::bindgen_prelude::AsyncGenerator;
    use napi_derive::napi;

    use super::*;

    #[napi]
    impl JsDiff {
        /// The groups added in `to`.
        #[napi(getter)]
        pub fn new_groups(&self) -> Vec<String> {
            self.0.new_groups.clone()
        }

        /// The arrays added in `to`.
        #[napi(getter)]
        pub fn new_arrays(&self) -> Vec<String> {
            self.0.new_arrays.clone()
        }

        /// The groups deleted in `to`.
        #[napi(getter)]
        pub fn deleted_groups(&self) -> Vec<String> {
            self.0.deleted_groups.clone()
        }

        /// The arrays deleted in `to`.
        #[napi(getter)]
        pub fn deleted_arrays(&self) -> Vec<String> {
            self.0.deleted_arrays.clone()
        }

        /// The groups whose zarr metadata changed.
        #[napi(getter)]
        pub fn updated_groups(&self) -> Vec<String> {
            self.0.updated_groups.clone()
        }

        /// The arrays whose zarr metadata changed.
        #[napi(getter)]
        pub fn updated_arrays(&self) -> Vec<String> {
            self.0.updated_arrays.clone()
        }

        /// The arrays whose chunks may have changed, independent of `updatedArrays`.
        /// In spec version 3 repositories an array can be listed with no changed
        /// chunks, after writes that changed nothing.
        #[napi(getter)]
        pub fn arrays_with_updated_chunks(&self) -> Vec<String> {
            self.0.arrays_with_updated_chunks.clone()
        }

        /// The moves: in spec version 3, the net moves, one per moved root, sorted
        /// by `from`.
        #[napi(getter, ts_return_type = "Array<MovedNode>")]
        pub fn moved_nodes(&self) -> Vec<JsMovedNode> {
            self.0.moved_nodes.clone()
        }

        /// The changed chunk coordinates of the array at `path`, read as iterated
        /// with `for await`; none for an array not in `arraysWithUpdatedChunks`.
        #[napi]
        pub fn updated_chunks_of(&self, path: String) -> napi::Result<JsUpdatedChunks> {
            let coords = self.0.chunks_of(&path).map_err(napi::Error::from_reason)?;
            Ok(JsUpdatedChunks::new(coords))
        }

        /// Every changed chunk coordinate, by array path. On spec version 3 this
        /// reads the chunk refs of every array in `arraysWithUpdatedChunks`.
        #[napi(ts_return_type = "Promise<Record<string, Array<Array<number>>>>")]
        pub async fn updated_chunks(&self) -> napi::Result<AllChunks> {
            self.0.all_chunks().await.cloned().map_err(napi::Error::from_reason)
        }
    }

    #[napi]
    impl AsyncGenerator for JsUpdatedChunks {
        type Yield = Vec<u32>;
        type Next = ();
        type Return = ();

        fn next(
            &mut self,
            _value: Option<Self::Next>,
        ) -> impl Future<Output = napi::Result<Option<Self::Yield>>> + Send + 'static
        {
            let coords = Arc::clone(&self.0);
            async move {
                JsUpdatedChunks::next_coords(coords)
                    .await
                    .map_err(napi::Error::from_reason)
            }
        }

        fn complete(
            &mut self,
            _value: Option<Self::Return>,
        ) -> impl Future<Output = napi::Result<Option<Self::Yield>>> + Send + 'static
        {
            let coords = Arc::clone(&self.0);
            async move {
                JsUpdatedChunks::finish(coords).await;
                Ok(None)
            }
        }
    }
}
