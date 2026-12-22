//! Index base and delta pages.

use super::{KeyStyle, pages::inspect_page, require_v3};
use crate::{
    asset_manager::AssetManager,
    format::{
        SnapshotId,
        v3::{page::PageId, values::ValueType},
    },
    ic3::{
        InvalidInput,
        index::def::{IndexDefinition, IndexKind},
        pages::PageDir,
    },
    inspect::to_json,
    repository::{RepositoryErrorKind, RepositoryResult, session_to_repository_error},
};
use icechunk_types::ICResultExt as _;

/// The value type of index `name` of snapshot `id`, to decode keys with.
async fn value_type(
    am: &AssetManager,
    id: &SnapshotId,
    name: &str,
) -> RepositoryResult<ValueType> {
    let snap = am.fetch_snapshot_v3(id).await?;
    let (_, def) = snap
        .index_by_name(name)
        .ok_or_else(|| {
            RepositoryErrorKind::InvalidInput(InvalidInput::IndexOperation(format!(
                "snapshot {id} has no index {name}"
            )))
        })
        .capture()?;
    let IndexKind::BTree(b) =
        IndexDefinition::from_data(def).map_err(session_to_repository_error)?.kind;
    Ok(b.value_type)
}

async fn style(
    am: &AssetManager,
    context: Option<(SnapshotId, String)>,
) -> RepositoryResult<KeyStyle> {
    require_v3(am, "inspecting pages")?;
    Ok(KeyStyle::Index(match context {
        Some((id, name)) => Some(value_type(am, &id, &name).await?),
        None => None,
    }))
}

pub async fn index_page_json(
    am: &AssetManager,
    id: &PageId,
    context: Option<(SnapshotId, String)>,
    full: bool,
    pretty: bool,
) -> RepositoryResult<String> {
    let style = style(am, context).await?;
    to_json(&inspect_page(am, PageDir::IndexBase, id, style, full).await?, pretty)
}

pub async fn index_delta_page_json(
    am: &AssetManager,
    id: &PageId,
    context: Option<(SnapshotId, String)>,
    full: bool,
    pretty: bool,
) -> RepositoryResult<String> {
    let style = style(am, context).await?;
    to_json(&inspect_page(am, PageDir::IndexDelta, id, style, full).await?, pretty)
}
