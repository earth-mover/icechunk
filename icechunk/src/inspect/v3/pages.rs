//! The pages of the trees of snapshots and of the repo info.

use serde::Serialize;

use super::{
    ChildInspect, KeyStyle, LeafInspect, Listing, ObjectInspect, Stored, children,
    leaf_inspect, require_v3,
};
use crate::{
    asset_manager::AssetManager,
    format::{
        format_constants::FileTypeBin,
        v3::page::{ObjectKind, Page, PageId},
    },
    ic3::{V3ResultExt as _, malformed, pages::PageDir},
    inspect::to_json,
    repository::RepositoryResult,
};

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PageContent {
    Leaf(LeafInspect),
    Internal { level: u8, children: Listing<ChildInspect> },
}

#[derive(Debug, Serialize)]
pub(crate) struct PageInspect {
    page_id: String,
    tree: &'static str,
    #[serde(flatten)]
    object: ObjectInspect,
    #[serde(flatten)]
    content: PageContent,
}

fn leaf_kind(dir: PageDir) -> ObjectKind {
    match dir {
        PageDir::Nodes => ObjectKind::NodeLeaf,
        PageDir::ChunkRefs => ObjectKind::ChunkRefsLeaf,
        PageDir::IndexBase => ObjectKind::BTreeLeaf,
        PageDir::IndexDelta => ObjectKind::BTreeDeltaLeaf,
        PageDir::CatalogSnapshots | PageDir::CatalogOps => ObjectKind::RecordLeaf,
    }
}

pub(crate) async fn inspect_page(
    am: &AssetManager,
    dir: PageDir,
    id: &PageId,
    style: KeyStyle,
    full: bool,
) -> RepositoryResult<PageInspect> {
    require_v3(am, "inspecting pages")?;
    let stored = Stored::read(am, dir.path(id)).await?;
    let leaf = leaf_kind(dir);
    let kind = match stored.file_type {
        t if t == leaf.file_type() => leaf,
        FileTypeBin::V3Internal => ObjectKind::Internal,
        t => {
            return Err(malformed(format!(
                "{} holds a {t:?} object, not a page of {}",
                stored.path,
                dir.prefix()
            )));
        }
    };
    let page = Page::decode(kind, stored.payload(am, kind)?).or_repo()?;
    let content = if kind == ObjectKind::Internal {
        let refs = (0..page.len())
            .map(|i| page.child(i).or_repo())
            .collect::<RepositoryResult<Vec<_>>>()?;
        PageContent::Internal {
            level: page.level(),
            children: children(&refs, style, full)?,
        }
    } else {
        PageContent::Leaf(leaf_inspect(style, &page.entries().or_repo()?, full)?)
    };
    Ok(PageInspect {
        page_id: id.to_string(),
        tree: dir.prefix(),
        object: stored.object(),
        content,
    })
}

async fn page_json(
    am: &AssetManager,
    dir: PageDir,
    id: &PageId,
    style: KeyStyle,
    full: bool,
    pretty: bool,
) -> RepositoryResult<String> {
    to_json(&inspect_page(am, dir, id, style, full).await?, pretty)
}

pub async fn node_page_json(
    am: &AssetManager,
    id: &PageId,
    full: bool,
    pretty: bool,
) -> RepositoryResult<String> {
    page_json(am, PageDir::Nodes, id, KeyStyle::Node, full, pretty).await
}

pub async fn chunk_refs_page_json(
    am: &AssetManager,
    id: &PageId,
    full: bool,
    pretty: bool,
) -> RepositoryResult<String> {
    page_json(am, PageDir::ChunkRefs, id, KeyStyle::ChunkRefs, full, pretty).await
}

pub async fn catalog_snapshots_page_json(
    am: &AssetManager,
    id: &PageId,
    full: bool,
    pretty: bool,
) -> RepositoryResult<String> {
    page_json(am, PageDir::CatalogSnapshots, id, KeyStyle::Snapshot, full, pretty).await
}

pub async fn catalog_ops_page_json(
    am: &AssetManager,
    id: &PageId,
    full: bool,
    pretty: bool,
) -> RepositoryResult<String> {
    page_json(am, PageDir::CatalogOps, id, KeyStyle::Op, full, pretty).await
}
