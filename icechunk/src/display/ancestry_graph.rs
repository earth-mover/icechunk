use std::collections::HashMap;

use icechunk_format::SnapshotId;
use icechunk_format::snapshot::SnapshotInfo;

/// A single node in the ancestry graph, combining snapshot info with display metadata.
#[derive(Debug, Clone)]
pub struct AncestryNode {
    pub info: SnapshotInfo,
    pub branches: Vec<String>,
    pub tags: Vec<String>,
    /// Column index for multi-branch graph rendering (0 = leftmost).
    pub column: usize,
}

/// Maximum number of nodes to display before truncating.
const MAX_DISPLAY_NODES: usize = 100;

/// A materialized view of repository commit history, suitable for rendering.
///
/// Built via [`Repository::ancestry_graph()`](crate::Repository) — either for a single
/// ref (linear history) or all branches (tree view).
///
/// Note: only commits reachable from branches are included. Anonymous/detached
/// snapshots (created via `session.commit("msg").anonymous()`) are not attached
/// to any branch and will not appear in the graph.
#[derive(Debug, Clone)]
pub struct AncestryGraph {
    /// Nodes in display order (newest first).
    pub nodes: Vec<AncestryNode>,
    /// Number of columns needed for rendering (1 for single-branch linear view).
    pub num_columns: usize,
    /// All branch names in the repo (sorted), used for consistent color assignment.
    pub all_branches: Vec<String>,
    /// Total number of snapshots before truncation (0 if not truncated).
    pub total_snapshots: usize,
    /// When true, render without colors (no ANSI codes in text, no fill colors in SVG).
    pub plain: bool,
}

/// Look up labels for a snapshot from a reverse map, returning an empty vec if absent.
fn lookup_labels(map: &HashMap<SnapshotId, Vec<String>>, id: &SnapshotId) -> Vec<String> {
    map.get(id).cloned().unwrap_or_default()
}

/// Compare branch names with "main" first, then alphabetically.
/// This determines both the trunk (column 0) and the color assignment order.
fn main_first_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    let a_is_main = a == "main";
    let b_is_main = b == "main";
    b_is_main.cmp(&a_is_main).then(a.cmp(b))
}

impl AncestryGraph {
    /// Build an ancestry graph from branch ancestry data.
    ///
    /// # Arguments
    ///
    /// - `branch_ancestries`: each entry is `(branch_name, snapshots)` where snapshots
    ///   are in ancestry order (newest first). Pass a single entry for linear
    ///   (single-branch) view. The entries are sorted internally so that "main" becomes
    ///   the trunk (column 0) — callers don't need to pre-sort.
    /// - `tag_map`: `snapshot_id` → tag names. Used to decorate nodes with tag labels
    ///   (e.g. "v1.0") so they appear in the rendered output.
    /// - `all_branches`: the full set of branch names in the repo (not just the ones
    ///   being displayed). Used to assign each branch a stable color index so that
    ///   e.g. "main" gets the same color whether viewing one branch or all branches.
    /// - `plain`: when true, render without colors (no ANSI codes, no SVG fill colors).
    pub fn new(
        mut branch_ancestries: Vec<(String, Vec<SnapshotInfo>)>,
        tag_map: &HashMap<SnapshotId, Vec<String>>,
        mut all_branches: Vec<String>,
        plain: bool,
    ) -> Self {
        // Sort so "main" is the trunk (column 0), then alphabetically.
        branch_ancestries.sort_by(|a, b| main_first_cmp(&a.0, &b.0));

        // Sort the full branch list too for consistent color indexing.
        all_branches.sort_by(|a, b| main_first_cmp(a, b));

        if branch_ancestries.is_empty() {
            return Self {
                nodes: Vec::new(),
                num_columns: 0,
                all_branches,
                total_snapshots: 0,
                plain,
            };
        }

        // Register all branch tip labels up front so they're available regardless
        // of which branch "claims" the snapshot during deduplication.
        let mut branch_labels: HashMap<SnapshotId, Vec<String>> = HashMap::new();
        for (name, snapshots) in &branch_ancestries {
            if let Some(tip) = snapshots.first() {
                branch_labels.entry(tip.id.clone()).or_default().push(name.clone());
            }
        }

        let mut seen: HashMap<SnapshotId, usize> = HashMap::new();
        let mut node_map: HashMap<SnapshotId, AncestryNode> = HashMap::new();
        let num_columns = branch_ancestries.len();

        for (col, (_name, snapshots)) in branch_ancestries.iter().enumerate() {
            for info in snapshots {
                if seen.contains_key(&info.id) {
                    break; // Hit a shared ancestor — stop walking this branch
                }
                seen.insert(info.id.clone(), col);
                node_map.insert(
                    info.id.clone(),
                    AncestryNode {
                        branches: lookup_labels(&branch_labels, &info.id),
                        tags: lookup_labels(tag_map, &info.id),
                        column: col,
                        info: info.clone(),
                    },
                );
            }
        }

        let mut nodes: Vec<AncestryNode> = node_map.into_values().collect();
        nodes.sort_by_key(|b| std::cmp::Reverse(b.info.flushed_at));

        let total_snapshots = nodes.len();
        if total_snapshots > MAX_DISPLAY_NODES {
            nodes.truncate(MAX_DISPLAY_NODES);
        }

        Self { nodes, num_columns, all_branches, total_snapshots, plain }
    }

    /// Get a stable color index for a branch name based on its position in the
    /// sorted list of all branches in the repo.
    fn color_index_for_branch(&self, name: &str) -> usize {
        self.all_branches.iter().position(|b| b == name).unwrap_or(0)
    }
}

// -- Shared layout pass ------------------------------------------------------
//
// The layout pass converts the graph into positioned elements that can be
// consumed by any renderer (ANSI text, SVG, etc.). This separation means the
// graph traversal logic (active columns, fork detection) is written once.

// Snapshots have a single parent, so the parent graph is a tree: each branch gets
// its own column, and fork points are where a side branch's oldest commit's parent
// lives in another column. Merge commits don't change that: a merge edge is not a
// parent, it is drawn as an extra non-parent edge in its own lane, right of the
// branch columns.

/// A positioned element in the graph layout, independent of rendering format.
#[derive(Debug, Clone)]
pub enum LayoutElement {
    /// A commit node at (row, column) — index into `AncestryGraph::nodes`.
    Node { row: usize, col: usize, node_idx: usize },
    /// A vertical line segment in a column, between two rows.
    Line { from_row: usize, to_row: usize, col: usize },
    /// A fork line: a side branch joining its fork point.
    Fork { from_row: usize, from_col: usize, to_row: usize, to_col: usize },
    /// A merge edge from a merge source's node (from) to the merge commit's node
    /// (to), routed through `lane`: lanes are extra columns right of the branch
    /// columns, shared by merge edges whose row ranges don't overlap.
    MergeEdge {
        from_row: usize,
        from_col: usize,
        to_row: usize,
        to_col: usize,
        lane: usize,
    },
}

/// Number of merge lanes a layout uses.
pub(super) fn merge_lanes(elements: &[LayoutElement]) -> usize {
    elements
        .iter()
        .filter_map(|e| match e {
            LayoutElement::MergeEdge { lane, .. } => Some(lane + 1),
            _ => None,
        })
        .max()
        .unwrap_or(0)
}

/// The `⇠ <source>` annotation of a merge commit.
pub(super) struct MergeMark<'a> {
    pub short_id: String,
    /// The source's column and branch name, when the source node is in the graph.
    pub source: Option<(usize, Option<&'a str>)>,
}

pub(super) fn short_id(id: &SnapshotId) -> String {
    id.to_string()[..8].to_string()
}

impl AncestryGraph {
    /// Get a stable color index for a column by looking up which branch owns it.
    pub fn column_colors(&self) -> Vec<usize> {
        (0..self.num_columns)
            .map(|col| {
                self.column_branch(col)
                    .map(|name| self.color_index_for_branch(name))
                    .unwrap_or(col)
            })
            .collect()
    }

    /// The branch owning a column: the first label of the column's newest node.
    fn column_branch(&self, col: usize) -> Option<&str> {
        self.nodes
            .iter()
            .find(|n| n.column == col)
            .and_then(|n| n.branches.first())
            .map(String::as_str)
    }

    fn rows_by_id(&self) -> HashMap<&SnapshotId, usize> {
        self.nodes.iter().enumerate().map(|(row, n)| (&n.info.id, row)).collect()
    }

    /// The merge annotation of each row, `None` for rows that are not merge commits.
    pub(super) fn merge_marks(&self) -> Vec<Option<MergeMark<'_>>> {
        let rows = self.rows_by_id();
        self.nodes
            .iter()
            .map(|node| {
                let source = node.info.merge_source.as_ref()?;
                Some(MergeMark {
                    short_id: short_id(source),
                    source: rows.get(source).map(|&row| {
                        let col = self.nodes[row].column;
                        (col, self.column_branch(col).filter(|name| !name.is_empty()))
                    }),
                })
            })
            .collect()
    }

    /// Compute the graph layout as a list of positioned elements.
    ///
    /// Each node gets a row (its index in `self.nodes`) and its column. Lines and
    /// fork connectors are emitted between rows. Both the ANSI and SVG renderers
    /// consume this same layout.
    pub fn layout(&self) -> Vec<LayoutElement> {
        let mut elements = Vec::new();
        let mut active: Vec<bool> = vec![false; self.num_columns];

        // Pre-compute fork targets: side-branch column → fork point snapshot id.
        let mut fork_targets: HashMap<usize, SnapshotId> = HashMap::new();
        for col in 1..self.num_columns {
            if let Some(pid) = self
                .nodes
                .iter()
                .rev()
                .find(|n| n.column == col)
                .and_then(|last| last.info.parent_id.as_ref())
            {
                fork_targets.insert(col, pid.clone());
            }
        }

        for (row, node) in self.nodes.iter().enumerate() {
            let col = node.column;
            active[col] = true;

            elements.push(LayoutElement::Node { row, col, node_idx: row });

            // Check for columns merging into this node (must happen even on last row).
            let mut merging: Vec<usize> = fork_targets
                .iter()
                .filter(|(c, id)| **id == node.info.id && active[**c])
                .map(|(c, _)| *c)
                .collect();
            merging.sort();

            if !merging.is_empty() {
                // Side branches merge into this node. Emit fork lines on the
                // connector row above this node (row - 1), so the ╯ appears
                // between the previous node and this fork point.
                let fork_row = row.saturating_sub(1);
                for &mc in &merging {
                    elements.push(LayoutElement::Fork {
                        from_row: fork_row,
                        from_col: mc,
                        to_row: row,
                        to_col: col,
                    });
                    active[mc] = false;
                }
            }

            if row >= self.nodes.len() - 1 {
                continue;
            }

            let next_row = row + 1;
            let has_more = self.nodes[next_row..].iter().any(|n| n.column == col);

            // Deactivate trunk column if no more of its nodes remain.
            // Side branch columns stay active until they merge (at the fork point).
            if !has_more && !fork_targets.contains_key(&col) {
                active[col] = false;
            }

            // Emit pipe lines for all active columns.
            for (c, is_active) in active.iter().enumerate() {
                if *is_active {
                    elements.push(LayoutElement::Line {
                        from_row: row,
                        to_row: next_row,
                        col: c,
                    });
                }
            }
        }

        let rows = self.rows_by_id();
        let mut edges: Vec<(usize, usize)> = self
            .nodes
            .iter()
            .enumerate()
            .filter_map(|(to_row, node)| {
                let from_row = *rows.get(node.info.merge_source.as_ref()?)?;
                Some((from_row, to_row))
            })
            .collect();
        edges.sort_by_key(|&(from_row, to_row)| from_row.min(to_row));
        // Greedy interval colouring, by top row: the last row each lane is busy.
        let mut lane_ends: Vec<usize> = Vec::new();
        for (from_row, to_row) in edges {
            let (top, bottom) = (from_row.min(to_row), from_row.max(to_row));
            let lane = match lane_ends.iter().position(|&end| end < top) {
                Some(lane) => {
                    lane_ends[lane] = bottom;
                    lane
                }
                None => {
                    lane_ends.push(bottom);
                    lane_ends.len() - 1
                }
            };
            elements.push(LayoutElement::MergeEdge {
                from_row,
                from_col: self.nodes[from_row].column,
                to_row,
                to_col: self.nodes[to_row].column,
                lane,
            });
        }

        elements
    }
}

// -- Color palette -----------------------------------------------------------

struct BranchColor {
    ansi: &'static str,
    hex: &'static str,
}

/// Branch color palette. Index 0 (lime green) is reserved for the main branch.
/// All colors are chosen to be visible on both light and dark backgrounds.
const BRANCH_PALETTE: &[BranchColor] = &[
    BranchColor { ansi: "\x1b[38;2;183;228;0m", hex: "#B7E400" }, // lime green (main)
    BranchColor { ansi: "\x1b[38;2;166;83;255m", hex: "#A653FF" }, // violet
    BranchColor { ansi: "\x1b[38;2;255;101;84m", hex: "#FF6554" }, // red
    BranchColor { ansi: "\x1b[38;2;255;158;13m", hex: "#FF9E0D" }, // orange
    BranchColor { ansi: "\x1b[38;2;248;129;209m", hex: "#F881D1" }, // pink
];

/// Dedicated tag color (blue), separate from the branch palette.
pub const TAG_COLOR_ANSI: &str = "\x1b[38;2;94;196;247m";
pub const TAG_COLOR_HEX: &str = "#5EC4F7";

pub fn palette_ansi(idx: usize) -> &'static str {
    BRANCH_PALETTE[idx % BRANCH_PALETTE.len()].ansi
}

pub fn palette_hex(idx: usize) -> &'static str {
    BRANCH_PALETTE[idx % BRANCH_PALETTE.len()].hex
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration, Utc};
    use std::collections::BTreeMap;

    /// Create a snapshot with a distinct timestamp based on `id_byte`
    /// (higher `id_byte` = newer, so sorting by timestamp desc gives
    /// highest `id_byte` first).
    fn make_snapshot(id_byte: u8, parent_id_byte: Option<u8>) -> SnapshotInfo {
        let mut id_bytes = [0u8; 12];
        id_bytes[0] = id_byte;
        let parent_id = parent_id_byte.map(|b| {
            let mut p = [0u8; 12];
            p[0] = b;
            SnapshotId::new(p)
        });
        let base = Utc::now() - Duration::hours(100);
        SnapshotInfo {
            id: SnapshotId::new(id_bytes),
            parent_id,
            flushed_at: base + Duration::minutes(id_byte as i64),
            message: format!("Commit {id_byte}"),
            metadata: BTreeMap::new(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: None,
        }
    }

    #[test]
    fn test_empty() {
        let graph = AncestryGraph::new(vec![], &HashMap::new(), vec![], false);
        assert_eq!(graph.nodes.len(), 0);
        assert_eq!(graph.num_columns, 0);
    }

    #[test]
    fn test_single_branch_with_labels() {
        let s1 = make_snapshot(1, None);
        let s2 = make_snapshot(2, Some(1));
        let s3 = make_snapshot(3, Some(2));

        let mut tag_map = HashMap::new();
        tag_map.insert(s1.id.clone(), vec!["v1.0".to_string()]);

        let graph = AncestryGraph::new(
            vec![("main".to_string(), vec![s3.clone(), s2.clone(), s1.clone()])],
            &tag_map,
            vec!["main".to_string()],
            false,
        );

        assert_eq!(graph.nodes.len(), 3);
        assert_eq!(graph.num_columns, 1);
        assert_eq!(graph.nodes[0].branches, vec!["main"]);
        assert!(graph.nodes[1].branches.is_empty());
        assert_eq!(graph.nodes[2].tags, vec!["v1.0"]);
        // All in column 0
        assert!(graph.nodes.iter().all(|n| n.column == 0));
    }

    #[test]
    fn test_from_tree_deduplicates() {
        // main: s3 -> s2 -> s1
        // feat:  s4 -> s2 -> s1  (s2 is the fork point)
        let s1 = make_snapshot(1, None);
        let s2 = make_snapshot(2, Some(1));
        let s3 = make_snapshot(3, Some(2));
        let s4 = make_snapshot(4, Some(2));

        let branch_ancestries = vec![
            ("main".to_string(), vec![s3.clone(), s2.clone(), s1.clone()]),
            ("feat".to_string(), vec![s4.clone(), s2.clone(), s1.clone()]),
        ];

        let all = vec!["feat".to_string(), "main".to_string()];
        let graph = AncestryGraph::new(branch_ancestries, &HashMap::new(), all, false);

        // s1, s2, s3 from main + s4 from feat = 4 unique nodes
        assert_eq!(graph.nodes.len(), 4);
        assert_eq!(graph.num_columns, 2);

        // s3 should be in column 0 (main), s4 in column 1 (feat)
        let s3_node = graph.nodes.iter().find(|n| n.info.id == s3.id);
        let s4_node = graph.nodes.iter().find(|n| n.info.id == s4.id);
        assert!(s3_node.is_some());
        assert!(s4_node.is_some());
        assert_eq!(s3_node.map(|n| n.column), Some(0));
        assert_eq!(s4_node.map(|n| n.column), Some(1));
    }

    #[test]
    fn test_minimal_fork_display() {
        // Simplest possible fork:
        //   main: s1 -> s2 (tip)
        //   feat: s1 -> s3 (tip)
        //
        // Expected output (stripped of ANSI):
        //     * (feat) Commit 3
        //    /
        //   * (main) Commit 2
        //   |
        //   * Commit 1
        //
        // Key: no trunk | above the trunk's first * node.
        let s1 = make_snapshot(1, None);
        let s2 = make_snapshot(2, Some(1));
        let s3 = make_snapshot(3, Some(1));

        let branch_ancestries = vec![
            ("main".to_string(), vec![s2.clone(), s1.clone()]),
            ("feat".to_string(), vec![s3.clone(), s1.clone()]),
        ];

        let all = vec!["feat".to_string(), "main".to_string()];
        let graph = AncestryGraph::new(branch_ancestries, &HashMap::new(), all, true);
        let output = graph.to_string();
        let lines: Vec<&str> = output.lines().collect();

        eprintln!("=== minimal fork display ===");
        for line in &lines {
            eprintln!("  {line:?}");
        }

        // First line: feat tip — should NOT have a | for trunk before it
        assert!(lines[0].contains("feat"), "first line should have feat label");
        assert!(lines[0].contains("Commit 3"), "first line should be s3");
        assert!(
            !lines[0].starts_with('│'),
            "trunk | should not appear above trunk's first node: {:?}",
            lines[0]
        );

        // There should be a / fork connector
        let has_fork = lines.iter().any(|l| l.contains('╯'));
        assert!(has_fork, "should have a ╯ fork connector: {output}");

        // main tip should appear
        assert!(
            lines.iter().any(|l| l.contains("main") && l.contains("Commit 2")),
            "should have main Commit 2: {output}"
        );
    }

    #[test]
    fn test_from_tree_three_branches_trunk_priority() {
        // Reproduces the demo scenario:
        //   main:       s1 -> s2 -> s3 (tip)
        //   experiment: s1 -> s2 -> s4 -> s5 (tip, forks from s2)
        //   hotfix:     s1 -> s2 -> s3 -> s6 (tip, forks from s3)
        //
        // "main" should be trunk (column 0) — its commits + shared ancestors
        // stay in column 0 even though other branches share them.
        let s1 = make_snapshot(1, None); // repo init
        let s2 = make_snapshot(2, Some(1)); // shared ancestor
        let s3 = make_snapshot(3, Some(2)); // main tip
        let s4 = make_snapshot(4, Some(2)); // experiment commit
        let s5 = make_snapshot(5, Some(4)); // experiment tip
        let s6 = make_snapshot(6, Some(3)); // hotfix tip

        // main is listed FIRST (trunk), then others
        let branch_ancestries = vec![
            ("main".to_string(), vec![s3.clone(), s2.clone(), s1.clone()]),
            (
                "experiment".to_string(),
                vec![s5.clone(), s4.clone(), s2.clone(), s1.clone()],
            ),
            ("hotfix".to_string(), vec![s6.clone(), s3.clone(), s2.clone(), s1.clone()]),
        ];

        let mut tag_map = HashMap::new();
        tag_map.insert(s2.id.clone(), vec!["v1.0".to_string()]);

        let all =
            vec!["experiment".to_string(), "hotfix".to_string(), "main".to_string()];
        let graph = AncestryGraph::new(branch_ancestries, &tag_map, all, false);

        // 6 unique snapshots
        assert_eq!(graph.nodes.len(), 6);

        // Shared ancestors (s1, s2, s3) must be in column 0 (trunk)
        let find = |id: &SnapshotId| graph.nodes.iter().find(|n| &n.info.id == id);

        let s1_node = find(&s1.id).expect("s1 missing");
        let s2_node = find(&s2.id).expect("s2 missing");
        let s3_node = find(&s3.id).expect("s3 missing");
        let s4_node = find(&s4.id).expect("s4 missing");
        let s5_node = find(&s5.id).expect("s5 missing");
        let s6_node = find(&s6.id).expect("s6 missing");

        assert_eq!(s1_node.column, 0, "s1 (shared root) should be trunk");
        assert_eq!(s2_node.column, 0, "s2 (shared ancestor) should be trunk");
        assert_eq!(s3_node.column, 0, "s3 (main tip) should be trunk");
        assert_eq!(s5_node.column, 1, "s5 (experiment tip) should be side branch");
        assert_eq!(s4_node.column, 1, "s4 (experiment commit) should be side branch");
        assert_eq!(s6_node.column, 2, "s6 (hotfix tip) should be side branch");

        // Branch labels should be on the right nodes
        assert!(s3_node.branches.contains(&"main".to_string()));
        assert!(s5_node.branches.contains(&"experiment".to_string()));
        assert!(s6_node.branches.contains(&"hotfix".to_string()));

        // Tag should be on s2
        assert!(s2_node.tags.contains(&"v1.0".to_string()));

        // Display output should mention all branches and be connected
        let output = graph.to_string();
        assert!(output.contains("main"), "output should mention main");
        assert!(output.contains("experiment"), "output should mention experiment");
        assert!(output.contains("hotfix"), "output should mention hotfix");
        assert!(output.contains("v1.0"), "output should mention v1.0 tag");

        // Trunk nodes should appear with * in column 0
        // Side branch nodes should appear with * in their column
        // There should be fork connector lines (/ characters)
        assert!(
            output.contains('╯'),
            "tree output should contain fork connectors: {output}"
        );
    }

    #[test]
    fn test_svg_output_structure() {
        let s1 = make_snapshot(1, None);
        let s2 = make_snapshot(2, Some(1));
        let s3 = make_snapshot(3, Some(1));

        let branch_ancestries = vec![
            ("main".to_string(), vec![s2.clone(), s1.clone()]),
            ("feat".to_string(), vec![s3.clone(), s1.clone()]),
        ];

        let all = vec!["feat".to_string(), "main".to_string()];
        let graph = AncestryGraph::new(branch_ancestries, &HashMap::new(), all, false);
        let svg = graph.to_svg();

        // Should be valid raw SVG
        assert!(svg.contains("<svg"), "should contain SVG element");
        assert!(svg.contains("</svg>"), "should close SVG element");

        // Should have circles for nodes
        assert!(svg.contains("<circle"), "should have circle elements for nodes");

        // Should have lines for connections
        assert!(
            svg.contains("<line") || svg.contains("<path"),
            "should have line or path elements for connections"
        );

        // Should contain branch labels and commit messages
        assert!(svg.contains("main"), "should mention main branch");
        assert!(svg.contains("feat"), "should mention feat branch");
        assert!(svg.contains("Commit 1"), "should contain commit message");
        assert!(svg.contains("Commit 2"), "should contain commit message");

        // Colors should come from the hex palette
        assert!(
            svg.contains("#B7E400") || svg.contains("#A653FF"),
            "should use hex colors from palette"
        );
    }

    #[test]
    fn test_truncation() {
        // Build a chain longer than MAX_DISPLAY_NODES
        let count = MAX_DISPLAY_NODES + 50;
        let snapshots: Vec<SnapshotInfo> = (0..count as u8)
            .map(|i| {
                let parent = if i == 0 { None } else { Some(i - 1) };
                make_snapshot(i, parent)
            })
            .collect();

        // Reverse so newest first (highest id_byte = newest timestamp)
        let reversed: Vec<SnapshotInfo> = snapshots.into_iter().rev().collect();

        let graph = AncestryGraph::new(
            vec![("main".to_string(), reversed)],
            &HashMap::new(),
            vec!["main".to_string()],
            false,
        );

        assert_eq!(graph.nodes.len(), MAX_DISPLAY_NODES);
        assert_eq!(graph.total_snapshots, count);

        let output = graph.to_string();
        assert!(
            output.contains("showing 100 of 150 snapshots"),
            "should show truncation message: {output}"
        );
    }

    #[test]
    fn test_multiple_branches_from_same_commit() {
        // Two side branches fork from the same trunk commit (s1):
        //   main:      s1 -> s2 (tip)
        //   feature-a: s1 -> s3 (tip, forks from s1)
        //   feature-b: s1 -> s4 (tip, forks from s1)
        //
        // Expected output:
        //     ●     (feature-b) Commit 4
        //     │
        //   ● │     (feature-a) Commit 3
        //   │ │
        //   ● │     (main) Commit 2
        //   │ │
        //   ● ╯ ╯   Commit 1
        //
        // Key: both ╯ connectors appear on the fork point node's row,
        // with │ lines running from each tip down to that row.
        // feature-b must NOT look like it branched from feature-a.
        let s1 = make_snapshot(1, None);
        let s2 = make_snapshot(2, Some(1)); // main tip
        let s3 = make_snapshot(3, Some(1)); // feature-a tip
        let s4 = make_snapshot(4, Some(1)); // feature-b tip

        let branch_ancestries = vec![
            ("main".to_string(), vec![s2.clone(), s1.clone()]),
            ("feature-a".to_string(), vec![s3.clone(), s1.clone()]),
            ("feature-b".to_string(), vec![s4.clone(), s1.clone()]),
        ];

        let all =
            vec!["feature-a".to_string(), "feature-b".to_string(), "main".to_string()];
        let graph = AncestryGraph::new(branch_ancestries, &HashMap::new(), all, true);
        let output = graph.to_string();
        let lines: Vec<&str> = output.lines().collect();

        eprintln!("=== multiple branches from same commit ===");
        for line in &lines {
            eprintln!("  {line:?}");
        }

        // Both side branch nodes should be present
        assert!(output.contains("feature-a"), "should mention feature-a");
        assert!(output.contains("feature-b"), "should mention feature-b");

        // The fork connectors (╯) should appear on the fork point node's row.
        let fork_point_line =
            lines.iter().find(|l| l.contains("Commit 1")).expect("should have Commit 1");

        let fork_count = fork_point_line.matches('╯').count();
        assert_eq!(
            fork_count, 2,
            "both branches should have ╯ on the fork point row: {fork_point_line:?}"
        );

        // No trunk │ should appear above the trunk's first ● node.
        let main_row =
            lines.iter().position(|l| l.contains("main")).expect("should have main");
        for line in &lines[..main_row] {
            assert!(
                !line.starts_with('│'),
                "no trunk │ should appear above trunk's first node: {line:?}"
            );
        }
    }

    #[test]
    fn test_horizontal_fill_between_node_and_fork() {
        // When a fork connector (╯) is separated from the ● by empty columns,
        // those columns should be filled with ─ to show the connection.
        //
        // Setup: main has 3 commits, branch-a forks from s2 (col 1), branch-b
        // forks from s3 (col 2). When branch-a merges at s2, col 1 is empty.
        // Then at s3's row: ● is col 0, col 1 is blank, ╯ is col 2 — the
        // blank col 1 should be filled with ─.
        //
        //   main:     s1 -> s2 -> s3 -> s4 (tip)
        //   branch-a: s2 -> s5 (tip, forks from s2, col 1)
        //   branch-b: s3 -> s6 (tip, forks from s3, col 2)
        //
        // At s3: ● col0, ╯ col1 (branch-a merges here)
        // At s2 earlier: ● col0, but branch-b already merged — col2 now blank
        // Actually we want the opposite: ● at col0, blank col1, ╯ at col2.
        //
        // Better setup: main + a branch at col 2 with nothing at col 1:
        //   main:     s1 -> s2 -> s3 (tip)
        //   branch-a: s1 -> s4 (tip, col 1)
        //   branch-b: s2 -> s5 -> s6 (tip, col 2, forks from s2)
        //
        // At s2's row: ● col0, col1 has ╯ (branch-a merges to s1 below),
        //   col2 has... actually this gets complicated.
        //
        // Simplest case: main + one branch at col 2, col 1 deactivated.
        //   main:     s1 -> s2 -> s3 -> s4 (tip)
        //   alpha:    s1 -> s5 (tip, col 1) — merges at s1
        //   beta:     s3 -> s6 (tip, col 2) — merges at s3
        //
        // When beta merges at s3: ● is col0, col1 is inactive, ╯ is col2.
        // Col 1 should be ─.
        let s1 = make_snapshot(1, None);
        let s2 = make_snapshot(2, Some(1));
        let s3 = make_snapshot(3, Some(2));
        let s4 = make_snapshot(4, Some(3)); // main tip
        let s5 = make_snapshot(5, Some(4)); // alpha tip (forks from s4 = main tip)
        let s6 = make_snapshot(6, Some(2)); // beta tip (forks from s2)

        let branch_ancestries = vec![
            ("main".to_string(), vec![s4.clone(), s3.clone(), s2.clone(), s1.clone()]),
            ("alpha".to_string(), vec![s5.clone(), s4.clone()]),
            ("beta".to_string(), vec![s6.clone(), s2.clone()]),
        ];

        let all = vec!["alpha".to_string(), "beta".to_string(), "main".to_string()];
        let graph = AncestryGraph::new(branch_ancestries, &HashMap::new(), all, true);
        let output = graph.to_string();
        let lines: Vec<&str> = output.lines().collect();

        eprintln!("=== horizontal fill test ===");
        for line in &lines {
            eprintln!("  {line:?}");
        }

        // Find the row where beta merges (s2, "Commit 2"). At this row,
        // ● is col 0, col 1 is inactive (alpha already merged above), ╯ is col 2.
        // Col 1 should be filled with ─.
        let merge_line =
            lines.iter().find(|l| l.contains("Commit 2")).expect("should have Commit 2");
        assert!(
            merge_line.contains('─'),
            "blank columns between ● and ╯ should be filled with ─: {merge_line:?}"
        );
        // The horizontal connection should be continuous with no spaces
        assert!(
            !merge_line.contains("● ─") && !merge_line.contains("─ ╯"),
            "horizontal line should be continuous (no spaces between ─): {merge_line:?}"
        );
    }

    fn make_merge(id_byte: u8, parent_id_byte: u8, source_id_byte: u8) -> SnapshotInfo {
        let mut source = [0u8; 12];
        source[0] = source_id_byte;
        SnapshotInfo {
            merge_source: Some(SnapshotId::new(source)),
            ..make_snapshot(id_byte, Some(parent_id_byte))
        }
    }

    fn merge_edges(graph: &AncestryGraph) -> Vec<(usize, usize, usize, usize, usize)> {
        graph
            .layout()
            .into_iter()
            .filter_map(|e| match e {
                LayoutElement::MergeEdge { from_row, from_col, to_row, to_col, lane } => {
                    Some((from_row, from_col, to_row, to_col, lane))
                }
                _ => None,
            })
            .collect()
    }

    fn line_with<'a>(output: &'a str, needle: &str) -> &'a str {
        output.lines().find(|l| l.contains(needle)).expect("line missing")
    }

    #[test]
    fn test_merge_edge() {
        //   dev:  s1 -> s2 -> s4 -> s6 (tip)
        //   main: s1 -> s3 -> s5 (tip, merges s4)
        let s1 = make_snapshot(1, None);
        let s2 = make_snapshot(2, Some(1));
        let s3 = make_snapshot(3, Some(1));
        let s4 = make_snapshot(4, Some(2));
        let s5 = make_merge(5, 3, 4);
        let s6 = make_snapshot(6, Some(4));

        let branch_ancestries = vec![
            ("main".to_string(), vec![s5.clone(), s3.clone(), s1.clone()]),
            ("dev".to_string(), vec![s6.clone(), s4.clone(), s2.clone(), s1.clone()]),
        ];
        let all = vec!["dev".to_string(), "main".to_string()];
        let graph = AncestryGraph::new(branch_ancestries, &HashMap::new(), all, true);

        // Rows: s6, s5, s4, s3, s2, s1. Columns: main 0, dev 1.
        assert_eq!(merge_edges(&graph), vec![(2, 1, 1, 0, 0)]);

        let output = graph.to_string();
        let prefixes: Vec<String> =
            output.lines().map(|l| l.chars().take(6).collect()).collect();
        assert_eq!(
            prefixes,
            vec![
                "  ●   ",
                "  │   ",
                "●┄│┄╮ ",
                "│ │ ┆ ",
                "│ ●┄╯ ",
                "│ │   ",
                "● │   ",
                "│ │   ",
                "│ ●   ",
                "│ │   ",
                "●─╯   ",
            ],
            "{output}"
        );
        let merge_line = line_with(&output, "Commit 5");
        assert!(
            merge_line.ends_with(&format!("⇠ {} (dev)", short_id(&s4.id))),
            "merge commit should be annotated: {output}"
        );
        assert_eq!(output.matches('⇠').count(), 1);

        let svg = graph.to_svg();
        assert_eq!(svg.matches("stroke-dasharray").count(), 1);
        assert!(svg.contains(&format!("⇠ {} (dev)", short_id(&s4.id))), "{svg}");
    }

    #[test]
    fn test_two_merges_from_same_source_branch() {
        //   dev:  s1 -> s2 -> s4 -> s6 (tip)
        //   main: s1 -> s3 -> s5 (merges s4) -> s7 (tip, merges s6)
        let s1 = make_snapshot(1, None);
        let s2 = make_snapshot(2, Some(1));
        let s3 = make_snapshot(3, Some(1));
        let s4 = make_snapshot(4, Some(2));
        let s5 = make_merge(5, 3, 4);
        let s6 = make_snapshot(6, Some(4));
        let s7 = make_merge(7, 5, 6);

        let branch_ancestries = vec![
            ("main".to_string(), vec![s7.clone(), s5.clone(), s3.clone(), s1.clone()]),
            ("dev".to_string(), vec![s6.clone(), s4.clone(), s2.clone(), s1.clone()]),
        ];
        let all = vec!["dev".to_string(), "main".to_string()];
        let graph = AncestryGraph::new(branch_ancestries, &HashMap::new(), all, true);

        // Rows: s7, s6, s5, s4, s3, s2, s1.
        let mut edges = merge_edges(&graph);
        edges.sort();
        // Sequential edges share lane 0.
        assert_eq!(edges, vec![(1, 1, 0, 0, 0), (3, 1, 2, 0, 0)]);

        let output = graph.to_string();
        assert!(
            line_with(&output, "Commit 7")
                .ends_with(&format!("⇠ {} (dev)", short_id(&s6.id)))
        );
        assert!(
            line_with(&output, "Commit 5")
                .ends_with(&format!("⇠ {} (dev)", short_id(&s4.id)))
        );
        assert_eq!(graph.to_svg().matches("stroke-dasharray").count(), 2);
    }

    #[test]
    fn test_overlapping_merge_edges_get_separate_lanes() {
        //   dev:  s1 -> s2 (tip)
        //   feat: s1 -> s3 (tip)
        //   main: s1 -> s4 (merges s2) -> s5 (tip, merges s3)
        let s1 = make_snapshot(1, None);
        let s2 = make_snapshot(2, Some(1));
        let s3 = make_snapshot(3, Some(1));
        let s4 = make_merge(4, 1, 2);
        let s5 = make_merge(5, 4, 3);

        let branch_ancestries = vec![
            ("main".to_string(), vec![s5.clone(), s4.clone(), s1.clone()]),
            ("dev".to_string(), vec![s2.clone(), s1.clone()]),
            ("feat".to_string(), vec![s3.clone(), s1.clone()]),
        ];
        let all = vec!["dev".to_string(), "feat".to_string(), "main".to_string()];
        let graph = AncestryGraph::new(branch_ancestries, &HashMap::new(), all, true);

        // Rows: s5, s4, s3, s2, s1. Columns: main 0, dev 1, feat 2.
        // Edge rows 0..=2 and 1..=3 overlap.
        let mut edges = merge_edges(&graph);
        edges.sort();
        assert_eq!(edges, vec![(2, 2, 0, 0, 0), (3, 1, 1, 0, 1)]);

        let output = graph.to_string();
        let prefixes: Vec<String> =
            output.lines().map(|l| l.chars().take(10).collect()).collect();
        assert_eq!(
            prefixes,
            vec![
                "●┄┄┄┄┄╮   ",
                "│     ┆   ",
                "●┄┄┄┄┄┆┄╮ ",
                "│     ┆ ┆ ",
                "│   ●┄╯ ┆ ",
                "│   │   ┆ ",
                "│ ●┄│┄┄┄╯ ",
                "│ │ │     ",
                "●─╯─╯     ",
            ],
            "{output}"
        );
    }

    #[test]
    fn test_merge_source_not_in_graph() {
        // Single-branch view of main; the source s4 lives on another branch.
        let s1 = make_snapshot(1, None);
        let s3 = make_snapshot(3, Some(1));
        let s4 = make_snapshot(4, Some(2));
        let s5 = make_merge(5, 3, 4);

        let graph = AncestryGraph::new(
            vec![("main".to_string(), vec![s5.clone(), s3.clone(), s1.clone()])],
            &HashMap::new(),
            vec!["dev".to_string(), "main".to_string()],
            true,
        );

        assert!(merge_edges(&graph).is_empty());

        let output = graph.to_string();
        assert!(
            line_with(&output, "Commit 5").ends_with(&format!("⇠ {}", short_id(&s4.id))),
            "annotation without branch name: {output}"
        );

        let svg = graph.to_svg();
        assert!(!svg.contains("stroke-dasharray"));
        assert!(svg.contains(&format!("⇠ {}", short_id(&s4.id))));
        assert!(!svg.contains(&format!("⇠ {} (", short_id(&s4.id))));
    }

    #[test]
    fn test_merge_annotation_colored_like_source_column() {
        let s1 = make_snapshot(1, None);
        let s2 = make_snapshot(2, Some(1));
        let s3 = make_merge(3, 1, 2);

        let branch_ancestries = vec![
            ("main".to_string(), vec![s3.clone(), s1.clone()]),
            ("dev".to_string(), vec![s2.clone(), s1.clone()]),
        ];
        let all = vec!["dev".to_string(), "main".to_string()];
        let graph = AncestryGraph::new(branch_ancestries, &HashMap::new(), all, false);
        let dev_color = palette_ansi(graph.column_colors()[1]);

        let output = graph.to_string();
        assert!(
            line_with(&output, "Commit 3")
                .contains(&format!("{dev_color}⇠ {} (dev)", short_id(&s2.id))),
            "{output:?}"
        );
    }
}
