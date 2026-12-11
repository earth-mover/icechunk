//! SVG rendering for [`AncestryGraph`], used by `_repr_html_()` in Jupyter notebooks.

use std::collections::HashMap;
use std::fmt::Write as _;

use super::ancestry_graph::{
    AncestryGraph, AncestryNode, LayoutElement, MergeMark, TAG_COLOR_HEX, merge_lanes,
    palette_hex, short_id,
};

// Layout constants (pixels)
const COL_SPACING: f64 = 20.0;
const ROW_HEIGHT: f64 = 28.0;
const NODE_RADIUS: f64 = 5.0;
const TEXT_X_OFFSET: f64 = 14.0;
const PADDING_LEFT: f64 = 15.0;
const PADDING_TOP: f64 = 10.0;
const LINE_WIDTH: f64 = 2.0;
const FONT_SIZE: f64 = 13.0;
const MERGE_DASH: &str = "4 3";
const MERGE_CORNER_RADIUS: f64 = 6.0;

fn col_x(col: usize) -> f64 {
    PADDING_LEFT + col as f64 * COL_SPACING
}

fn row_y(row: usize) -> f64 {
    PADDING_TOP + row as f64 * ROW_HEIGHT + NODE_RADIUS
}

fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn truncate_message(msg: &str, max_len: usize) -> String {
    let first_line = msg.lines().next().unwrap_or("");
    if first_line.len() <= max_len {
        first_line.to_string()
    } else {
        format!("{}...", &first_line[..max_len - 3])
    }
}

fn format_labels_svg(node: &AncestryNode, col_colors: &[usize]) -> String {
    let mut parts = Vec::new();
    for b in &node.branches {
        let color = palette_hex(col_colors[node.column]);
        parts.push(format!(
            "<tspan font-weight=\"bold\" fill=\"{color}\">{}</tspan>",
            escape_html(b)
        ));
    }
    for t in &node.tags {
        parts.push(format!(
            "<tspan font-weight=\"bold\" font-style=\"italic\" fill=\"{TAG_COLOR_HEX}\">{}</tspan>",
            escape_html(t)
        ));
    }
    if parts.is_empty() { String::new() } else { format!(" ({})", parts.join(", ")) }
}

fn format_merge_mark_svg(mark: &MergeMark<'_>, col_colors: &[usize]) -> String {
    let color = mark.source.map_or("#888", |(col, _)| palette_hex(col_colors[col]));
    let text = match mark.source {
        Some((_, Some(branch))) => {
            format!("⇠ {} ({})", mark.short_id, escape_html(branch))
        }
        _ => format!("⇠ {}", mark.short_id),
    };
    format!(" <tspan fill=\"{color}\">{text}</tspan>")
}

/// The corners of a merge edge's route: from the upper node right to its lane,
/// down the lane, and left to the lower node. Lanes are right of every branch
/// column and each row has a single node, so the route touches no other node.
pub(super) fn merge_edge_route(
    num_columns: usize,
    (from_row, from_col): (usize, usize),
    (to_row, to_col): (usize, usize),
    lane: usize,
) -> [(f64, f64); 4] {
    let (top, bottom) = if from_row < to_row {
        ((from_row, from_col), (to_row, to_col))
    } else {
        ((to_row, to_col), (from_row, from_col))
    };
    let lane_x = col_x(num_columns + lane);
    [
        (col_x(top.1), row_y(top.0)),
        (lane_x, row_y(top.0)),
        (lane_x, row_y(bottom.0)),
        (col_x(bottom.1), row_y(bottom.0)),
    ]
}

impl AncestryGraph {
    /// Render the graph as an SVG string wrapped in an HTML div.
    ///
    /// Uses the same layout pass as the ANSI renderer for consistent structure.
    pub fn to_svg(&self) -> String {
        if self.nodes.is_empty() {
            return "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"200\" height=\"30\" \
                    style=\"font-family: monospace; font-size: 13px;\">\
                    <text x=\"10\" y=\"20\" fill=\"#888\">(empty history)</text></svg>"
                .to_string();
        }

        let col_colors = self.column_colors();
        let elements = self.layout();
        let merge_marks = self.merge_marks();
        let grid_columns = self.num_columns + merge_lanes(&elements);

        let graph_width = PADDING_LEFT + (grid_columns.max(1)) as f64 * COL_SPACING;
        let text_x = graph_width + TEXT_X_OFFSET;
        let total_height = PADDING_TOP * 2.0 + self.nodes.len() as f64 * ROW_HEIGHT;
        let merge_mark_width =
            if merge_marks.iter().any(Option::is_some) { 200.0 } else { 0.0 };
        let total_width = text_x + 500.0 + merge_mark_width; // enough room for text

        let mut svg = String::new();
        let _ = writeln!(
            svg,
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"{total_width}\" height=\"{total_height}\" \
             style=\"font-family: monospace; font-size: {FONT_SIZE}px;\">"
        );

        // Merge consecutive Line segments in the same column into single lines,
        // so the SVG draws one continuous line between actual nodes rather than
        // many short segments with potential subpixel gaps.
        let mut col_line_spans: HashMap<usize, (usize, usize)> = HashMap::new();
        let mut merged_lines: Vec<(usize, usize, usize)> = Vec::new(); // (col, from_row, to_row)

        // Collect which columns have a Fork (merge) — these break the line span.
        let mut fork_cols: HashMap<usize, usize> = HashMap::new(); // col → fork row
        for elem in &elements {
            if let LayoutElement::Fork { from_col, from_row, .. } = elem {
                fork_cols.insert(*from_col, *from_row);
            }
        }

        for elem in &elements {
            if let LayoutElement::Line { from_row, to_row, col } = elem {
                let entry = col_line_spans.entry(*col);
                match entry {
                    std::collections::hash_map::Entry::Occupied(mut e) => {
                        let span = e.get_mut();
                        if *from_row <= span.1 {
                            // Extend the current span
                            span.1 = span.1.max(*to_row);
                        } else {
                            // Gap — flush and start new span
                            merged_lines.push((*col, span.0, span.1));
                            *span = (*from_row, *to_row);
                        }
                    }
                    std::collections::hash_map::Entry::Vacant(e) => {
                        e.insert((*from_row, *to_row));
                    }
                }
                // If this column forks, stop the line at the fork row
                // so it doesn't extend past the curve start.
                if let Some(mut span) = fork_cols
                    .get(col)
                    .filter(|&&fr| *to_row > fr)
                    .and_then(|_| col_line_spans.remove(col))
                {
                    span.1 = fork_cols[col];
                    merged_lines.push((*col, span.0, span.1));
                }
            }
        }
        // Flush remaining spans
        for (col, (from_row, to_row)) in &col_line_spans {
            merged_lines.push((*col, *from_row, *to_row));
        }

        // Render merged lines (behind nodes)
        for (col, from_row, to_row) in &merged_lines {
            let color = palette_hex(col_colors[*col]);
            let x = col_x(*col);
            let y1 = row_y(*from_row);
            let y2 = row_y(*to_row);
            let _ = writeln!(
                svg,
                "  <line x1=\"{x}\" y1=\"{y1}\" x2=\"{x}\" y2=\"{y2}\" \
                 stroke=\"{color}\" stroke-width=\"{LINE_WIDTH}\" />"
            );
        }

        // Render fork/merge curves
        for elem in &elements {
            if let LayoutElement::Fork { from_row, from_col, to_row, to_col } = elem {
                let color = palette_hex(col_colors[*from_col]);
                let x1 = col_x(*from_col);
                let y1 = row_y(*from_row);
                let x2 = col_x(*to_col);
                let y2 = row_y(*to_row);
                let mid_y = (y1 + y2) / 2.0;
                let _ = writeln!(
                    svg,
                    "  <path d=\"M {x1} {y1} C {x1} {mid_y}, {x2} {mid_y}, {x2} {y2}\" \
                     fill=\"none\" stroke=\"{color}\" stroke-width=\"{LINE_WIDTH}\" />"
                );
            }
        }

        // Merge edges: dashed, routed through their lane, with rounded corners.
        for elem in &elements {
            if let LayoutElement::MergeEdge { from_row, from_col, to_row, to_col, lane } =
                elem
            {
                let color = palette_hex(col_colors[*from_col]);
                let [(x1, y1), (lx, _), _, (x2, y2)] = merge_edge_route(
                    self.num_columns,
                    (*from_row, *from_col),
                    (*to_row, *to_col),
                    *lane,
                );
                let r = MERGE_CORNER_RADIUS;
                let _ = writeln!(
                    svg,
                    "  <path d=\"M {x1} {y1} H {} Q {lx} {y1}, {lx} {} V {} Q {lx} {y2}, {} {y2} H {x2}\" \
                     fill=\"none\" stroke=\"{color}\" stroke-width=\"{LINE_WIDTH}\" \
                     stroke-dasharray=\"{MERGE_DASH}\" />",
                    lx - r,
                    y1 + r,
                    y2 - r,
                    lx - r,
                );
            }
        }

        // Render nodes (circles) and text labels
        for (row, node) in self.nodes.iter().enumerate() {
            let cx = col_x(node.column);
            let cy = row_y(row);
            let color = palette_hex(col_colors[node.column]);

            // Circle
            let _ = writeln!(
                svg,
                "  <circle cx=\"{cx}\" cy=\"{cy}\" r=\"{NODE_RADIUS}\" fill=\"{color}\" />"
            );

            // Text: short ID + labels + message
            let id = short_id(&node.info.id);
            let labels = format_labels_svg(node, &col_colors);
            let msg = escape_html(&truncate_message(&node.info.message, 60));
            let merge = merge_marks[row]
                .as_ref()
                .map(|mark| format_merge_mark_svg(mark, &col_colors))
                .unwrap_or_default();
            let text_y = cy + FONT_SIZE / 3.0; // vertical center

            let _ = writeln!(
                svg,
                "  <text x=\"{text_x}\" y=\"{text_y}\" fill=\"#aaa\">\
                 <tspan fill=\"#888\">{id}</tspan>\
                 {labels} {msg}{merge}</text>"
            );
        }

        // Truncation message
        if self.total_snapshots > self.nodes.len() {
            let y = row_y(self.nodes.len()) + FONT_SIZE;
            let _ = writeln!(
                svg,
                "  <text x=\"{text_x}\" y=\"{y}\" fill=\"#888\">... (showing {} of {} snapshots)</text>",
                self.nodes.len(),
                self.total_snapshots
            );
        }

        let _ = writeln!(svg, "</svg>");

        svg
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use chrono::{Duration, Utc};
    use icechunk_format::{SnapshotId, snapshot::SnapshotInfo};

    use super::*;

    fn snap(id: u8, parent: Option<u8>, merge_source: Option<u8>) -> SnapshotInfo {
        let mk = |b: u8| {
            let mut bytes = [0u8; 12];
            bytes[0] = b;
            SnapshotId::new(bytes)
        };
        SnapshotInfo {
            id: mk(id),
            parent_id: parent.map(mk),
            flushed_at: Utc::now() + Duration::minutes(id as i64),
            message: format!("Commit {id}"),
            metadata: BTreeMap::new(),
            pruned_ancestor_tx_logs: vec![],
            merge_source: merge_source.map(mk),
        }
    }

    fn distance_to_segment(
        (px, py): (f64, f64),
        (ax, ay): (f64, f64),
        (bx, by): (f64, f64),
    ) -> f64 {
        let (dx, dy) = (bx - ax, by - ay);
        let len2 = dx * dx + dy * dy;
        let t = if len2 == 0.0 {
            0.0
        } else {
            (((px - ax) * dx + (py - ay) * dy) / len2).clamp(0.0, 1.0)
        };
        let (cx, cy) = (ax + t * dx, ay + t * dy);
        ((px - cx).powi(2) + (py - cy).powi(2)).sqrt()
    }

    #[test]
    fn test_merge_edge_clear_of_other_nodes() {
        // Rows: 0 main merge commit (source: feature's commit), 1 dev commit,
        // 2 feature commit, 3 root. Columns: main 0, dev 1, feature 2.
        let root = snap(1, None, None);
        let feature = snap(2, Some(1), None);
        let dev = snap(3, Some(1), None);
        let merge = snap(4, Some(1), Some(2));
        let graph = AncestryGraph::new(
            vec![
                ("main".to_string(), vec![merge, root.clone()]),
                ("dev".to_string(), vec![dev, root.clone()]),
                ("feature".to_string(), vec![feature, root]),
            ],
            &HashMap::new(),
            vec!["dev".to_string(), "feature".to_string(), "main".to_string()],
            false,
        );

        let elements = graph.layout();
        let edges: Vec<_> = elements
            .iter()
            .filter_map(|e| match e {
                LayoutElement::MergeEdge { from_row, from_col, to_row, to_col, lane } => {
                    Some(((*from_row, *from_col), (*to_row, *to_col), *lane))
                }
                _ => None,
            })
            .collect();
        assert_eq!(edges, vec![((2, 2), (0, 0), 0)]);

        let svg = graph.to_svg();
        for (from, to, lane) in edges {
            let route = merge_edge_route(graph.num_columns, from, to, lane);
            let (x, y) = route[0];
            assert!(svg.contains(&format!("<path d=\"M {x} {y} H ")), "{svg}");
            for (row, node) in graph.nodes.iter().enumerate() {
                if row == from.0 || row == to.0 {
                    continue;
                }
                let centre = (col_x(node.column), row_y(row));
                for segment in route.windows(2) {
                    assert!(
                        distance_to_segment(centre, segment[0], segment[1])
                            > NODE_RADIUS + LINE_WIDTH,
                        "edge passes node at row {row}: {route:?}"
                    );
                }
            }
        }
    }
}
