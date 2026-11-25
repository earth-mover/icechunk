//! XZ2 ordering (Böhm et al. 1999, design doc 022): one integer code per box, and a
//! box query as code ranges that never miss a box intersecting it.

use std::collections::VecDeque;

use serde_json::{Map, Value};

pub const DEFAULT_LEVELS: u32 = 20;
pub const MAX_LEVELS: u32 = 31;
/// `[xmin, ymin, xmax, ymax]`.
pub const DEFAULT_EXTENT: [f64; 4] = [-180.0, -90.0, 180.0, 90.0];
/// The most code ranges of one query box.
pub const RANGE_BUDGET: usize = 64;

/// A closed box. `xmin > xmax` wraps around the x extent: it is the points with
/// `x ≥ xmin` or `x ≤ xmax`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BBox {
    pub xmin: f64,
    pub ymin: f64,
    pub xmax: f64,
    pub ymax: f64,
}

impl BBox {
    /// Finite coordinates and `ymin ≤ ymax`.
    pub fn new(xmin: f64, ymin: f64, xmax: f64, ymax: f64) -> Option<Self> {
        let finite = [xmin, ymin, xmax, ymax].iter().all(|v| v.is_finite());
        (finite && ymin <= ymax).then_some(Self { xmin, ymin, xmax, ymax })
    }

    pub fn wraps(&self) -> bool {
        self.xmin > self.xmax
    }

    /// The x intervals: one, or two unbounded ones for a wrapping box.
    fn x_parts(&self) -> [Option<(f64, f64)>; 2] {
        if self.wraps() {
            [Some((self.xmin, f64::INFINITY)), Some((f64::NEG_INFINITY, self.xmax))]
        } else {
            [Some((self.xmin, self.xmax)), None]
        }
    }
}

/// Whether two boxes share a point, closed intervals on both sides; either may wrap.
pub fn intersects(a: &BBox, b: &BBox) -> bool {
    a.ymin <= b.ymax
        && b.ymin <= a.ymax
        && a.x_parts().into_iter().flatten().any(|(a0, a1)| {
            b.x_parts().into_iter().flatten().any(|(b0, b1)| a0 <= b1 && b0 <= a1)
        })
}

/// A box from 4 numbers `[xmin, ymin, xmax, ymax]`, 6 numbers `[xmin, ymin, zmin,
/// xmax, ymax, zmax]` (z ignored), or a `GeoJSON` geometry: its `bbox` member, else
/// the bounds of its positions (under `coordinates`, or the `geometries` of a
/// collection). `None` for anything else, non-finite numbers or `ymin > ymax`.
pub fn parse_box(v: &Value) -> Option<BBox> {
    match v {
        Value::Array(items) => numbers_box(items),
        Value::Object(o) => match o.get("bbox") {
            Some(Value::Array(items)) => numbers_box(items),
            Some(_) => None,
            None => {
                let mut bounds = None;
                geometry_bounds(o, &mut bounds)?;
                let [xmin, ymin, xmax, ymax] = bounds?;
                BBox::new(xmin, ymin, xmax, ymax)
            }
        },
        _ => None,
    }
}

fn numbers_box(items: &[Value]) -> Option<BBox> {
    let n: Vec<f64> = items.iter().map(Value::as_f64).collect::<Option<_>>()?;
    match n.as_slice() {
        &[xmin, ymin, xmax, ymax] | &[xmin, ymin, _, xmax, ymax, _] => {
            BBox::new(xmin, ymin, xmax, ymax)
        }
        _ => None,
    }
}

/// Grows `bounds` by the positions of a geometry object; `None` if it is malformed.
fn geometry_bounds(o: &Map<String, Value>, bounds: &mut Option<[f64; 4]>) -> Option<()> {
    match (o.get("coordinates"), o.get("geometries")) {
        (Some(c), None) => positions_bounds(c, bounds),
        (None, Some(Value::Array(geometries))) => geometries.iter().try_for_each(|g| {
            let Value::Object(g) = g else { return None };
            geometry_bounds(g, bounds)
        }),
        _ => None,
    }
}

/// A position is an array of at least two numbers; anything else is an array of
/// positions or of such arrays.
fn positions_bounds(v: &Value, bounds: &mut Option<[f64; 4]>) -> Option<()> {
    let Value::Array(items) = v else { return None };
    if items.first().is_some_and(Value::is_number) {
        let n: Vec<f64> = items.iter().map(Value::as_f64).collect::<Option<_>>()?;
        let (&x, &y) = (n.first()?, n.get(1)?);
        let [xmin, ymin, xmax, ymax] = bounds.get_or_insert([x, y, x, y]);
        *xmin = xmin.min(x);
        *ymin = ymin.min(y);
        *xmax = xmax.max(x);
        *ymax = ymax.max(y);
        return Some(());
    }
    items.iter().try_for_each(|i| positions_bounds(i, bounds))
}

/// An XZ2 grid: `levels` quadtree levels over `extent`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Xz2 {
    levels: u32,
    extent: [f64; 4],
}

/// An inclusive range of cells, on one axis.
type Cells = (i64, i64);

impl Xz2 {
    /// `levels` in 1 to 31, `extent` finite with min < max on both axes.
    pub fn new(levels: u32, extent: [f64; 4]) -> Result<Self, String> {
        if !(1..=MAX_LEVELS).contains(&levels) {
            return Err(format!("xz2 levels {levels}: expected 1 to {MAX_LEVELS}"));
        }
        let [xmin, ymin, xmax, ymax] = extent;
        let span_ok = |lo: f64, hi: f64| lo < hi && (hi - lo).is_finite();
        if !extent.iter().all(|v| v.is_finite())
            || !span_ok(xmin, xmax)
            || !span_ok(ymin, ymax)
        {
            return Err(format!("xz2 extent {extent:?}: expected finite, min < max"));
        }
        Ok(Self { levels, extent })
    }

    /// Cells per axis at the finest level.
    fn cells(&self) -> i64 {
        1 << self.levels
    }

    /// Elements in the subtree of a level-`l` element, itself included:
    /// `(4^(g-l+1) - 1) / 3`, below 2⁶³ for `g ≤ 31`.
    fn subtree(&self, l: u32) -> i64 {
        (((1u128 << (2 * (self.levels - l + 1))) - 1) / 3) as i64
    }

    /// The codes are in `[0, code_count())`.
    pub fn code_count(&self) -> i64 {
        self.subtree(0)
    }

    /// The finest cell of `v`, clamped to `[min, max]`; monotone in `v`.
    fn quantize(&self, v: f64, min: f64, max: f64) -> i64 {
        let n = self.cells();
        let v = v.clamp(min, max);
        (((v - min) / (max - min) * n as f64).floor() as i64).min(n - 1)
    }

    fn x_cells(&self, lo: f64, hi: f64) -> Cells {
        let [xmin, _, xmax, _] = self.extent;
        (self.quantize(lo, xmin, xmax), self.quantize(hi, xmin, xmax))
    }

    fn y_cells(&self, lo: f64, hi: f64) -> Cells {
        let [_, ymin, _, ymax] = self.extent;
        (self.quantize(lo, ymin, ymax), self.quantize(hi, ymin, ymax))
    }

    /// The code of a box; a wrapping box spans the whole x extent.
    pub fn code(&self, b: &BBox) -> i64 {
        let (x0, x1) =
            if b.wraps() { (0, self.cells() - 1) } else { self.x_cells(b.xmin, b.xmax) };
        let (y0, y1) = self.y_cells(b.ymin, b.ymax);
        let g = self.levels;
        // the deepest level whose enlarged cell anchored at (x0, y0) holds (x1, y1)
        let fits = |l: u32| {
            let shift = g - l;
            (x1 >> shift) <= (x0 >> shift) + 1 && (y1 >> shift) <= (y0 >> shift) + 1
        };
        let level = (1..=g).take_while(|&l| fits(l)).last().unwrap_or(0);
        (1..=level).fold(0, |code, l| {
            let shift = g - l;
            let q = 2 * ((y0 >> shift) & 1) + ((x0 >> shift) & 1);
            code + 1 + q * self.subtree(l)
        })
    }

    /// Sorted, disjoint, non-adjacent inclusive code ranges holding the code of every
    /// box that intersects `q`, at most `budget` of them (at least one). A wrapping
    /// `q` is split in two, each half with half the budget.
    pub fn ranges(&self, q: &BBox, budget: usize) -> Vec<(i64, i64)> {
        let y = self.y_cells(q.ymin, q.ymax);
        let mut out = match q.x_parts() {
            [Some((x0, x1)), None] => self.cell_ranges(self.x_cells(x0, x1), y, budget),
            parts => {
                let half = budget / 2;
                parts
                    .into_iter()
                    .flatten()
                    .zip([half, budget - half])
                    .flat_map(|((x0, x1), b)| {
                        self.cell_ranges(self.x_cells(x0, x1), y, b)
                    })
                    .collect()
            }
        };
        out.sort_unstable();
        let mut merged: Vec<(i64, i64)> = Vec::with_capacity(out.len());
        for (lo, hi) in out {
            match merged.last_mut() {
                Some(last) if lo <= last.1.saturating_add(1) => last.1 = last.1.max(hi),
                _ => merged.push((lo, hi)),
            }
        }
        merged
    }

    /// Breadth-first from the root: an element whose enlarged extent misses the query
    /// is pruned, one inside it gives its whole subtree, any other gives its own code
    /// and its children are visited; once the budget is spent, queued elements give
    /// their whole subtree. Every element queued or emitted counts towards the budget.
    fn cell_ranges(&self, qx: Cells, qy: Cells, budget: usize) -> Vec<(i64, i64)> {
        let (g, last) = (self.levels, self.cells() - 1);
        let mut out = Vec::new();
        // level, cell x, cell y, code
        let mut queue = VecDeque::from([(0u32, 0i64, 0i64, 0i64)]);
        while let Some((l, cx, cy, code)) = queue.pop_front() {
            let s = 1i64 << (g - l);
            let ex = (cx * s, (cx * s + 2 * s - 1).min(last));
            let ey = (cy * s, (cy * s + 2 * s - 1).min(last));
            if ex.0 > qx.1 || ex.1 < qx.0 || ey.0 > qy.1 || ey.1 < qy.0 {
                continue;
            }
            let inside = qx.0 <= ex.0 && ex.1 <= qx.1 && qy.0 <= ey.0 && ey.1 <= qy.1;
            // this element's range and its four children's, queued
            let room = out.len() + queue.len() + 5 <= budget;
            if inside || l == g || !room {
                out.push((code, code + self.subtree(l) - 1));
                continue;
            }
            out.push((code, code));
            let child = self.subtree(l + 1);
            for q in 0..4 {
                let (xbit, ybit) = (q & 1, q >> 1);
                queue.push_back((
                    l + 1,
                    2 * cx + xbit,
                    2 * cy + ybit,
                    code + 1 + q * child,
                ));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use rand::{RngExt as _, SeedableRng as _, rngs::StdRng};
    use serde_json::json;

    use super::*;

    fn b(xmin: f64, ymin: f64, xmax: f64, ymax: f64) -> BBox {
        BBox::new(xmin, ymin, xmax, ymax).unwrap()
    }

    fn world(levels: u32) -> Xz2 {
        Xz2::new(levels, DEFAULT_EXTENT).unwrap()
    }

    fn covered(ranges: &[(i64, i64)], code: i64) -> bool {
        let i = ranges.partition_point(|r| r.1 < code);
        ranges.get(i).is_some_and(|r| r.0 <= code)
    }

    #[test]
    fn parses_boxes() {
        assert_eq!(parse_box(&json!([1, 2, 3, 4])), Some(b(1.0, 2.0, 3.0, 4.0)));
        assert_eq!(parse_box(&json!([1, 2, -5, 3.5, 4, 9])), Some(b(1.0, 2.0, 3.5, 4.0)));
        // wraps
        assert!(parse_box(&json!([170, -10, -170, 10])).unwrap().wraps());
        assert_eq!(parse_box(&json!([1, 1, 1, 1])), Some(b(1.0, 1.0, 1.0, 1.0)));
        let point = json!({"type": "Point", "coordinates": [3, 4]});
        assert_eq!(parse_box(&point), Some(b(3.0, 4.0, 3.0, 4.0)));
        let polygon = json!({"type": "Polygon", "coordinates": [
            [[0, 0], [10, -2, 5], [7, 8], [0, 0]], [[1, 1], [2, 2], [1, 1]],
        ]});
        assert_eq!(parse_box(&polygon), Some(b(0.0, -2.0, 10.0, 8.0)));
        let multi = json!({"type": "MultiPolygon", "coordinates": [
            [[[170, 0], [180, 0], [180, 5], [170, 0]]],
            [[[-180, 0], [-170, 0], [-180, -5], [-180, 0]]],
        ]});
        assert_eq!(parse_box(&multi), Some(b(-180.0, -5.0, 180.0, 5.0)));
        let with_bbox = json!({"type": "Polygon", "bbox": [170, 0, -170, 5],
            "coordinates": [[[0, 0], [1, 1], [0, 0]]]});
        assert_eq!(parse_box(&with_bbox), Some(b(170.0, 0.0, -170.0, 5.0)));
        let collection = json!({"type": "GeometryCollection", "geometries": [
            {"type": "Point", "coordinates": [1, 2]},
            {"type": "LineString", "bbox": [-50, -50, 50, 50], "coordinates": [[3, 4], [5, -6]]},
        ]});
        // a member's bbox is not used, only positions
        assert_eq!(parse_box(&collection), Some(b(1.0, -6.0, 5.0, 4.0)));

        for bad in [
            json!(null),
            json!(1),
            json!("1,2,3,4"),
            json!([1, 2, 3]),
            json!([1, 2, 3, 4, 5]),
            json!([1, 2, 3, "4"]),
            json!([1, 5, 3, 4]),
            json!([1, 2, 3, null]),
            json!({"type": "Point"}),
            json!({"type": "Point", "coordinates": []}),
            json!({"type": "Point", "coordinates": [1]}),
            json!({"type": "Point", "coordinates": [1, "2"]}),
            json!({"type": "LineString", "coordinates": [[1, 2], 3]}),
            json!({"type": "Polygon", "bbox": [1, 2, 3], "coordinates": [[1, 2]]}),
            json!({"type": "Polygon", "bbox": "x", "coordinates": [[1, 2]]}),
            json!({"type": "GeometryCollection", "geometries": []}),
            json!({"type": "GeometryCollection", "geometries": [[1, 2]]}),
            json!({"coordinates": [1, 2], "geometries": []}),
        ] {
            assert_eq!(parse_box(&bad), None, "{bad}");
        }
        assert_eq!(BBox::new(f64::NAN, 0.0, 1.0, 1.0), None);
        assert_eq!(BBox::new(0.0, 0.0, f64::INFINITY, 1.0), None);
    }

    #[test]
    fn grids() {
        assert!(Xz2::new(0, DEFAULT_EXTENT).is_err());
        assert!(Xz2::new(32, DEFAULT_EXTENT).is_err());
        assert!(
            Xz2::new(1, DEFAULT_EXTENT).is_ok() && Xz2::new(31, DEFAULT_EXTENT).is_ok()
        );
        for bad in [
            [0.0, 0.0, 0.0, 1.0],
            [1.0, 0.0, 0.0, 1.0],
            [0.0, 1.0, 1.0, 1.0],
            [0.0, 0.0, f64::INFINITY, 1.0],
            [0.0, f64::NAN, 1.0, 1.0],
            [-f64::MAX, 0.0, f64::MAX, 1.0],
        ] {
            assert!(Xz2::new(20, bad).is_err(), "{bad:?}");
        }
        // S(0) for g = 31 is (4^32 - 1) / 3, below i64::MAX
        assert_eq!(world(31).code_count(), (((1u128 << 64) - 1) / 3) as i64);
        assert_eq!(world(1).code_count(), 5);
    }

    #[test]
    fn codes() {
        let g = world(2);
        // cells are 90° x 45°; S(1) = 5, S(2) = 1
        // the enlarged first cell of level 1 covers the grid: the root is never a code
        assert_eq!(g.code(&b(-180.0, -90.0, 180.0, 90.0)), 1);
        // wrapping spans the x extent: child 2 of the root, anchored at y cell 2
        assert_eq!(g.code(&b(10.0, 0.0, -10.0, 1.0)), 1 + 2 * 5);
        // the first finest cell: level 2 under child 0 of the root
        assert_eq!(g.code(&b(-179.0, -89.0, -178.0, -88.0)), 2);
        // spans two finest cells along x: still level 2, enlarged cell
        assert_eq!(g.code(&b(-179.0, -89.0, -80.0, -88.0)), 2);
        // three cells along x: level 1
        assert_eq!(g.code(&b(-179.0, -89.0, 10.0, -88.0)), 1);
        // the top-right finest cell: child 3 of child 3
        assert_eq!(g.code(&b(179.0, 89.0, 180.0, 90.0)), 1 + 3 * 5 + 1 + 3);
        // points: the extent's max edge lands in the last cell, outside clamps
        assert_eq!(g.code(&b(180.0, 90.0, 180.0, 90.0)), 20);
        assert_eq!(g.code(&b(500.0, 100.0, 600.0, 200.0)), 20);
        assert_eq!(g.code(&b(-500.0, -100.0, -400.0, -95.0)), 2);
        assert_eq!(world(1).code(&b(10.0, 10.0, 11.0, 11.0)), 4);
    }

    #[test]
    fn small_query_ranges() {
        let g = world(2);
        // the whole extent is inside: one range, every code
        assert_eq!(g.ranges(&b(-180.0, -90.0, 180.0, 90.0), RANGE_BUDGET), [(0, 20)]);
        let r = g.ranges(&b(179.0, 89.0, 180.0, 90.0), RANGE_BUDGET);
        assert_eq!(r[0].0, 0);
        assert!(covered(&r, 20));
        // a budget of one is the root's subtree
        assert_eq!(g.ranges(&b(0.0, 0.0, 1.0, 1.0), 1), [(0, 20)]);
    }

    /// A coordinate on the extent's cell boundaries, an edge, outside, or random.
    fn coord(rng: &mut StdRng, levels: u32, min: f64, max: f64) -> f64 {
        let span = max - min;
        match rng.random_range(0..6) {
            0 => {
                let cells = 1u64 << levels.min(12);
                min + span * rng.random_range(0..=cells) as f64 / cells as f64
            }
            1 => min,
            2 => max,
            3 => min + span * rng.random_range(-0.2..1.2),
            _ => min + span * rng.random::<f64>(),
        }
    }

    /// A tiny, small, huge, point, or random box; wrapping now and then.
    fn random_box(rng: &mut StdRng, levels: u32, extent: [f64; 4]) -> BBox {
        let [xmin, ymin, xmax, ymax] = extent;
        let (w, h) = (xmax - xmin, ymax - ymin);
        let x0 = coord(rng, levels, xmin, xmax);
        let y0 = coord(rng, levels, ymin, ymax);
        let size = match rng.random_range(0..5) {
            0 => 0.0,
            1 => 1e-9,
            2 => rng.random_range(0.0..0.01),
            3 => rng.random_range(0.0..1.5),
            _ => rng.random_range(0.0..0.2),
        };
        let x1 = x0 + w * size * rng.random::<f64>();
        let y1 = y0 + h * size * rng.random::<f64>();
        let (x0, x1) = match rng.random_range(0..8) {
            // wraps: the upper x below the lower one
            0 => (x0.max(x1), x0.min(x1) - w * rng.random_range(0.0..0.5)),
            1 => (
                xmax - w * rng.random_range(0.0..0.1),
                xmin + w * rng.random_range(0.0..0.1),
            ),
            _ => (x0, x1),
        };
        BBox::new(x0, y0, x1, y1).unwrap_or_else(|| b(x0, y0, x0, y0))
    }

    /// Every box intersecting a query has its code in the query's ranges; codes are
    /// in range, ranges sorted, disjoint, non-adjacent, within the budget, and hold
    /// the root.
    #[test]
    fn ranges_never_miss() {
        let mut rng = StdRng::seed_from_u64(22);
        let extents = [DEFAULT_EXTENT, [0.0, 0.0, 1.0, 1.0], [-1000.5, 17.25, 3e6, 18.0]];
        let mut hits = 0;
        for (levels, extent) in
            [1, 2, 3, 5, 8, 12, 20, 31].into_iter().flat_map(|l| extents.map(|e| (l, e)))
        {
            let grid = Xz2::new(levels, extent).unwrap();
            let boxes: Vec<BBox> =
                (0..200).map(|_| random_box(&mut rng, levels, extent)).collect();
            let codes: Vec<i64> = boxes.iter().map(|bx| grid.code(bx)).collect();
            for c in &codes {
                assert!((0..grid.code_count()).contains(c), "{c}");
            }
            for _ in 0..60 {
                // a random box, or one touching a stored box's corner
                let q = match rng.random_range(0..3) {
                    0 => {
                        let s = boxes[rng.random_range(0..boxes.len())];
                        let (x, y) = (s.xmax, s.ymax);
                        let d = rng.random_range(0.0..1.0) * (extent[2] - extent[0]);
                        BBox::new(x, y, x + d, y).unwrap()
                    }
                    _ => random_box(&mut rng, levels, extent),
                };
                let budget = [2, 5, 16, RANGE_BUDGET, 1000][rng.random_range(0..5)];
                let ranges = grid.ranges(&q, budget);
                assert!(!ranges.is_empty() && ranges.len() <= budget, "{}", ranges.len());
                assert_eq!(ranges[0].0, 0, "the root");
                assert!(ranges.iter().all(|r| r.0 <= r.1 && r.1 < grid.code_count()));
                assert!(ranges.windows(2).all(|w| w[0].1 + 1 < w[1].0), "{ranges:?}");
                for (bx, &c) in boxes.iter().zip(&codes) {
                    if intersects(bx, &q) {
                        hits += 1;
                        assert!(
                            covered(&ranges, c),
                            "levels {levels} extent {extent:?}: {bx:?} code {c} \
                             intersects {q:?}, not in {ranges:?}"
                        );
                    }
                }
            }
        }
        assert!(hits > 10_000, "{hits}");
    }

    #[test]
    fn exact_intersections() {
        let a = b(0.0, 0.0, 10.0, 10.0);
        assert!(intersects(&a, &b(10.0, 10.0, 20.0, 20.0)));
        assert!(!intersects(&a, &b(10.1, 0.0, 20.0, 20.0)));
        assert!(!intersects(&a, &b(0.0, 10.1, 20.0, 20.0)));
        assert!(intersects(&a, &b(2.0, 2.0, 3.0, 3.0)));
        assert!(intersects(&b(2.0, 2.0, 3.0, 3.0), &a));
        let wrap = b(170.0, -5.0, -170.0, 5.0);
        assert!(intersects(&wrap, &b(175.0, 0.0, 176.0, 1.0)));
        assert!(intersects(&wrap, &b(-179.0, 0.0, -178.0, 1.0)));
        assert!(intersects(&wrap, &b(-170.0, 5.0, -100.0, 6.0)));
        assert!(!intersects(&wrap, &b(-169.0, 0.0, 169.0, 1.0)));
        assert!(!intersects(&wrap, &b(175.0, 6.0, 176.0, 7.0)));
        assert!(intersects(&b(-169.0, 0.0, 169.0, 1.0), &b(100.0, 0.0, -100.0, 1.0)));
        assert!(intersects(&wrap, &b(160.0, 0.0, -160.0, 1.0)));
        assert!(!intersects(&wrap, &b(100.0, 0.0, 120.0, 1.0)));
    }
}
