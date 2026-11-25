# Spatial indexes and a STAC interface for Icechunk 3

Status: exploration. The engine parts (the `xz2` transform, `intersects` queries
and `after` paging) are implemented. The STAC layer in the last section was
prototyped in a separate `icechunk_stac` Python package that is not in this
repository.

## Goal

STAC-like search over an Icechunk 3 repository: find nodes by bounding box, by
time range, and by property, using only the repository's own indexes.

## What ic3 already gives us

- Indexes are B-trees keyed by `enc(value) ‖ node_key`, with memcomparable
  values of five types (`int64`, `float64`, `timestamp`, `bool`, `string`).
- A definition is declarative: a `where` predicate over the node record and a
  value pipeline (selector + named transforms). No user code, so every writer
  computes the same entries.
- Queries are `Eq`, `Range`, `And`, `Or` over index names, returning a count,
  paths, or records in node-key order.

Time queries need nothing new: a `timestamp` index on `/properties/datetime`
and a `Range` query. The missing piece is space.

## Spatial index: XZ2 as a pipeline transform

A box is not a point, so a plain Z-order key does not work. XZ-ordering (Böhm
et al. 1999, used by GeoMesa on sorted key-value stores) gives every box
exactly one integer code, and turns a box query into a set of code ranges.
That fits the existing machinery with no format change:

- the index is an ordinary `int64` index, one entry per node;
- the box-to-code step is a new named transform, `xz2`;
- a box query compiles to ranges over that index, then a residual filter on
  the node records removes false positives.

Only the pipeline JSON gains a variant. The FlatBuffers schema, index pages,
deltas, compaction and merges are untouched.

### Definition

```json
{
  "name": "bbox", "value_type": "int64",
  "where": {"and": [{"node_type": "group"}, {"attr": {"pointer": "/type", "eq": "Feature"}}]},
  "pipeline": {"selector": {"attr": "/bbox"}, "transforms": [{"xz2": {"levels": 20}}]}
}
```

`xz2` parameters:

| name | default | meaning |
| --- | --- | --- |
| `levels` | 20 | quadtree depth `g`, 1 to 31 |
| `extent` | `[-180, -90, 180, 90]` | `[xmin, ymin, xmax, ymax]` of the indexed space |

`xz2` needs an `int64` index and cannot be combined with `round`. Both
parameters are optional (`{"xz2": {}}`); the stored definition spells out the
defaults, so it keeps its meaning if a default ever changes. Unknown fields are
rejected.

A client that doesn't know `xz2` fails to parse the definition, so it treats the
index like any other it doesn't understand: listed as unsupported, and writes over
the snapshot are refused.

With `index_missing`, a node `where` accepts whose value is absent or is not a box
gets a missing entry. `intersects` never returns it; `missing` does.

### Selected value

The transform consumes the whole selected value (it is not applied per list
element). Accepted forms:

- an array of 4 numbers `[xmin, ymin, xmax, ymax]`;
- an array of 6 numbers `[xmin, ymin, zmin, xmax, ymax, zmax]` (z ignored);
- a GeoJSON geometry object: its `bbox` member if present, else the bounds of
  every position under `coordinates` (or under the `geometries` of a
  collection, whose members' own `bbox` members are not used).

Anything else, a non-finite number, or `ymin > ymax` is unconvertible: skipped,
or an error under `strict`. `null` and a missing attribute give no entry.

`xmin > xmax` is a box that wraps around the x extent (the STAC antimeridian
convention): the points with `x ≥ xmin` or `x ≤ xmax`. It is indexed as
spanning the full x extent; the residual filter treats it as those two
x intervals (unbounded on their outer side, so the test does not depend on the
extent).

### Code

All arithmetic after quantization is on integers, so the code is identical on
every platform.

1. Clamp the box to `extent`, then quantize each coordinate to the finest grid:
   `i = min(floor((v - min) / (max - min) * 2^g), 2^g - 1)`. This gives an
   inclusive cell range `[ix0, ix1] × [iy0, iy1]`.
2. An element at level `l` (0 = root) is a cell of side `s = 2^(g-l)` at
   `(cx, cy)`. Its *enlarged* extent is `[cx·s, cx·s + 2s - 1]` on each axis:
   the cell doubled towards +x and +y.
3. The box is stored at the deepest level `l ≤ g` whose enlarged cell, anchored
   at the cell containing `(ix0, iy0)`, contains `(ix1, iy1)`. Level 0 always
   works.
4. With `S(l) = (4^(g-l+1) - 1) / 3` (elements in the subtree of a level-`l`
   element, itself included) the code is a depth-first preorder number:
   root = 0, and child `q` of an element with code `c` at level `l` has code
   `c + 1 + q·S(l+1)`, where `q = 2·ybit + xbit` of the anchor cell at that
   level. Codes fit a non-negative `i64` for `g ≤ 31`.

Two properties follow. The subtree of an element is the contiguous code range
`[c, c + S(l) - 1]`. A child's enlarged extent lies inside its parent's, so a
subtree can be pruned as a whole.

The enlarged extent of the first level-1 cell is already the whole grid, and
that of any level-1 cell reaches the grid's far edge, so every box fits level 1:
code 0 (the root) is never stored, but the query walk still emits it.

### Query

```json
{"intersects": {"index": "bbox", "bbox": [-10.0, 35.0, 5.0, 45.0]}}
```

Matches the indexed nodes whose box intersects the query box, closed intervals
on both sides. A query box with `xmin > xmax` wraps and is split in two.

Ranges come from a breadth-first walk from the root over quantized
coordinates:

- enlarged extent disjoint from the query: prune;
- enlarged extent (clipped to the grid) inside the query: emit the whole
  subtree `[c, c + S(l) - 1]`;
- otherwise: emit `[c, c]` and, below level `g`, visit the four children.

A budget (64 ranges) bounds the walk: an element is refined only while the
ranges emitted, the elements queued and its own range plus four children stay
within the budget; otherwise it, and then every element still queued, is
emitted as its whole subtree. A wrapping query box is split into `x ≥ xmin`
and `x ≤ xmax` (each clamped to the extent), each half walking with half the
budget, and the ranges united. Ranges are then sorted and merged when they
touch, so a query has at most 64 ranges, and at least one. Quantization is
monotone, so two boxes that intersect also intersect after quantization: the
ranges never miss a match.

The query `bbox` accepts the same forms as an indexed value (4 or 6 numbers,
or a GeoJSON geometry).

### Residual filter

The ranges give a superset. The engine evaluates the query tree with every
leaf replaced by its candidate set (`And` intersects, `Or` unites), which is
still a superset because both are monotone. If the tree holds an `intersects`
leaf, it then reads the candidates' node records and evaluates the whole
query on each record: `where`, then the pipeline's values against the leaf's
range, or the exact box test for `intersects`. Records in one node leaf share
a read, and a `records` output reuses them.

A non-spatial leaf is evaluated as its index holds the record: the
definition's `where` and pipeline give the record's index keys, and the leaf
matches if one of them is in the leaf's key range (non-strict: unconvertible
values are skipped). Count, paths and records are all exact, and `limit`
applies after the filter; with a limit, the candidates are filtered in growing
batches (the limit, at least 64, then doubling) until it is reached, so a small
page does not read every candidate's record.

This is the "residual filter" the format notes leave open, in its simplest
form. Queries without `intersects` run exactly as before.

`Eq` and `Range` on an `xz2` index are rejected: codes are not meaningful to
users.

### Paging

`query` gains `after: Path`, an exclusive lower bound in node-key order,
applied before `limit` (and the residual filter). Results already come in that
order, so a client pages with `limit` + `after = last path of the previous
page`. A count also starts after `after`; such a count is never answered from
entry counts.

### Costs

- One index entry per node (8-byte value plus the front-coded path).
- A query is one parallel round of range scans on the index, then the node
  leaves holding the candidates. A small box touches up to four elements per
  level; the codes of deep levels cluster in a few leaves and the coarse
  levels are shared by every query, so they cache well.
- Not addressed: a combined space-time key (XZ3). `And` of the two indexes is
  used instead.

## STAC mapping

Prototyped as a separate Python package, `icechunk_stac`, that is not in this
repository. It uses the Python index API only; no engine change.

A STAC catalog is a repository. Node attributes hold the STAC JSON as it is,
so JSON Pointers into attributes are STAC field paths.

| STAC | Icechunk |
| --- | --- |
| Catalog | root group; attributes are the Catalog JSON |
| Collection | group `/{collection}`; attributes are the Collection JSON |
| Item | group `/{collection}/{partition}/{id}`; attributes are the Item JSON |
| Asset | array inside the item group; `href` is its relative path, type `application/vnd+zarr` |

`links` are not stored; they are rebuilt on read (`self`, `parent`, `collection`,
`root`) with hrefs `icechunk://repo/{node path}`, which a `pystac.StacIO` bound to the
catalog resolves by reading the repository, so `item.get_collection()` works. The
partition segment is the user's clustering control: a `strftime` format of the
item's `datetime` (or `start_datetime`), default `%Y/%m/%d`, or a function of the
item. It is a writer setting, not stored: reads go through the indexes and don't
depend on it. Collections are listed from the root group's children (no index).

Indexes, all restricted to groups whose `/type` is `"Feature"`
(`{"and": [{"node_type": "group"}, {"attr": {"pointer": "/type", "eq": "Feature"}}]}`),
created with the catalog, non-strict:

| index | type | selector |
| --- | --- | --- |
| `stac:id` | string | `/id` |
| `stac:collection` | string | `/collection` |
| `stac:datetime` | timestamp | `/properties/datetime` |
| `stac:start_datetime` | timestamp | `/properties/start_datetime` |
| `stac:end_datetime` | timestamp | `/properties/end_datetime` |
| `stac:bbox` | int64 + `xz2` (defaults) | `/bbox` |
| `stac:prop:{name}` | per property | `/properties/{name}` (opt-in at creation) |

Search parameters map to queries, combined with `And`:

| parameter | query |
| --- | --- |
| (none) | `Range(stac:id)`, unbounded: every item |
| `ids` | `Or(Eq(stac:id, …))` |
| `collections` | `Or(Eq(stac:collection, …))` |
| `bbox` | `Intersects(stac:bbox, bbox)`: the item's bbox, not its geometry |
| `intersects` | `Intersects` on the geometry's bounds, then an exact shapely test of the item geometry in Python (shapely required) |
| `datetime` `[a, b]` | `Range(stac:datetime, a, b + 1 ns)` or (`Range(stac:start_datetime, …, b + 1 ns)` and `Range(stac:end_datetime, a, …)`); an open end drops that bound |
| `query` on an indexed property | `Eq` / `Range` / `Or` of them |
| `query` on any other property | filter in Python on the returned records |

STAC intervals are closed and `Range` is half-open, so every operator is mapped to
the index's own value domain: `lte v` is `hi = succ(v)` (`v + 1` for `int64`, the
next float for `float64`, `v + "\0"` for strings, `+1 ns` for timestamps, which
are compared as nanosecond strings); `neq v` is `Range(hi=v) | Range(lo=succ(v))`;
`in` is an `Or` of `Eq`. On an `int64` index a fractional operand is rounded the
right way (`lt 20.5` is `hi = 21`) and `eq 20.5` matches nothing. An operator the
index can't express (an operand of another type, ordering on a `bool` index) is
filtered in Python instead. Both paths give a missing property, or a value of
another type, no match for any operator, `neq` included. `query` on `datetime`,
`start_datetime` or `end_datetime` uses their indexes.

`matched()` is a `count` query when no Python filter is left (`intersects` and
non-indexed `query` operators are the filters); otherwise it reads and filters
every candidate. Pages are read with `limit` + `after`, in batches of at least 2000
records that double up to 50,000 while the reader keeps going (see below); results are in node-key order (by collection, partition,
id), not by datetime. `sortby`, `fields`, `filter` (CQL2) and the string form of
`query` are not supported.

Writes go through `Catalog.transaction()`, a writable session committed on exit.
Item metadata is written as raw `zarr.json` documents in concurrent batches, not
through zarr's group API (about 45 µs an item, against about 400 µs for
`zarr.create_group`). `add_item` checks the id against the base snapshot in one
batched `Or(Eq(stac:id))` query at commit, since uncommitted writes are invisible
to queries; `update_item` and `delete_item` find the item through the index. An
update that moves an item with arrays to another partition needs its data again:
`Session.move` needs a rearrange session.

Engine notes from this layer: a query costs about the same with a small `limit` as
for its whole candidate set (13 ms for an unbounded range over 50,000 entries,
whether 100 or 50,000 paths are returned), so short pages are read in larger
batches. When the prototype was measured, `compact_indexes` folded only top-tier
deltas, so after a few commits its indexes lived entirely in deltas, which queries
read whole. `compact_indexes` now folds all deltas by default; the timings were not
measured again.

The Python interface follows `pystac-client`: `search(...)` returns an object
with `matched()`, `items()`, `pages()`, `item_collection()` and `items_as_dicts()`,
yielding `pystac.Item`. `open_dataset(item)` opens the item's group with xarray.
