"""Spatial indexes (an ``xz2`` transform) and ``Intersects`` queries on spec version 3
repositories, against a brute-force oracle."""

import asyncio
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pytest

import icechunk as ic
import zarr

N_ITEMS = 600
N_COMMITS = 4
WHERE = {"node_type": "group"}
# stored across the antimeridian, and a query that wraps too
WRAPPING_ITEM = "/c0/wrapping"
WRAPPING_BOX = [175.0, -5.0, -175.0, 5.0]


def item_path(i: int) -> str:
    return f"/c{i % 4}/i{i:04}"


def x_intervals(b: list[float]) -> list[tuple[float, float]]:
    w, _, e, _ = b
    return [(w, float("inf")), (float("-inf"), e)] if w > e else [(w, e)]


def boxes_meet(a: list[float], b: list[float]) -> bool:
    return (
        a[1] <= b[3]
        and b[1] <= a[3]
        and any(
            a0 <= b1 and b0 <= a1
            for a0, a1 in x_intervals(a)
            for b0, b1 in x_intervals(b)
        )
    )


def matches(q: ic.Query, attrs: dict[str, Any]) -> bool:
    match q:
        case ic.Intersects(_, bbox):
            box = attrs.get("bbox")
            return isinstance(box, list) and boxes_meet(box, list(bbox))
        case ic.Eq(_, v):
            return bool(attrs["cloud"] == v)
        case ic.Range(_, lo, hi):
            c = attrs["cloud"]
            return (lo is None or lo <= c) and (hi is None or c < hi)
        case ic.And(items):
            return all(matches(i, attrs) for i in items)
        case ic.Or(items):
            return any(matches(i, attrs) for i in items)
    raise AssertionError(q)


def node_key_order(paths: list[str]) -> list[str]:
    # all items are at the same depth, where node-key order is segment by segment
    return sorted(paths, key=lambda p: p.split("/"))


@dataclass
class Items:
    repo: ic.Repository
    attrs: dict[str, dict[str, Any]] = field(default_factory=dict)
    rng: np.random.Generator = field(default_factory=lambda: np.random.default_rng(22))

    def random_attrs(self) -> dict[str, Any]:
        cloud = int(self.rng.integers(0, 101))
        kind = int(self.rng.integers(0, 30))
        if kind == 0:
            return {"cloud": cloud}
        if kind == 1:
            return {"cloud": cloud, "bbox": "nowhere"}
        x = float(self.rng.uniform(-180, 180))
        y = float(self.rng.uniform(-85, 80))
        w = float(self.rng.uniform(0, 40 if kind < 5 else 3))
        h = float(self.rng.uniform(0, 5))
        east = x + w - 360 if x + w > 180 else x + w
        return {"cloud": cloud, "bbox": [x, y, east, y + h]}

    def write(self, session: ic.Session, path: str, attrs: dict[str, Any]) -> None:
        group = zarr.open_group(session.store, path=path.lstrip("/"), mode="a")
        group.attrs.put(attrs)
        self.attrs[path] = attrs

    def delete(self, session: ic.Session, path: str) -> None:
        parent, name = path.rsplit("/", 1)
        del zarr.open_group(session.store, path=parent.lstrip("/"), mode="r+")[name]
        del self.attrs[path]

    def oracle(self, q: ic.Query) -> list[str]:
        return node_key_order([p for p, a in self.attrs.items() if matches(q, a)])


def create_indexes(session: ic.Session) -> None:
    session.create_index(
        "bbox", "int64", "/bbox", where=WHERE, transforms=[{"xz2": {"levels": 18}}]
    )
    session.create_index("cloud", "int64", "/cloud", where=WHERE)


@pytest.fixture(scope="module")
def items() -> Items:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    it = Items(repo)
    per_commit = N_ITEMS // N_COMMITS
    for c in range(N_COMMITS):
        session = repo.writable_session("main")
        for i in range(c * per_commit, (c + 1) * per_commit):
            it.write(session, item_path(i), it.random_attrs())
        if c == 0:
            it.write(session, WRAPPING_ITEM, {"cloud": 42, "bbox": WRAPPING_BOX})
        if c == 1:
            create_indexes(session)
        if c >= 2:
            # updates and deletes after the indexes exist: index deltas
            live = sorted(p for p in it.attrs if p != WRAPPING_ITEM)
            for path in live[c * 13 : c * 13 + 20]:
                it.write(session, path, it.random_attrs())
            for path in live[c * 31 : c * 31 + 10]:
                it.delete(session, path)
        session.commit(f"commit {c}")
    return it


EUROPE = ic.Intersects("bbox", [-10.0, 35.0, 30.0, 60.0])
ANTIMERIDIAN = ic.Intersects("bbox", (170.0, -10.0, -170.0, 10.0))

QUERIES: list[ic.Query] = [
    EUROPE,
    ANTIMERIDIAN,
    ic.Intersects("bbox", [-180, -90, 180, 90]),
    ic.Intersects("bbox", [176.0, 0.0, 178.0, 1.0]),
    ic.Intersects("bbox", [-178.0, -1.0, -177.0, 0.0]),
    ic.Intersects("bbox", [0.0, 0.0, 0.0, 0.0]),
    EUROPE & ic.Range("cloud", 0, 50),
    ic.Range("cloud", 10, 20) & ic.Intersects("bbox", [-120, -60, 120, 60]),
    EUROPE | ic.Eq("cloud", 7),
    ANTIMERIDIAN | ic.Range("cloud", 98, None),
    (EUROPE | ANTIMERIDIAN) & ic.Range("cloud", 20, 80),
]


@pytest.mark.parametrize("q", QUERIES, ids=str)
def test_intersects_matches_oracle(items: Items, q: ic.Query) -> None:
    session = items.repo.readonly_session("main")
    expected = items.oracle(q)
    assert session.query(q) == expected
    assert session.query(q, "count") == len(expected)
    records = session.query(q, "records")
    assert [p for p, _ in records] == expected
    for path, doc in records:
        assert doc["attributes"] == items.attrs[path]
    assert session.query(q, limit=3) == expected[:3]
    assert asyncio.run(session.query_async(q, "count")) == len(expected)

    # paging with `after`: the count starts after it too
    paged: list[str] = []
    after = None
    while page := session.query(q, limit=7, after=after):
        paged.extend(page)
        after = page[-1]
    assert paged == expected
    if expected:
        mid = len(expected) // 2
        assert session.query(q, "count", after=expected[mid]) == len(expected) - mid - 1
        assert session.query(q, "records", limit=2, after=expected[mid]) == [
            (p, doc) for p, doc in records[mid + 1 : mid + 3]
        ]
        assert (
            asyncio.run(session.query_async(q, limit=2, after=expected[mid]))
            == expected[mid + 1 : mid + 3]
        )


def test_wrapping_box_found_from_either_side(items: Items) -> None:
    session = items.repo.readonly_session("main")
    for bbox in ([176, 0, 177, 1], [-176, 0, -175, 1], [170, -10, -170, 10]):
        assert WRAPPING_ITEM in session.query(ic.Intersects("bbox", bbox))
    assert WRAPPING_ITEM not in session.query(ic.Intersects("bbox", [-170, 0, 170, 1]))


def test_random_queries(items: Items) -> None:
    session = items.repo.readonly_session("main")
    rng = np.random.default_rng(5)
    for _ in range(30):
        x = float(rng.uniform(-180, 180))
        y = float(rng.uniform(-90, 80))
        w = float(rng.uniform(0, 60))
        east = x + w - 360 if x + w > 180 else x + w
        q = ic.Intersects("bbox", [x, y, east, y + float(rng.uniform(0, 20))])
        assert session.query(q) == items.oracle(q)


def test_spatial_query_errors(items: Items) -> None:
    session = items.repo.readonly_session("main")
    with pytest.raises(ic.IcechunkError, match="intersects"):
        session.query(ic.Eq("bbox", 3))
    with pytest.raises(ic.IcechunkError, match="intersects"):
        session.query(ic.Range("bbox", 0, 10))
    with pytest.raises(ic.IcechunkError, match="xz2"):
        session.query(ic.Intersects("cloud", [0, 0, 1, 1]))
    with pytest.raises(ic.IcechunkError, match="bbox"):
        session.query(ic.Intersects("bbox", [0, 1, 1, 0]))


def test_xz2_definition(items: Items) -> None:
    session = items.repo.readonly_session("main")
    (bbox,) = [d for d in session.list_indexes() if d.name == "bbox"]
    assert bbox.value_type == "int64"
    assert bbox.transforms == [
        {"xz2": {"levels": 18, "extent": [-180.0, -90.0, 180.0, 90.0]}}
    ]
    writable = items.repo.writable_session("main")
    bad_transforms: list[list[dict[str, Any]]] = [
        [{"xz2": {"levels": 0}}],
        [{"xz2": {"levels": 32}}],
        [{"xz2": {"extent": [0, 0, 0, 1]}}],
        [{"xz2": {}}, {"round": "floor"}],
    ]
    for transforms in bad_transforms:
        with pytest.raises(ic.IcechunkError):
            writable.create_index("bad", "int64", "/bbox", transforms=transforms)
    with pytest.raises(ic.IcechunkError):
        writable.create_index("bad", "float64", "/bbox", transforms=[{"xz2": {}}])
    with pytest.raises(ic.IcechunkError):
        writable.create_index("bad", "int64", "/bbox", transforms=[{"xz2": {"lvl": 3}}])


def test_strict_xz2_index() -> None:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    nodes: list[tuple[str, dict[str, Any]]] = [
        ("/a", {"bbox": [0, 0, 1, 1]}),
        ("/b", {"bbox": {"type": "Point", "coordinates": [5, 5]}}),
        ("/c", {}),
    ]
    for path, attrs in nodes:
        zarr.open_group(session.store, path=path.lstrip("/"), mode="a").attrs.update(
            attrs
        )
    session.create_index(
        "bbox", "int64", "/bbox", where=WHERE, transforms=[{"xz2": {}}], strict=True
    )
    session.commit("strict")
    session = repo.readonly_session("main")
    assert session.query(ic.Intersects("bbox", [4, 4, 6, 6])) == ["/b"]
    session = repo.writable_session("main")
    zarr.open_group(session.store, path="d", mode="a").attrs["bbox"] = [1, 2, 3]
    with pytest.raises(ic.IcechunkError, match="bbox"):
        session.commit("bad box")


def test_queries_are_not_trivial(items: Items) -> None:
    sizes = [len(items.oracle(q)) for q in QUERIES]
    assert sum(1 for n in sizes if n > 0) >= 9, sizes
    assert sizes[2] == sum(isinstance(a.get("bbox"), list) for a in items.attrs.values())
