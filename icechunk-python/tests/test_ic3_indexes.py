"""Index definitions, queries and compaction on spec version 3 repositories."""

import asyncio
import datetime
import json
import subprocess
import sys
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pytest

import icechunk as ic
import xarray as xr
import zarr
from icechunk.query import definition_from_json, to_wire
from icechunk.xarray import to_icechunk
from tests.conftest import Permission
from zarr.core.buffer import default_buffer_prototype

UTC = datetime.UTC
N_GRANULES = 300
N_COMMITS = 5
# array_chunk_iterator kind of native chunks (ChunkType.native)
NATIVE_KIND = 1
INDEX_WHERE = {"and": [{"node_type": "group"}, {"path_glob": "/2025/*/*/*"}]}


def granule_path(i: int) -> str:
    return f"/2025/07/{1 + i % 28:02}/G{i:04}"


def granule_attrs(i: int, cloud: int) -> dict[str, Any]:
    return {
        "datetime": f"2025-07-{1 + i % 28:02}T{i % 24:02}:{(i * 7) % 60:02}:00Z",
        "tile": f"T{i % 20:02}",
        "cloud": cloud,
    }


def parse_dt(s: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(s)


def node_key_order(paths: list[str]) -> list[str]:
    # all granules are at the same depth, where node-key order is segment by segment
    return sorted(paths, key=lambda p: p.split("/"))


@dataclass
class Granules:
    repo: ic.Repository
    attrs: dict[str, dict[str, Any]] = field(default_factory=dict)
    rng: np.random.Generator = field(default_factory=lambda: np.random.default_rng(7))

    def write(self, session: ic.Session, i: int) -> None:
        path = granule_path(i)
        attrs = granule_attrs(i, int(self.rng.integers(0, 101)))
        group = zarr.open_group(session.store, path=path.lstrip("/"), mode="a")
        group.attrs.update(attrs)
        self.attrs[path] = attrs

    def update_cloud(self, session: ic.Session, path: str) -> None:
        cloud = (self.attrs[path]["cloud"] + 1 + int(self.rng.integers(0, 100))) % 101
        zarr.open_group(session.store, path=path.lstrip("/"), mode="r+").attrs[
            "cloud"
        ] = cloud
        self.attrs[path] = {**self.attrs[path], "cloud": cloud}

    def delete(self, session: ic.Session, path: str) -> None:
        parent, name = path.rsplit("/", 1)
        del zarr.open_group(session.store, path=parent.lstrip("/"), mode="r+")[name]
        del self.attrs[path]


def create_granule_indexes(session: ic.Session) -> None:
    session.create_index(
        "datetime", "timestamp", "/datetime", where=INDEX_WHERE, strict=True
    )
    session.create_index("tile", "string", "/tile", where=INDEX_WHERE)
    session.create_index("cloud", "int64", "/cloud", where=INDEX_WHERE)


@pytest.fixture
def granules() -> Granules:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    g = Granules(repo)
    per_commit = N_GRANULES // N_COMMITS
    for c in range(N_COMMITS):
        session = repo.writable_session("main")
        for i in range(c * per_commit, (c + 1) * per_commit):
            g.write(session, i)
        if c == 2:
            create_granule_indexes(session)
        if c >= 3:
            for path in sorted(g.attrs)[c * 7 : c * 7 + 5]:
                g.update_cloud(session, path)
            g.delete(session, sorted(g.attrs)[c * 11])
        session.commit(f"commit {c}")
    return g


def matches(q: ic.Query, attrs: dict[str, Any]) -> bool:
    def value(index: str, v: Any) -> Any:
        if index == "datetime":
            return v if isinstance(v, datetime.datetime) else parse_dt(v)
        return v

    match q:
        case ic.Eq(index, v):
            return bool(value(index, attrs[index]) == value(index, v))
        case ic.Range(index, lo, hi, lo_inclusive, hi_inclusive):
            x = value(index, attrs[index])
            lo_ok = lo is None or bool(
                value(index, lo) <= x if lo_inclusive else value(index, lo) < x
            )
            hi_ok = hi is None or bool(
                x <= value(index, hi) if hi_inclusive else x < value(index, hi)
            )
            return lo_ok and hi_ok
        case ic.And(items):
            return all(matches(i, attrs) for i in items)
        case ic.Or(items):
            return any(matches(i, attrs) for i in items)
    raise AssertionError(q)


def oracle(g: Granules, q: ic.Query) -> list[str]:
    return node_key_order([p for p, a in g.attrs.items() if matches(q, a)])


QUERIES: list[ic.Query] = [
    ic.Eq("tile", "T03"),
    ic.Eq("cloud", 42),
    ic.Range("cloud", lo=20, hi=50),
    ic.Range("cloud", hi=10),
    ic.Range("cloud", lo=95),
    ic.Range(
        "datetime",
        lo=datetime.datetime(2025, 7, 10, tzinfo=UTC),
        hi=datetime.datetime(2025, 7, 20, tzinfo=UTC),
    ),
    ic.Range("datetime", lo=datetime.datetime(2025, 7, 25, 6, 30, tzinfo=UTC)),
    ic.Eq("tile", "T03") & ic.Range("cloud", hi=50),
    ic.Eq("tile", "T01") | ic.Eq("tile", "T02"),
    (ic.Eq("tile", "T05") | ic.Eq("tile", "T06"))
    & ic.Range("datetime", hi=datetime.datetime(2025, 7, 15, tzinfo=UTC))
    & ic.Range("cloud", lo=30),
    ic.Eq("tile", "T01") & ic.Eq("tile", "T02"),
    ic.Eq("tile", "nope"),
]


def check_queries(g: Granules, session: ic.Session) -> None:
    for q in QUERIES:
        expected = oracle(g, q)
        assert session.query(q) == expected, q
        assert session.query(q, output="paths") == expected, q
        assert session.query(q, output="count") == len(expected), q
        records = session.query(q, output="records")
        assert [p for p, _ in records] == expected, q
        for path, doc in records:
            assert doc["node_type"] == "group"
            assert doc["attributes"] == g.attrs[path]


def test_queries_match_brute_force(granules: Granules) -> None:
    session = granules.repo.readonly_session("main")
    assert len(granules.attrs) == N_GRANULES - 2
    check_queries(granules, session)


def test_query_limit(granules: Granules) -> None:
    session = granules.repo.readonly_session("main")
    q = ic.Range("cloud", lo=0)
    expected = oracle(granules, q)
    assert len(expected) > 7
    assert session.query(q, limit=7) == expected[:7]
    assert [p for p, _ in session.query(q, output="records", limit=7)] == expected[:7]
    assert session.query(q, output="count", limit=7) == len(expected)


def test_query_values(granules: Granules) -> None:
    session = granules.repo.readonly_session("main")
    lo, hi = datetime.date(2025, 7, 10), datetime.date(2025, 7, 20)
    as_dates = session.query(ic.Range("datetime", lo=lo, hi=hi))
    assert as_dates == session.query(
        ic.Range("datetime", lo=lo.isoformat() + "T00:00:00Z", hi="2025-07-20T00:00:00Z")
    )
    assert session.query(ic.Eq("cloud", np.int64(42))) == oracle(
        granules, ic.Eq("cloud", 42)
    )
    with pytest.raises(ic.IcechunkError):
        session.query(ic.Eq("cloud", "not a number"))
    with pytest.raises(ic.InvalidInputError, match="unknown index") as excinfo:
        session.query(ic.Eq("unknown", 1))
    assert excinfo.value.kind == ic.ErrorKind.INVALID_QUERY
    with pytest.raises(ValueError):
        session.query(ic.Eq("tile", "T01"), output="nope")  # type: ignore[call-overload]


def test_range_flags_query(granules: Granules) -> None:
    session = granules.repo.readonly_session("main")
    q = ic.Range("cloud", lo=20, hi=50, lo_inclusive=False, hi_inclusive=True)
    expected = oracle(granules, q)
    assert expected
    assert expected != oracle(granules, ic.Range("cloud", lo=20, hi=50))
    assert session.query(q) == expected


def test_query_rejects_arrow_literal(granules: Granules) -> None:
    pl = pytest.importorskip("polars")
    session = granules.repo.readonly_session("main")
    with pytest.raises(TypeError, match="index_table"):
        session.query(ic.Eq("tile", pl.Series(["T03"])))


def test_query_classes() -> None:
    a, b, c = ic.Eq("x", 1), ic.Range("y", lo=2), ic.Eq("z", "w")
    assert a & b & c == ic.And((a, b, c))
    assert a | b | c == ic.Or((a, b, c))
    assert (a | b) & c == ic.And((ic.Or((a, b)), c))
    naive = datetime.datetime(2025, 7, 1, 12, 30)  # noqa: DTZ001
    assert ic.Range("t", hi=naive).to_json() == {
        "range": {"index": "t", "hi": "2025-07-01T12:30:00"}
    }
    open_flags = ic.Range("t", lo_inclusive=False, hi_inclusive=True)
    assert open_flags.to_json() == {"range": {"index": "t"}}
    assert ic.Eq("t", datetime.date(2025, 7, 1)).to_json() == {
        "eq": {"index": "t", "value": "2025-07-01"}
    }
    assert ((a | b) & c).to_json() == {
        "and": [
            {
                "or": [
                    {"eq": {"index": "x", "value": 1}},
                    {"range": {"index": "y", "lo": 2}},
                ]
            },
            {"eq": {"index": "z", "value": "w"}},
        ]
    }
    assert ic.Missing("x").to_json() == {"missing": {"index": "x"}}
    assert (ic.Missing("x") | a).to_json() == {
        "or": [{"missing": {"index": "x"}}, {"eq": {"index": "x", "value": 1}}]
    }


def test_list_rename_drop_indexes(granules: Granules) -> None:
    repo = granules.repo
    defs = repo.readonly_session("main").list_indexes()
    assert [d.name for d in defs] == ["datetime", "tile", "cloud"]
    datetime_def, tile_def, cloud_def = defs
    assert datetime_def == ic.IndexDefinition(
        id=datetime_def.id,
        name="datetime",
        value_type="timestamp",
        selector="/datetime",
        where=INDEX_WHERE,
        transforms=[],
        strict=True,
    )
    assert isinstance(cloud_def, ic.IndexDefinition)
    assert (cloud_def.value_type, cloud_def.selector, cloud_def.strict) == (
        "int64",
        "/cloud",
        False,
    )
    assert len({d.id for d in defs}) == 3

    session = repo.writable_session("main")
    session.rename_index("tile", "mgrs")
    session.drop_index("cloud")
    session.commit("rename and drop", allow_empty=True)

    session = repo.readonly_session("main")
    renamed = {d.name: d for d in session.list_indexes()}
    assert set(renamed) == {"datetime", "mgrs"}
    assert renamed["mgrs"].id == tile_def.id
    assert session.query(ic.Eq("mgrs", "T03")) == oracle(granules, ic.Eq("tile", "T03"))
    with pytest.raises(ic.IcechunkError):
        session.query(ic.Eq("tile", "T03"))
    with pytest.raises(ic.IcechunkError):
        session.query(ic.Eq("cloud", 3), output="count")


@pytest.fixture
def repo() -> ic.Repository:
    return ic.Repository.create(ic.in_memory_storage(), spec_version=3)


def test_kind_defaults_to_btree(repo: ic.Repository) -> None:
    session = repo.writable_session("main")
    session.create_index("cloud", "int64", "/cloud")
    session.create_index("tile", "string", "/tile", kind="btree")
    session.commit("indexes")
    defs = {d.name: d for d in repo.readonly_session("main").list_indexes()}
    assert isinstance(defs["cloud"], ic.IndexDefinition)
    assert defs["cloud"].kind == "btree"
    assert defs["tile"].kind == "btree"


def test_missing_values(repo: ic.Repository) -> None:
    where = {"path_glob": "/img/*"}
    session = repo.writable_session("main")
    for name, attrs in [("a", {"version": 3}), ("b", {}), ("c", {"version": 4})]:
        zarr.open_group(session.store, path=f"img/{name}", mode="a").attrs.update(attrs)
    session.create_index(
        "version", "int64", "/version", where=where, strict=True, index_missing=True
    )
    session.create_index("plain", "int64", "/version", where=where)
    session.commit("images")

    session = repo.readonly_session("main")
    defs = {d.name: d for d in session.list_indexes()}
    assert isinstance(defs["version"], ic.IndexDefinition)
    assert isinstance(defs["plain"], ic.IndexDefinition)
    assert defs["version"].index_missing
    assert not defs["plain"].index_missing

    todo = ic.Missing("version") | ic.Range("version", hi=4)
    assert session.query(ic.Missing("version")) == ["/img/b"]
    assert session.query(ic.Range("version")) == ["/img/a", "/img/c"]
    assert session.query(todo) == ["/img/a", "/img/b"]
    assert session.query(todo, output="count") == 2
    with pytest.raises(ic.IcechunkError):
        session.query(ic.Missing("plain"))

    session = repo.writable_session("main")
    zarr.open_group(session.store, path="img/b", mode="r+").attrs["version"] = 4
    session.commit("process b")
    session = repo.readonly_session("main")
    assert session.query(todo) == ["/img/a"]
    assert session.query(ic.Missing("version"), output="count") == 0


def test_strict_index_violation_is_invalid_input(repo: ic.Repository) -> None:
    session = repo.writable_session("main")
    session.create_index("version", "int64", "/version", strict=True)
    session.commit("index")
    session = repo.writable_session("main")
    zarr.open_group(session.store, path="g", mode="a").attrs["version"] = "three"
    with pytest.raises(ic.InvalidInputError, match="strict index") as excinfo:
        session.commit("not an int")
    assert excinfo.value.kind == ic.ErrorKind.STRICT_INDEX_VIOLATION


def test_undecodable_index_definition_is_invalid_input(repo: ic.Repository) -> None:
    session = repo.writable_session("main")
    with pytest.raises(ic.InvalidInputError) as excinfo:
        session.create_index("bad", "int64", "/x", where={"whree": 1})
    assert excinfo.value.kind == ic.ErrorKind.INVALID_INDEX_OPERATION


def test_index_missing_needs_where(repo: ic.Repository) -> None:
    session = repo.writable_session("main")
    with pytest.raises(
        ic.InvalidInputError, match="index_missing needs a where"
    ) as excinfo:
        session.create_index("version", "int64", "/version", index_missing=True)
        session.commit("no where", allow_empty=True)
    assert excinfo.value.kind == ic.ErrorKind.INVALID_INDEX_OPERATION


def test_unknown_kind_is_rejected(repo: ic.Repository) -> None:
    session = repo.writable_session("main")
    with pytest.raises(ic.IcechunkError, match="ivf_rq"):
        session.create_index("emb", "int64", "/emb", kind="ivf_rq")  # type: ignore[arg-type]


def test_unsupported_listing_from_json() -> None:
    d = definition_from_json(
        "00ff",
        {
            "name": "emb",
            "kind": "ivf_rq",
            "kind_version": 7,
            "unsupported": True,
            "reason": "unknown kind",
            "definition": "{}",
        },
    )
    assert d == ic.UnsupportedIndex(
        id="00ff",
        name="emb",
        kind="ivf_rq",
        kind_version=7,
        definition="{}",
        reason="unknown kind",
    )


def test_definition_from_json_without_kind_is_btree() -> None:
    d = definition_from_json(
        "00ff",
        {"name": "c", "value_type": "int64", "pipeline": {"selector": {"attr": "/c"}}},
    )
    assert isinstance(d, ic.IndexDefinition)
    assert d.kind == "btree"


def test_index_stats(granules: Granules) -> None:
    session = granules.repo.readonly_session("main")
    defs = {d.name: d for d in session.list_indexes()}
    stats = session.index_stats()
    assert set(stats) == {"indexes"}
    for index in stats["indexes"]:
        assert set(index) == {
            "id",
            "name",
            "kind",
            "kind_version",
            "unsupported",
            "value_type",
            "entries",
            "height",
            "objects",
            "stored_bytes",
            "deltas",
        }
        d = defs[index["name"]]
        assert isinstance(d, ic.IndexDefinition)
        assert (index["id"], index["kind"], index["kind_version"]) == (d.id, "btree", 1)
        assert (index["unsupported"], index["value_type"]) == (False, d.value_type)
        assert index["entries"] > 0
        assert index["deltas"]
        for delta in index["deltas"]:
            assert set(delta) == {
                "id",
                "tier",
                "puts",
                "tombstones",
                "entries",
                "height",
                "objects",
                "stored_bytes",
            }


def test_index_transforms_and_meta_selector() -> None:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    session.create_index(
        "cover", "int64", "/eo:cloud_cover", transforms=[{"round": "floor"}]
    )
    session.create_index(
        "taken",
        "timestamp",
        "/taken",
        transforms=[{"parse_timestamp": "%Y%jT%H%M%S"}, {"assume_tz": "+00:00"}],
    )
    session.create_index(
        "dtype", "string", {"meta": "dtype"}, where={"node_type": "array"}
    )
    root = zarr.open_group(session.store, mode="a")
    root.create_group("a").attrs.update(
        {"eo:cloud_cover": 10.7, "taken": "2025196T103000"}
    )
    root.create_group("b").attrs.update({"eo:cloud_cover": 11.2})
    root.create_array("x", shape=(2,), dtype="uint8")
    session.commit("one")

    session = repo.readonly_session("main")
    assert session.query(ic.Eq("cover", 10)) == ["/a"]
    assert session.query(ic.Range("cover", lo=11)) == ["/b"]
    taken = datetime.datetime(2025, 7, 15, 10, 30, tzinfo=UTC)
    assert session.query(ic.Eq("taken", taken)) == ["/a"]
    assert session.query(ic.Eq("dtype", "uint8")) == ["/x"]
    by_name = {
        d.name: d for d in session.list_indexes() if isinstance(d, ic.IndexDefinition)
    }
    assert set(by_name) == {"cover", "taken", "dtype"}
    assert by_name["dtype"].selector == {"meta": "dtype"}
    assert by_name["taken"].transforms == [
        {"parse_timestamp": "%Y%jT%H%M%S"},
        {"assume_tz": "+00:00"},
    ]

    session = repo.writable_session("main")
    with pytest.raises(ic.IcechunkError):
        session.create_index("cover", "int64", "/x")
    with pytest.raises(ic.IcechunkError):
        session.create_index("bad", "int64", "/x", where={"whree": 1})
    with pytest.raises(ic.IcechunkError):
        session.create_index("bad", "string", "/x", transforms=[{"round": "floor"}])


def test_compaction_keeps_answers(granules: Granules) -> None:
    repo = granules.repo
    paths = sorted(granules.attrs)

    def deltas(stats: dict[str, Any]) -> list[dict[str, Any]]:
        return [d for i in stats["indexes"] for d in i["deltas"]]

    def top_tier(stats: dict[str, Any]) -> int:
        return max((d["tier"] for d in deltas(stats)), default=-1)

    assert repo.compact_indexes("main", scope="top_tier") is None
    with pytest.raises(ValueError):
        repo.compact_indexes("main", scope="lower")  # type: ignore[arg-type]
    with pytest.raises(ic.InvalidInputError, match="unknown index") as excinfo:
        repo.compact_indexes("main", indexes=["nope"])
    assert excinfo.value.kind == ic.ErrorKind.INVALID_INDEX_OPERATION
    commits = 0
    # default Ic3Config: 10 deltas per tier, 3 tiers, so the top tier needs ~100 commits
    while top_tier(repo.readonly_session("main").index_stats()) < 2:
        assert commits < 150
        session = repo.writable_session("main")
        granules.update_cloud(session, paths[commits % len(paths)])
        session.commit(f"update {commits}")
        commits += 1
    # reaching the top tier consumed the lower tiers; refill them
    for extra in range(2):
        session = repo.writable_session("main")
        granules.update_cloud(session, paths[extra])
        session.commit(f"extra {extra}")

    session = repo.readonly_session("main")
    check_queries(granules, session)
    before = session.index_stats()
    assert {i["name"] for i in before["indexes"]} == {"datetime", "tile", "cloud"}
    tip = session.snapshot_id

    snapshot = repo.compact_indexes("main", scope="top_tier")
    assert snapshot is not None
    ancestry = list(repo.ancestry(branch="main"))
    assert (ancestry[0].id, ancestry[1].id) == (snapshot, tip)

    session = repo.readonly_session("main")
    after = session.index_stats()
    assert top_tier(after) < 2
    assert 0 < len(deltas(after)) < len(deltas(before))
    # only cloud, the index the updates touch, has deltas in the top tier
    entries = {i["name"]: i["entries"] for i in after["indexes"]}
    assert entries["cloud"] == len(granules.attrs)
    assert [i for i in after["indexes"] if i["name"] != "cloud"] == [
        i for i in before["indexes"] if i["name"] != "cloud"
    ]
    check_queries(granules, session)
    assert repo.compact_indexes("main", scope="top_tier") is None

    snapshot_all = repo.compact_indexes("main")
    assert snapshot_all is not None
    ancestry = list(repo.ancestry(branch="main"))
    assert (ancestry[0].id, ancestry[1].id) == (snapshot_all, snapshot)
    session = repo.readonly_session("main")
    stats = session.index_stats()
    assert deltas(stats) == []
    assert all(i["entries"] == len(granules.attrs) for i in stats["indexes"])
    check_queries(granules, session)
    assert repo.compact_indexes("main") is None


def test_compaction_of_selected_indexes(granules: Granules) -> None:
    repo = granules.repo

    def deltas(session: ic.Session) -> dict[str, int]:
        return {i["name"]: len(i["deltas"]) for i in session.index_stats()["indexes"]}

    def others(counts: dict[str, int]) -> dict[str, int]:
        return {name: n for name, n in counts.items() if name != "tile"}

    before = deltas(repo.readonly_session("main"))
    assert before["tile"] > 0
    with pytest.raises(ic.IcechunkError, match="nope"):
        repo.compact_indexes("main", indexes=["tile", "nope"])
    assert repo.compact_indexes("main", indexes=[]) is None

    assert repo.compact_indexes("main", indexes=("tile",)) is not None
    session = repo.readonly_session("main")
    after = deltas(session)
    assert after["tile"] == 0
    assert others(after) == others(before)
    check_queries(granules, session)
    assert repo.compact_indexes("main", indexes=["tile"]) is None


async def test_async_variants(granules: Granules) -> None:
    repo = granules.repo
    session = repo.readonly_session("main")
    q = ic.Eq("tile", "T07")
    assert await session.query_async(q) == oracle(granules, q)
    assert await session.query_async(q, output="count") == len(oracle(granules, q))
    records = await session.query_async(q, output="records", limit=2)
    assert [p for p, _ in records] == oracle(granules, q)[:2]
    assert [d.name for d in await session.list_indexes_async()] == [
        d.name for d in session.list_indexes()
    ]
    assert await session.index_stats_async() == session.index_stats()
    assert await repo.compact_indexes_async("main", scope="top_tier") is None
    assert await repo.compact_indexes_async("main") is not None
    assert await repo.compact_indexes_async("main") is None
    session = repo.readonly_session("main")
    assert all(i["deltas"] == [] for i in session.index_stats()["indexes"])
    assert session.query(q) == oracle(granules, q)

    w = repo.writable_session("main")
    await w.create_index_async("tile2", "string", "/tile", where=INDEX_WHERE)
    await w.rename_index_async("tile", "mgrs")
    await w.drop_index_async("cloud")
    await w.commit_async("index ops", allow_empty=True)
    names = [d.name for d in repo.readonly_session("main").list_indexes()]
    assert sorted(names) == ["datetime", "mgrs", "tile2"]
    assert repo.readonly_session("main").query(ic.Eq("tile2", "T07")) == oracle(
        granules, q
    )


def index_rows(g: Granules, name: str) -> list[tuple[Any, str]]:
    def value(v: Any) -> Any:
        return parse_dt(v) if name == "datetime" else v

    rows = [(value(a[name]), p) for p, a in g.attrs.items()]
    return sorted(rows, key=lambda r: (r[0], r[1].split("/")))


@pytest.mark.parametrize("name", ["tile", "cloud", "datetime"])
def test_index_table_rows(granules: Granules, name: str) -> None:
    pl = pytest.importorskip("polars")
    session = granules.repo.readonly_session("main")
    assert pl.DataFrame(session.index_table(name)).rows() == index_rows(granules, name)


def test_index_table_batches(granules: Granules) -> None:
    pl = pytest.importorskip("polars")
    session = granules.repo.readonly_session("main")
    table = session.index_table("tile")
    full = pl.DataFrame(table)
    for _ in range(2):
        parts = [pl.DataFrame(b) for b in table._batches()]
        assert parts
        assert pl.concat(parts).rows() == full.rows()


# (index, where with `lit` for a literal, kept value, a value the rows hold)
WHERE_CASES: list[tuple[str, Any, Any, Any]] = [
    (
        "cloud",
        lambda lit: ic.Range("cloud", lit(20), lit(50), False, True),
        lambda v: 20 < v <= 50,
        50,
    ),
    (
        "cloud",
        lambda lit: ic.Range("cloud", lit(50), lit(50), False, True),
        lambda v: False,
        None,
    ),
    ("cloud", lambda lit: ic.Range("cloud", lo=lit(20)), lambda v: v >= 20, 20),
    ("cloud", lambda lit: ic.Range("cloud", hi=lit(50)), lambda v: v < 50, 49),
    ("cloud", lambda lit: ic.Range("cloud"), lambda v: True, 20),
    (
        "cloud",
        lambda lit: ic.Range("cloud", lo=20, hi=50) | ic.Eq("cloud", 90),
        lambda v: 20 <= v < 50 or v == 90,
        90,
    ),
    ("tile", lambda lit: ic.Eq("tile", lit("T03")), lambda v: v == "T03", "T03"),
]


@pytest.mark.parametrize(
    ("index", "where", "keep", "held"),
    WHERE_CASES,
    ids=["flags", "flags-empty", "lo", "hi", "open", "or", "arrow-eq"],
)
def test_index_table_where(
    granules: Granules, index: str, where: Any, keep: Any, held: Any
) -> None:
    pl = pytest.importorskip("polars")
    session = granules.repo.readonly_session("main")
    table = session.index_table(index, where=where(lambda x: pl.Series([x])))
    expected = [r for r in index_rows(granules, index) if keep(r[0])]
    assert held is None or any(v == held for v, _ in expected)
    assert pl.DataFrame(table).rows() == expected
    if not expected:
        assert list(table._batches()) == []


def test_index_table_where_invalid_json(granules: Granules) -> None:
    session = granules.repo.readonly_session("main")
    with pytest.raises(ic.InvalidInputError, match="where"):
        session._session.index_table("cloud", "{")


@pytest.mark.parametrize(
    "rows",
    [["T03", "T04"], [], [None], "enum"],
    ids=["two", "empty", "null", "enum"],
)
def test_arrow_literal_errors(granules: Granules, rows: Any) -> None:
    pl = pytest.importorskip("polars")
    session = granules.repo.readonly_session("main")
    if rows == "enum":
        literal = pl.Series(["T03"], dtype=pl.Enum(["T03"]))
    else:
        literal = pl.Series(rows, dtype=pl.String)
    with pytest.raises(ic.IcechunkError, match="Arrow literal"):
        session.index_table("tile", where=ic.Eq("tile", literal))


def test_arrow_literal_two_chunks(granules: Granules) -> None:
    pl = pytest.importorskip("polars")
    session = granules.repo.readonly_session("main")
    literal = pl.concat([pl.Series(["T03"]), pl.Series(["T04"])], rechunk=False)
    assert literal.n_chunks() == 2
    with pytest.raises(ic.IcechunkError, match="Arrow literal"):
        session.index_table("tile", where=ic.Eq("tile", literal))
    one = pl.concat([pl.Series(["T03"]), pl.Series([], dtype=pl.String)], rechunk=False)
    assert pl.DataFrame(session.index_table("tile", where=ic.Eq("tile", one))).rows() == [
        r for r in index_rows(granules, "tile") if r[0] == "T03"
    ]


def test_arrow_literal_read_stops_at_second_row(granules: Granules) -> None:
    pa = pytest.importorskip("pyarrow")
    session = granules.repo.readonly_session("main")
    pulled: list[int] = []

    def batches() -> Iterator[Any]:
        for i in range(100):
            pulled.append(i)
            yield pa.record_batch({"v": ["T03"]})

    literal = pa.RecordBatchReader.from_batches(pa.schema({"v": pa.string()}), batches())
    with pytest.raises(ic.IcechunkError, match="Arrow literal"):
        session.index_table("tile", where=ic.Eq("tile", literal))
    assert len(pulled) == 2


class StreamStub:
    def __arrow_c_stream__(self) -> None: ...


def test_to_wire() -> None:
    lit = StreamStub()
    q = ic.Range("x", lo=lit, hi=lit, hi_inclusive=True) | ic.Eq("y", 2)
    query_json, literals = to_wire(q)
    assert json.loads(query_json) == {
        "or": [
            {
                "range": {
                    "index": "x",
                    "lo": {"arrow": 0},
                    "hi": {"arrow": 1},
                    "hi_inclusive": True,
                }
            },
            {"eq": {"index": "y", "value": 2}},
        ]
    }
    assert literals == [lit, lit]
    assert to_wire(ic.Eq("y", 2)) == ('{"eq": {"index": "y", "value": 2}}', [])


def test_index_table_duckdb_join(granules: Granules) -> None:
    duckdb = pytest.importorskip("duckdb")
    pd = pytest.importorskip("pandas")
    my_df = pd.DataFrame({"tile": ["T03", "T05"], "label": ["a", "b"]})  # noqa: F841
    t = granules.repo.readonly_session("main").index_table("tile")  # noqa: F841
    labels = {"T03": "a", "T05": "b"}
    expected = sorted(
        (
            (labels[a["tile"]], p)
            for p, a in granules.attrs.items()
            if a["tile"] in labels
        ),
        key=lambda r: r[1],
    )
    got = duckdb.sql(
        "SELECT d.label, t.path FROM my_df d JOIN t ON d.tile = t.value ORDER BY t.path"
    ).fetchall()
    assert got == expected


def test_index_table_empty(granules: Granules) -> None:
    duckdb = pytest.importorskip("duckdb")
    pl = pytest.importorskip("polars")
    t = granules.repo.readonly_session("main").index_table(
        "cloud", where=ic.Range("cloud", 50, 50)
    )
    df = pl.DataFrame(t)
    assert df.columns == ["value", "path"]
    assert df.height == 0
    assert duckdb.sql("SELECT value, path FROM t").fetchall() == []


def test_index_table_ignores_uncommitted(granules: Granules) -> None:
    pl = pytest.importorskip("polars")
    session = granules.repo.writable_session("main")
    granules.write(session, N_GRANULES)
    group = zarr.open_group(session.store, path=granule_path(N_GRANULES).lstrip("/"))
    group.attrs["tile"] = "T99"
    assert (
        pl.DataFrame(session.index_table("tile", where=ic.Range("tile", lo="T99"))).height
        == 0
    )


def test_index_table_errors(granules: Granules) -> None:
    session = granules.repo.readonly_session("main")
    with pytest.raises(ic.IcechunkError):
        session.index_table("nope")
    with pytest.raises(ic.IcechunkError):
        session.index_table("cloud", where=ic.Range("cloud", lo="x"))
    v2 = ic.Repository.create(ic.in_memory_storage(), spec_version=2)
    with pytest.raises(ic.IcechunkError):
        v2.readonly_session("main").index_table("x")


def test_index_table_reads_after_commit(granules: Granules) -> None:
    pl = pytest.importorskip("polars")
    t = granules.repo.readonly_session("main").index_table("tile")
    before = pl.DataFrame(t).rows()
    session = granules.repo.writable_session("main")
    granules.write(session, N_GRANULES)
    group = zarr.open_group(session.store, path=granule_path(N_GRANULES).lstrip("/"))
    group.attrs["tile"] = "T03"
    session.commit("one more granule")
    assert pl.DataFrame(t).rows() == before
    tip = granules.repo.readonly_session("main").index_table("tile")
    assert pl.DataFrame(tip).height == len(before) + 1


def test_index_table_limit_then_full_read(granules: Granules) -> None:
    duckdb = pytest.importorskip("duckdb")
    pl = pytest.importorskip("polars")
    t = granules.repo.readonly_session("main").index_table("tile")
    assert len(duckdb.sql("SELECT * FROM t LIMIT 1").fetchall()) == 1
    assert pl.DataFrame(t).height == len(granules.attrs)


N_CREDS_GRANULES = 20_000

# Reads the index table of a repository with a Python credential callback.
# Args: icechunk-python dir, repo prefix, counter file.
CREDS_CHILD = """
import ctypes, json, sys
sys.path.insert(0, sys.argv[1])
from pathlib import Path
import duckdb, polars as pl
import icechunk as ic
from tests.test_ic3_indexes import counting_s3_storage

prefix, counter = sys.argv[2], Path(sys.argv[3])

def table():
    # each repository has its own caches, so each read fetches from S3
    repo = ic.Repository.open(counting_s3_storage(prefix, counter))
    return repo.readonly_session("main").index_table("tile")

def calls():
    return len(counter.read_text())

class Stream(ctypes.Structure):
    _fields_ = [(f, ctypes.c_void_p) for f in
                ["get_schema", "get_next", "get_last_error", "release", "private_data"]]

class Batch(ctypes.Structure):
    _fields_ = [(f, ctypes.c_int64) for f in
                ["length", "null_count", "offset", "n_buffers", "n_children"]]
    _fields_ += [(f, ctypes.c_void_p) for f in
                 ["buffers", "children", "dictionary", "release", "private_data"]]

def gil_holder_rows(table):
    # a `PYFUNCTYPE` call keeps the GIL, as an Arrow consumer in an extension can
    capsule = table.__arrow_c_stream__()
    get_pointer = ctypes.pythonapi.PyCapsule_GetPointer
    get_pointer.restype = ctypes.c_void_p
    get_pointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
    stream = Stream.from_address(get_pointer(capsule, b"arrow_array_stream"))
    get_next = ctypes.PYFUNCTYPE(
        ctypes.c_int, ctypes.POINTER(Stream), ctypes.POINTER(Batch)
    )(stream.get_next)
    rows = 0
    while True:
        batch = Batch()
        assert get_next(ctypes.byref(stream), ctypes.byref(batch)) == 0
        if not batch.release:
            return rows
        rows += batch.length
        ctypes.PYFUNCTYPE(None, ctypes.POINTER(Batch))(batch.release)(ctypes.byref(batch))

t = table()
polars_before = calls()
polars_rows = pl.DataFrame(t).height
polars_after = calls()
t = table()
duckdb_before = calls()
duckdb_rows = duckdb.sql("SELECT count(*) FROM t").fetchall()[0][0]
duckdb_after = calls()
t = table()
gil_holder_before = calls()
gil_holder_rows = gil_holder_rows(t)
gil_holder_after = calls()
print(json.dumps({"polars": polars_rows, "duckdb": duckdb_rows,
                  "gil_holder": gil_holder_rows,
                  "polars_calls": [polars_before, polars_after],
                  "duckdb_calls": [duckdb_before, duckdb_after],
                  "gil_holder_calls": [gil_holder_before, gil_holder_after]}))
"""


@dataclass
class CountingCredentials:
    """Adds one `.` to `path` per call; the credentials expire at once."""

    path: Path

    def __call__(self) -> ic.S3StaticCredentials:
        with self.path.open("a") as f:
            f.write(".")
        return ic.S3StaticCredentials(
            *Permission.MODIFY.keys(), expires_after=datetime.datetime.now(UTC)
        )


def counting_s3_storage(prefix: str, counter: Path) -> ic.Storage:
    return ic.s3_storage(
        region="us-east-1",
        endpoint_url="http://localhost:4200",
        allow_http=True,
        force_path_style=True,
        bucket="testbucket",
        prefix=prefix,
        get_credentials=CountingCredentials(counter),
    )


async def write_raw_granules(store: ic.IcechunkStore, n: int) -> None:
    proto = default_buffer_prototype()

    def meta(attrs: dict[str, Any]) -> Any:
        doc = {"zarr_format": 3, "node_type": "group", "attributes": attrs}
        return proto.buffer.from_bytes(json.dumps(doc).encode())

    days = [f"2025/07/{d:02}" for d in range(1, 29)]
    items: list[tuple[str, dict[str, Any]]] = [
        (p, {}) for p in ["2025", "2025/07", *days]
    ]
    items += [(granule_path(i).lstrip("/"), granule_attrs(i, i % 101)) for i in range(n)]
    await store.set("zarr.json", meta({}))
    for k in range(0, len(items), 500):
        await asyncio.gather(
            *(store.set(f"{p}/zarr.json", meta(a)) for p, a in items[k : k + 500])
        )


def test_index_table_refreshable_credentials(tmp_path: Path) -> None:
    pytest.importorskip("polars")
    pytest.importorskip("duckdb")
    prefix = f"index-table-creds-{uuid.uuid4()}"
    counter = tmp_path / "calls.txt"
    repo = ic.Repository.create(counting_s3_storage(prefix, counter), spec_version=3)
    session = repo.writable_session("main")
    asyncio.run(write_raw_granules(session.store, N_CREDS_GRANULES))
    session.create_index("tile", "string", "/tile", where=INDEX_WHERE)
    session.commit("granules")

    script = tmp_path / "read_index_table.py"
    script.write_text(CREDS_CHILD)
    tests_parent = str(Path(__file__).parents[1])
    try:
        result = subprocess.run(
            [sys.executable, str(script), tests_parent, prefix, str(counter)],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
    except subprocess.TimeoutExpired:
        pytest.fail("index table read deadlocked with a Python credential callback")
    assert result.returncode == 0, result.stderr
    counts = json.loads(result.stdout)
    assert counts["polars"] == N_CREDS_GRANULES
    assert counts["duckdb"] == N_CREDS_GRANULES
    assert counts["gil_holder"] == N_CREDS_GRANULES
    for consumer in ["polars", "duckdb", "gil_holder"]:
        before, after = counts[f"{consumer}_calls"]
        assert after > before, consumer


def test_index_operations_need_v3() -> None:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=2)
    session = repo.writable_session("main")
    with pytest.raises(ic.FormatError, match="spec version 2") as excinfo:
        session.create_index("x", "int64", "/x")
    assert excinfo.value.kind == ic.ErrorKind.UNSUPPORTED_OPERATION_FOR_VERSION
    with pytest.raises(ic.IcechunkError):
        session.list_indexes()
    with pytest.raises(ic.IcechunkError):
        session.query(ic.Eq("x", 1))
    with pytest.raises(ic.IcechunkError):
        session.index_stats()
    with pytest.raises(ic.IcechunkError):
        repo.compact_indexes("main")
    zarr.create_array(session.store, name="a", shape=(2,), chunks=(1,), dtype="i4")
    spec = ic.NativeChunkSpec(index=[0], writer=bytes(16), seq=0, offset=0, length=4)
    with pytest.raises(ic.IcechunkError):
        session.store.set_native_refs_unchecked("/a", [spec])


async def drain_chunks(store: ic.IcechunkStore, path: str) -> dict[tuple[int, ...], Any]:
    out = {}
    async for coords, kinds, paths, offsets, lengths, _ in store.array_chunk_iterator(
        path
    ):
        for i, c in enumerate(coords):
            out[tuple(int(x) for x in c)] = (
                int(kinds[i]),
                paths[i],
                int(offsets[i]),
                int(lengths[i]),
            )
    return out


def test_native_refs_unchecked_and_resolve() -> None:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    zarr.create_array(session.store, name="a", shape=(4, 6), chunks=(2, 2), dtype="f8")
    writer = bytes(range(16))
    specs = [
        ic.NativeChunkSpec(
            index=[r, c], writer=writer, seq=10 + 3 * r + c, offset=8, length=100 + c
        )
        for r in range(2)
        for c in range(3)
        if (r, c) != (1, 1)
    ]
    assert specs[0].writer == writer
    session.store.set_native_refs_unchecked("/a", specs)
    session.commit("refs")

    session = repo.readonly_session("main")
    got = session.resolve_chunk_refs("a", [(0, 0), (1, 1), (1, 2), (9, 9), (0, 0)])
    assert got[1] is None and got[3] is None
    assert got[0] == got[4]
    assert got[0] is not None and got[2] is not None
    assert got[0]["kind"] == "native"
    assert (got[0]["writer"], got[0]["seq"], got[0]["offset"], got[0]["length"]) == (
        writer.hex(),
        10,
        8,
        100,
    )
    assert (got[2]["seq"], got[2]["length"]) == (15, 102)

    chunks = asyncio.run(drain_chunks(session.store, "/a"))
    assert len(chunks) == len(specs)
    assert chunks[(0, 0)] == (NATIVE_KIND, got[0]["chunk_name"], 8, 100)
    assert len(got[0]["chunk_name"]) == 44
    assert session.chunk_type("/a", [0, 0]) == ic.ChunkType.native

    with pytest.raises(ValueError):
        ic.NativeChunkSpec(index=[0], writer=b"short", seq=0, offset=0, length=1)


def test_resolve_chunk_refs_in_tree() -> None:
    # far more refs than fit in the array's record (in_record_refs_max_bytes)
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    zarr.create_array(session.store, name="a", shape=(40, 60), chunks=(1, 1), dtype="u1")
    rng = np.random.default_rng(3)
    present = [(r, c) for r in range(40) for c in range(60) if rng.random() < 0.8]
    writer = bytes(range(16, 32))
    seqs = {rc: i for i, rc in enumerate(present)}
    session.store.set_native_refs_unchecked(
        "/a",
        [
            ic.NativeChunkSpec(
                index=list(rc), writer=writer, seq=seq, offset=0, length=1 + seq % 7
            )
            for rc, seq in seqs.items()
        ],
    )
    session.commit("refs")

    chunks = asyncio.run(drain_chunks(repo.readonly_session("main").store, "/a"))
    assert set(chunks) == set(present)
    coords = [
        (int(r), int(c))
        for r, c in zip(rng.integers(0, 42, 500), rng.integers(0, 61, 500), strict=True)
    ]

    def expected(rc: tuple[int, int]) -> tuple[str, int] | None:
        return (chunks[rc][1], chunks[rc][3]) if rc in chunks else None

    def got(refs: list[dict[str, Any] | None]) -> list[tuple[str, int] | None]:
        return [None if r is None else (r["chunk_name"], r["length"]) for r in refs]

    session = repo.writable_session("main")
    assert got(session.resolve_chunk_refs("/a", coords)) == [expected(c) for c in coords]

    # the change set wins over the base snapshot
    override = set(present[:50])
    session.store.set_native_refs_unchecked(
        "/a",
        [
            ic.NativeChunkSpec(
                index=list(rc), writer=writer, seq=10_000, offset=0, length=9
            )
            for rc in override
        ],
    )
    zarr.open_array(session.store, path="a", mode="r+")[0, 0] = 5

    def resolved_after(rc: tuple[int, int], r: dict[str, Any] | None) -> bool:
        if rc == (0, 0):
            return r is not None and r["kind"] == "inline"
        if rc in override:
            return r is not None and (r["seq"], r["length"]) == (10_000, 9)
        return got([r]) == [expected(rc)]

    probe = [*override, (0, 0), *coords]
    refs = session.resolve_chunk_refs("/a", probe)
    assert all(resolved_after(rc, r) for rc, r in zip(probe, refs, strict=True))


@pytest.mark.parametrize("spec_version", [2, 3])
def test_resolve_chunk_refs_kinds(spec_version: int) -> None:
    repo = ic.Repository.create(
        ic.in_memory_storage(),
        spec_version=spec_version,
        config=ic.RepositoryConfig(
            virtual_chunk_containers={
                "s3://example/": ic.VirtualChunkContainer(
                    "s3://example/", ic.s3_store(region="us-east-1")
                )
            }
        ),
    )
    session = repo.writable_session("main")
    arr = zarr.create_array(
        session.store, name="a", shape=(4,), chunks=(1,), dtype="f8", fill_value=0
    )
    arr[0] = 1.0
    session.store.set_virtual_refs(
        "a",
        [
            ic.VirtualChunkSpec(
                index=[1], location="s3://example/f.nc", offset=5, length=8
            )
        ],
        validate_containers=False,
    )
    expected_virtual = {
        "kind": "virtual",
        "url": "s3://example/f.nc",
        "offset": 5,
        "length": 8,
    }
    # uncommitted changes are visible
    got = session.resolve_chunk_refs("/a", [(0,), (1,), (2,)])
    assert got[0] is not None and got[0]["kind"] == "inline"
    assert got[1] == expected_virtual
    assert got[2] is None
    session.commit("one")
    got = repo.readonly_session("main").resolve_chunk_refs("/a", [(1,), (0,)])
    assert got[0] == expected_virtual
    assert got[1] is not None and got[1]["kind"] == "inline"


def test_xarray_round_trip() -> None:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    ds = xr.Dataset(
        {
            "t2m": (
                ("time", "lat", "lon"),
                np.arange(4 * 50 * 60, dtype="float64").reshape(4, 50, 60),
            ),
            "mask": (("lat", "lon"), np.ones((50, 60), dtype="bool")),
        },
        coords={
            "time": np.arange(4),
            "lat": np.linspace(-10, 10, 50),
            "lon": np.linspace(0, 30, 60),
        },
        attrs={"title": "small"},
    ).chunk({"time": 1, "lat": 25, "lon": 30})
    session = repo.writable_session("main")
    to_icechunk(ds, session)
    session.commit("xarray")

    session = repo.readonly_session("main")
    back = xr.open_zarr(session.store, consolidated=False)
    xr.testing.assert_identical(back.load(), ds.load())
    chunks = asyncio.run(drain_chunks(session.store, "/t2m"))
    assert len(chunks) == 4 * 2 * 2
    assert all(kind == NATIVE_KIND for kind, *_ in chunks.values())
