"""`icechunk.polars.scan_index`: predicate translation and results against `index_table`."""

import dataclasses
import datetime
import json
import subprocess
import sys
from typing import Any

import pytest

pl = pytest.importorskip("polars")
from polars.testing import assert_frame_equal

import icechunk as ic
import zarr
from icechunk.polars import _to_query, scan_index
from icechunk.query import to_wire
from tests.test_ic3_indexes import Granules, granules  # noqa: F401

UTC = datetime.UTC
CLOSED = ["both", "left", "right", "none"]
v = pl.col("value")
# 2025-07-01T00:00:00Z plus sub-microsecond digits
NS = 1_751_328_000_000_000_000
# Enum order differs from string order
DAY_NS = int(datetime.datetime(2025, 7, 10, tzinfo=UTC).timestamp()) * 10**9
ENUM = pl.Enum(["zz", "b", "a", "0"])


def ns_lit(ns: int) -> Any:
    return pl.lit(ns, dtype=pl.Int64).cast(pl.Datetime("ns", "UTC"))


def plain(q: Any) -> Any:
    """`q` with each literal as the list of its values; a literal must be a Series."""
    match q:
        case ic.And() | ic.Or():
            return type(q)(tuple(plain(i) for i in q.items))
        case ic.Eq():
            return ic.Eq(q.index, plain(q.value))
        case ic.Range():
            return dataclasses.replace(q, lo=plain(q.lo), hi=plain(q.hi))
        case None:
            return None
    assert isinstance(q, pl.Series), q
    return q.to_list()


def test_to_query() -> None:
    path = pl.col("path") == "/a"
    ge1, lt5 = ic.Range("x", lo=[1]), ic.Range("x", hi=[5])
    cases: list[tuple[Any, Any]] = [
        (v >= 3, ic.Range("x", lo=[3])),
        (v > 3, ic.Range("x", lo=[3], lo_inclusive=False)),
        (v < 3, ic.Range("x", hi=[3])),
        (v <= 3, ic.Range("x", hi=[3], hi_inclusive=True)),
        (v == 3, ic.Eq("x", [3])),
        (pl.lit(3) <= v, ic.Range("x", lo=[3])),
        (pl.lit(3) > v, ic.Range("x", hi=[3])),
        (v >= 2.5, ic.Range("x", lo=[2.5])),
        (v >= "T03", ic.Range("x", lo=["T03"])),
        (v.is_between(pl.lit(1), pl.lit(5)), ic.Range("x", [1], [5], True, True)),
        (
            v.is_between(pl.lit(1), pl.lit(5), closed="left"),
            ic.Range("x", [1], [5], True, False),
        ),
        (
            v.is_between(pl.lit(1), pl.lit(5), closed="right"),
            ic.Range("x", [1], [5], False, True),
        ),
        (
            v.is_between(pl.lit(1), pl.lit(5), closed="none"),
            ic.Range("x", [1], [5], False, False),
        ),
        ((v >= 1) & (v < 5), ic.And((ge1, lt5))),
        ((v < 5) | (v >= 1), ic.Or((lt5, ge1))),
        (v.is_in([1, 2]), ic.Or((ic.Eq("x", [1]), ic.Eq("x", [2])))),
        (v.is_in(pl.Series([1, 2])), ic.Or((ic.Eq("x", [1]), ic.Eq("x", [2])))),
        (v.is_in([]), None),
        (v.is_in([]) & (v >= 1), ge1),
        (v.is_in([]) | (v >= 1), None),
        (path, None),
        ((v >= 1) & path, ge1),
        (path & (v >= 1), ge1),
        ((v < 1) | path, None),
        (((v < 1) | path) & (v >= 1), ge1),
        (v != 3, None),
        (~(v < 1), None),
        (v >= pl.col("value"), None),
    ]
    for pred, expected in cases:
        assert plain(_to_query(pred, "x")) == expected, pred


def test_to_query_exports_polars_literals() -> None:
    q = _to_query(v >= pl.lit("b").cast(ENUM), "x")
    assert isinstance(q, ic.Range)
    assert isinstance(q.lo, pl.Series)
    assert q.lo.dtype == ENUM
    q = _to_query(v >= ns_lit(NS + 123), "x")
    assert isinstance(q, ic.Range)
    assert q.lo.dt.epoch("ns").to_list() == [NS + 123]


def granule_predicates(name: str) -> list[Any]:
    path = pl.col("path") == "/2025/07/01/G0000"
    a: Any
    b: Any
    mid: Any
    if name == "cloud":
        a, b, mid = 10, 50, 30
        extra = [v >= 2.5, v > 200, v.is_between(pl.lit(50), pl.lit(10))]
    elif name == "tile":
        a, b, mid = "T03", "T07", "T05"
        extra = [v > "T99"]
    else:
        a, b, mid = (datetime.datetime(2025, 7, d, tzinfo=UTC) for d in (5, 20, 10))
        extra = [v == ns_lit(NS), v >= ns_lit(NS + 1), v <= ns_lit(NS - 1)]
    lit = pl.lit(mid)
    return [
        v >= lit,
        v > lit,
        v < lit,
        v <= lit,
        v == lit,
        lit <= v,
        *(v.is_between(pl.lit(a), pl.lit(b), closed=c) for c in CLOSED),
        (v >= pl.lit(a)) & (v < pl.lit(b)) & (v > lit),
        (v < pl.lit(a)) | (v > pl.lit(b)),
        v.is_in([a, b]),
        v.is_in([]),
        path,
        *extra,
    ]


@pytest.mark.parametrize("name", ["tile", "cloud", "datetime"])
def test_scan_index_matches_filter(granules: Granules, name: str) -> None:  # noqa: F811
    session = granules.repo.readonly_session("main")
    full = pl.DataFrame(session.index_table(name))
    lf = scan_index(session, name)
    assert lf.collect_schema() == full.schema
    for pred in granule_predicates(name):
        got = lf.filter(pred).collect().sort("value", "path")
        expected = full.filter(pred).sort("value", "path")
        assert got.equals(expected), pred


def test_scan_index_float() -> None:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    values = [-1.5, -0.0, 0.0, 2.0, 2.5, 3.0, 1e300]
    root = zarr.open_group(session.store, mode="a")
    for i, x in enumerate(values):
        root.create_group(f"g{i}").attrs["x"] = x
    session.create_index("x", "float64", "/x")
    session.commit("floats")
    session = repo.readonly_session("main")
    full = pl.DataFrame(session.index_table("x"))
    assert full.height == len(values)
    lf = scan_index(session, "x")
    for pred in [
        v >= 0.0,
        v > -0.0,
        v <= 0,
        v == 0.0,
        v >= 2,
        v.is_between(pl.lit(-0.0), pl.lit(2.5), closed="right"),
        v < float("inf"),
        v >= pl.lit(float("nan")),
    ]:
        got = lf.filter(pred).collect().sort("value", "path")
        assert got.equals(full.filter(pred).sort("value", "path")), pred


def test_scan_index_enum_literal() -> None:
    repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    for i, x in enumerate(["0", "a", "b", "zz"]):
        root.create_group(f"g{i}").attrs["s"] = x
    session.create_index("s", "string", "/s")
    session.commit("strings")
    session = repo.readonly_session("main")
    full = pl.DataFrame(session.index_table("s"))
    lf = scan_index(session, "s")
    for pred in [
        v >= pl.lit("b").cast(ENUM),
        v <= pl.lit("b").cast(ENUM),
        v.is_between(pl.lit("zz").cast(ENUM), pl.lit("b").cast(ENUM)),
    ]:
        expected = full.filter(pred).sort("value", "path")
        assert expected.height >= 2, pred
        got = lf.filter(pred).collect().sort("value", "path")
        assert got.equals(expected), pred


def test_scan_index_empty_is_in_unsimplified(granules: Granules) -> None:  # noqa: F811
    session = granules.repo.readonly_session("main")
    full = pl.DataFrame(session.index_table("cloud"))
    lf = scan_index(session, "cloud")
    opts = pl.QueryOptFlags(simplify_expression=False)
    for pred in [v.is_in([]), v.is_in([]) & (v > 0)]:
        got = lf.filter(pred).collect(optimizations=opts)
        assert got.height == 0, pred
        assert got.equals(full.filter(pred)), pred


def test_scan_index_is_in_null_item(granules: Granules) -> None:  # noqa: F811
    session = granules.repo.readonly_session("main")
    pred = v.is_in([3, None])
    expected = pl.DataFrame(session.index_table("cloud")).filter(v == 3)
    assert expected.height > 0
    query = _to_query(pred, "cloud")
    assert query is not None
    where_json, literals = to_wire(query)
    pushed = session._session.index_table(
        "cloud", None, None, where_json, literals, superset=True
    )
    assert pl.DataFrame(pushed).equals(expected)
    assert scan_index(session, "cloud").filter(pred).collect().equals(expected)


def test_scan_index_or_with_untranslatable(granules: Granules) -> None:  # noqa: F811
    session = granules.repo.readonly_session("main")
    pred = (v < 10) | pl.col("path").str.contains("G00")
    expected = pl.DataFrame(session.index_table("cloud")).filter(pred)
    assert expected.height > 0
    got = scan_index(session, "cloud").filter(pred).collect()
    assert got.sort("value", "path").equals(expected.sort("value", "path"))


TABLE_ARGS = ["name", "lo_json", "hi_json", "where_json", "literals", "superset"]


class TableSpy:
    """Records the arguments of `index_table` on a binding session, by name."""

    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.calls: list[dict[str, Any]] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    def index_table(self, *args: Any, **kwargs: Any) -> Any:
        self.calls.append(dict(zip(TABLE_ARGS, args, strict=False)) | kwargs)
        return self.inner.index_table(*args, **kwargs)


def test_scan_index_pushes_where(granules: Granules) -> None:  # noqa: F811
    session = granules.repo.readonly_session("main")
    spy = TableSpy(session._session)
    session._session = spy  # type: ignore[assignment]

    def eq(i: int) -> Any:
        return {"eq": {"index": "cloud", "value": {"arrow": i}}}

    cases: list[tuple[str, Any, Any]] = [
        ("cloud", v >= 95, {"range": {"index": "cloud", "lo": {"arrow": 0}}}),
        ("cloud", v.is_in([3, 90]), {"or": [eq(0), eq(1)]}),
        (
            "tile",
            v.is_between(pl.lit("T03"), pl.lit("T07")),
            {
                "range": {
                    "index": "tile",
                    "lo": {"arrow": 0},
                    "hi": {"arrow": 1},
                    "hi_inclusive": True,
                }
            },
        ),
        (
            "datetime",
            v > datetime.datetime(2025, 7, 10, tzinfo=UTC),
            {
                "range": {
                    "index": "datetime",
                    "lo": {"arrow": 0},
                    "lo_inclusive": False,
                }
            },
        ),
    ]
    for index, pred, where in cases:
        lf = scan_index(session, index)
        spy.calls.clear()
        got = lf.filter(pred).collect().sort("value", "path")
        assert len(spy.calls) == 1, pred
        call = spy.calls[0]
        assert (call["name"], call["lo_json"], call["hi_json"]) == (index, None, None)
        assert json.loads(call["where_json"]) == where, pred
        assert all(isinstance(lit, pl.Series) for lit in call["literals"]), pred
        assert call["superset"] is True, pred
        expected = pl.DataFrame(session.index_table(index)).filter(pred)
        assert expected.height > 0, pred
        assert got.equals(expected.sort("value", "path")), pred


class CountingBatches:
    """Repeats one batch and counts how many the consumer pulls."""

    def __init__(self, batch: Any) -> None:
        self.batch = batch
        self.pulled = 0

    def __iter__(self) -> Any:
        while True:
            self.pulled += 1
            yield self.batch


def test_scan_index_head_pulls_one_batch(granules: Granules) -> None:  # noqa: F811
    session = granules.repo.readonly_session("main")
    real = session._session
    batch = next(iter(real.index_table("tile", None, None).batches()))
    counter = CountingBatches(batch)

    class Table:
        def __arrow_c_schema__(self) -> object:
            return real.index_table("tile", None, None).__arrow_c_schema__()

        def batches(self) -> Any:
            return iter(counter)

    class Inner:
        def __getattr__(self, name: str) -> Any:
            return getattr(real, name)

        def index_table(self, *args: Any, **kwargs: Any) -> Any:
            return Table()

    session._session = Inner()  # type: ignore[assignment]
    assert scan_index(session, "tile").head(3).collect().height == 3
    assert counter.pulled == 1


def test_scan_index_join(granules: Granules) -> None:  # noqa: F811
    session = granules.repo.readonly_session("main")
    my_df = pl.DataFrame({"tile": ["T03", "T05"], "label": ["a", "b"]})
    got = my_df.lazy().join(scan_index(session, "tile"), left_on="tile", right_on="value")
    expected = my_df.join(
        pl.DataFrame(session.index_table("tile")), left_on="tile", right_on="value"
    )
    assert expected.height > 0
    assert_frame_equal(got.collect().sort("path"), expected.sort("path"))


def test_duckdb_where_through_scan_index(granules: Granules) -> None:  # noqa: F811
    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("pyarrow")
    session = granules.repo.readonly_session("main")
    spy = TableSpy(session._session)
    session._session = spy  # type: ignore[assignment]
    t = scan_index(session, "tile")  # noqa: F841
    spy.calls.clear()
    rows = duckdb.sql(
        "SELECT value, path FROM t WHERE value >= 'T02' AND value < 'T03'"
    ).fetchall()
    got = pl.DataFrame(rows, schema=["value", "path"], orient="row")
    expected = pl.DataFrame(session.index_table("tile")).filter(
        (v >= "T02") & (v < "T03")
    )
    assert expected.height > 0
    assert got.sort("value", "path").equals(expected.sort("value", "path"))
    wheres = [json.loads(c["where_json"]) for c in spy.calls if c.get("where_json")]
    assert len(wheres) == 1
    leaves = wheres[0]["and"]
    assert all(leaf["range"]["index"] == "tile" for leaf in leaves)
    assert sorted(k for leaf in leaves for k in leaf["range"] if k in ("lo", "hi")) == [
        "hi",
        "lo",
    ]
    assert all(
        isinstance(v_, dict) and "arrow" in v_
        for leaf in leaves
        for k, v_ in leaf["range"].items()
        if k in ("lo", "hi")
    )
    assert all(c["superset"] is True for c in spy.calls if c.get("where_json"))


READERS_WITHOUT_PYARROW = """
import sys
sys.modules["pyarrow"] = None
import duckdb, pandas as pd, polars as pl
import icechunk as ic, zarr
from icechunk.polars import scan_index

repo = ic.Repository.create(ic.in_memory_storage(), spec_version=3)
session = repo.writable_session("main")
for i, tile in enumerate(["T01", "T02", "T02"]):
    group = zarr.open_group(session.store, path=f"2025/07/01/G{i}", mode="a")
    group.attrs["tile"] = tile
session.create_index(
    "tile",
    "string",
    "/tile",
    where={"and": [{"node_type": "group"}, {"path_glob": "/2025/*/*/*"}]},
)
session.commit("init")
session = repo.readonly_session("main")
mine = pd.DataFrame({"tile": ["T02", "T09"], "label": ["a", "b"]})
tiles = session.index_table("tile")
print("duckdb", len(duckdb.sql("SELECT * FROM mine JOIN tiles ON mine.tile = tiles.value").fetchall()))
print("polars", scan_index(session, "tile").collect().height)
"""


def test_index_table_readers_without_pyarrow() -> None:
    pytest.importorskip("duckdb")
    pytest.importorskip("pandas")
    result = subprocess.run(
        [sys.executable, "-c", READERS_WITHOUT_PYARROW],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.split() == ["duckdb", "2", "polars", "3"]


def test_scan_index_collect_twice(granules: Granules) -> None:  # noqa: F811
    lf = scan_index(granules.repo.readonly_session("main"), "cloud").filter(v >= 30)
    first = lf.collect()
    assert first.height > 0
    assert_frame_equal(lf.collect(), first)


def test_scan_index_head_and_select(granules: Granules) -> None:  # noqa: F811
    lf = scan_index(granules.repo.readonly_session("main"), "tile")
    df = lf.select("path").head(3).collect()
    assert df.shape == (3, 1)
    assert df.columns == ["path"]


def test_scan_index_errors(granules: Granules) -> None:  # noqa: F811
    session = granules.repo.readonly_session("main")
    with pytest.raises(ic.IcechunkError):
        scan_index(session, "nope")
    v2 = ic.Repository.create(ic.in_memory_storage(), spec_version=2)
    with pytest.raises(ic.IcechunkError):
        scan_index(v2.readonly_session("main"), "x")


def test_import_icechunk_skips_polars() -> None:
    code = 'import icechunk, sys; assert "polars" not in sys.modules'
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr
