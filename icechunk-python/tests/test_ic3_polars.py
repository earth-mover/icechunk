"""`icechunk.polars.scan_index`: predicate bounds and results against `index_table`."""

import datetime
import subprocess
import sys
from typing import Any

import pytest

pl = pytest.importorskip("polars")
from polars.testing import assert_frame_equal

import icechunk as ic
import zarr
from icechunk.polars import _bounds, scan_index
from icechunk.query import ValueType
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


def test_bounds_from_predicate() -> None:
    cases: list[tuple[Any, ValueType, Any]] = [
        (v >= 3, "int64", ((3, True), None)),
        (v > 3, "int64", ((3, False), None)),
        (v < 3, "int64", (None, (3, False))),
        (v <= 3, "int64", (None, (3, True))),
        (v == 3, "int64", ((3, True), (3, True))),
        (v != 3, "int64", (None, None)),
        (pl.lit(3) <= v, "int64", ((3, True), None)),
        (pl.lit(3) > v, "int64", (None, (3, False))),
        (v.is_between(pl.lit(1), pl.lit(5)), "int64", ((1, True), (5, True))),
        (
            v.is_between(pl.lit(1), pl.lit(5), closed="left"),
            "int64",
            ((1, True), (5, False)),
        ),
        (
            v.is_between(pl.lit(1), pl.lit(5), closed="right"),
            "int64",
            ((1, False), (5, True)),
        ),
        (
            v.is_between(pl.lit(1), pl.lit(5), closed="none"),
            "int64",
            ((1, False), (5, False)),
        ),
        ((v >= 1) & (v < 5) & (v > 2), "int64", ((2, False), (5, False))),
        ((v >= 2) & (v > 2) & (v <= 5) & (v < 5), "int64", ((2, False), (5, False))),
        ((v >= 2) & (pl.col("path") == "/a"), "int64", ((2, True), None)),
        (v >= 2.5, "int64", (None, None)),
        (v >= 2**63, "int64", (None, None)),
        (v >= True, "int64", (None, None)),
        (v >= 2, "float64", ((2, True), None)),
        (v >= 2.5, "float64", ((2.5, True), None)),
        (v >= 2**60, "float64", (None, None)),
        (v >= pl.lit(float("nan")), "float64", (None, None)),
        (v == pl.lit(float("nan")), "float64", (None, None)),
        (v <= float("inf"), "float64", (None, None)),
        ((v < 1) | (v > 5), "int64", (None, None)),
        (~(v < 1), "int64", (None, None)),
        (v.is_in([1, 2]), "int64", (None, None)),
        (v >= pl.col("value"), "int64", (None, None)),
        (pl.col("path") == "/a", "string", (None, None)),
        (v >= "T03", "string", (("T03", True), None)),
        (v == True, "bool", ((True, True), (True, True))),  # noqa: E712
        (v == 1, "bool", (None, None)),
        (v >= ns_lit(NS + 123), "timestamp", ((NS + 123, True), None)),
        (v < datetime.datetime(2025, 7, 1, tzinfo=UTC), "timestamp", (None, None)),
        (v < ns_lit(NS), "timestamp", (None, (NS, False))),
        (v >= pl.lit("b").cast(ENUM), "string", (None, None)),
        (v >= pl.lit(3, dtype=pl.UInt8), "int64", ((3, True), None)),
        (v >= pl.lit(2.5, dtype=pl.Float32), "float64", ((2.5, True), None)),
        (v < datetime.datetime(2025, 7, 1), "timestamp", (None, None)),  # noqa: DTZ001
        (v >= 3, "timestamp", (None, None)),
    ]
    for pred, value_type, expected in cases:
        assert _bounds(pred, value_type) == expected, (pred, value_type)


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


class BoundsSpy:
    """Records the arguments of `index_table_bounded` on a binding session."""

    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.calls: list[tuple[Any, ...]] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    def index_table_bounded(self, *args: Any) -> Any:
        self.calls.append(args)
        return self.inner.index_table_bounded(*args)


def test_scan_index_pushes_bounds(granules: Granules) -> None:  # noqa: F811
    session = granules.repo.readonly_session("main")
    spy = BoundsSpy(session._session)
    session._session = spy  # type: ignore[assignment]
    cases: list[tuple[str, Any, tuple[Any, ...]]] = [
        ("cloud", v >= 95, ("cloud", "95", True, None, True)),
        (
            "tile",
            v.is_between(pl.lit("T03"), pl.lit("T07")),
            ("tile", '"T03"', True, '"T07"', True),
        ),
        ("cloud", (v >= 20) & (v < 50), ("cloud", "20", True, "50", False)),
        (
            "datetime",
            v > datetime.datetime(2025, 7, 10, tzinfo=UTC),
            # Polars compares a microsecond literal by truncation
            ("datetime", str(DAY_NS + 999), False, None, True),
        ),
    ]
    for index, pred, call in cases:
        spy.calls.clear()
        got = scan_index(session, index).filter(pred).collect().sort("value", "path")
        assert spy.calls == [call], pred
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
    batch = next(iter(real.index_table_bounded("tile", None, True, None, True).batches()))
    counter = CountingBatches(batch)

    class Table:
        def batches(self) -> Any:
            return iter(counter)

    class Inner:
        def __getattr__(self, name: str) -> Any:
            return getattr(real, name)

        def index_table_bounded(self, *args: Any) -> Any:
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
