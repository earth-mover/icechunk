"""Polars access to the indexes of spec version 3 repositories."""

import io
import json
import math
from collections.abc import Iterator
from typing import Any

import polars as pl
from polars.io.plugins import register_io_source

from icechunk.query import ValueType
from icechunk.session import Session

__all__ = ["scan_index"]

# A scan bound: (raw JSON value, inclusive), or None for an open side.
Bound = tuple[Any, bool] | None

DTYPES: dict[ValueType, pl.DataType] = {
    "int64": pl.Int64(),
    "float64": pl.Float64(),
    "timestamp": pl.Datetime("ns", "UTC"),
    "bool": pl.Boolean(),
    "string": pl.String(),
}
I64_MIN, I64_MAX = -(2**63), 2**63 - 1
# op with the operands swapped; Polars moves the literal right before the source runs,
# so flipped operands have unit tests only
FLIPPED = {"GtEq": "LtEq", "Gt": "Lt", "LtEq": "GtEq", "Lt": "Gt", "Eq": "Eq"}
# is_between `closed` mode to (lower inclusive, upper inclusive)
CLOSED = {
    "Both": (True, True),
    "Left": (True, False),
    "Right": (False, True),
    "None": (False, False),
}


def scan_index(session: Session, index: str) -> pl.LazyFrame:
    """
    An index as a Polars `LazyFrame` with the schema of `Session.index_table`.

    Reads the base snapshot of the session: uncommitted changes are not visible.
    Each `collect` scans the index again. Comparisons on `value` (`>=`, `>`, `<`,
    `<=`, `==`, `is_between`, and `&` of these) narrow the scan to a key range.
    Polars applies the full predicate to each batch, so the result is always
    `index_table` filtered by the predicate. It needs `polars` to be installed.

    Parameters
    ----------
    session : Session
        The session to read the index from.
    index : str
        The name of the index.

    Returns
    -------
    polars.LazyFrame
        A lazy frame with the columns `value` and `path`.
    """
    # raises the index_table error for an unknown index
    session.index_table(index)
    value_type = next(d.value_type for d in session.list_indexes() if d.name == index)

    def source(
        with_columns: list[str] | None,
        predicate: pl.Expr | None,
        n_rows: int | None,
        batch_size: int | None,
    ) -> Iterator[pl.DataFrame]:
        lo, hi = (None, None) if predicate is None else _bounds(predicate, value_type)
        table = session._session.index_table_bounded(index, *_side(lo), *_side(hi))
        remaining = n_rows
        for batch in table.batches():
            df = pl.DataFrame(batch)
            if predicate is not None:
                df = df.filter(predicate)
            if with_columns is not None:
                df = df.select(with_columns)
            if remaining is not None:
                df = df.head(remaining)
                remaining -= df.height
            yield df
            if remaining is not None and remaining <= 0:
                return

    return register_io_source(
        source, schema={"value": DTYPES[value_type], "path": pl.String()}
    )


def _side(bound: Bound) -> tuple[str | None, bool]:
    return (None, True) if bound is None else (json.dumps(bound[0]), bound[1])


def _bounds(predicate: pl.Expr, value_type: ValueType) -> tuple[Bound, Bound]:
    """Scan bounds that hold every row that matches `predicate`; None for an open side."""
    try:
        node = json.loads(predicate.meta.serialize(format="json"))
    except pl.exceptions.PolarsError:
        return None, None
    return _node_bounds(node, value_type)


def _node_bounds(node: Any, value_type: ValueType) -> tuple[Bound, Bound]:
    match node:
        case {"BinaryExpr": {"left": left, "op": "And", "right": right}}:
            lo1, hi1 = _node_bounds(left, value_type)
            lo2, hi2 = _node_bounds(right, value_type)
            return _tighter(lo1, lo2, lower=True), _tighter(hi1, hi2, lower=False)
        case {"BinaryExpr": {"left": {"Column": "value"}, "op": op, "right": lit}}:
            return _compare(op, lit, value_type)
        case {"BinaryExpr": {"left": lit, "op": op, "right": {"Column": "value"}}}:
            return _compare(FLIPPED.get(op), lit, value_type)
        case {
            "Function": {
                "input": [{"Column": "value"}, lo, hi],
                "function": {"Boolean": {"IsBetween": {"closed": str(closed)}}},
            }
        } if closed in CLOSED:
            lo_inclusive, hi_inclusive = CLOSED[closed]
            return (
                _bound(lo, lo_inclusive, value_type),
                _bound(hi, hi_inclusive, value_type),
            )
    return None, None


def _compare(op: str | None, lit: Any, value_type: ValueType) -> tuple[Bound, Bound]:
    match op:
        case "GtEq" | "Gt":
            return _bound(lit, op == "GtEq", value_type), None
        case "LtEq" | "Lt":
            return None, _bound(lit, op == "LtEq", value_type)
        case "Eq":
            bound = _bound(lit, True, value_type)
            return bound, bound
    return None, None


def _tighter(a: Bound, b: Bound, *, lower: bool) -> Bound:
    """The narrower of two lower (or upper) bounds; exclusive wins on a tie."""
    if a is None or b is None:
        return b if a is None else a
    if a[0] == b[0]:
        return a[0], a[1] and b[1]
    return a if (a[0] > b[0]) == lower else b


def _bound(node: Any, inclusive: bool, value_type: ValueType) -> Bound:
    value = _literal(node, value_type)
    return None if value is None else (value, inclusive)


def _is_constant(node: Any) -> bool:
    match node:
        case {"Literal": {"Scalar": _} | {"Dyn": _}}:
            return True
        case {"Cast": {"expr": expr}}:
            return _is_constant(expr)
    return False


def _literal(node: Any, value_type: ValueType) -> Any:
    """The raw JSON value of a scalar literal node, or None if it does not fit `value_type` exactly."""
    if not _is_constant(node):
        return None
    try:
        expr = pl.Expr.deserialize(io.StringIO(json.dumps(node)), format="json")
        series = pl.select(expr).to_series()
    except pl.exceptions.PolarsError:
        return None
    if (
        series.len() != 1
        or series.null_count() > 0
        or not _fits(series.dtype, value_type)
    ):
        return None
    if value_type == "timestamp":
        # a Python datetime keeps only microseconds
        return series.dt.epoch("ns").item()
    value = series.item()
    match value_type, value:
        case "int64", int() if I64_MIN <= value <= I64_MAX:
            return value
        case "float64", float() if math.isfinite(value):
            return value
        case "float64", int() if abs(value) <= 2**53:
            return float(value)
        case "bool" | "string", _:
            return value
    return None


def _fits(dtype: pl.DataType, value_type: ValueType) -> bool:
    """Polars compares a literal of this dtype with the column by value, as the scan does."""
    match value_type:
        case "int64":
            return dtype.is_integer()
        case "float64":
            return dtype.is_float() or dtype.is_integer()
        case "timestamp":
            # a coarser unit compares by truncation, so only ns gives an exact bound
            return (
                isinstance(dtype, pl.Datetime)
                and dtype.time_unit == "ns"
                and dtype.time_zone is not None
            )
        case "bool":
            return dtype == pl.Boolean
        case "string":
            return dtype == pl.String
