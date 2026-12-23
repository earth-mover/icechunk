"""Polars access to the indexes of spec version 3 repositories."""

import io
import json
from collections.abc import Iterator
from typing import Any

import polars as pl
from polars.io.plugins import register_io_source

from icechunk.query import Eq, Or, Query, Range
from icechunk.session import Session, table_filter

__all__ = ["scan_index"]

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
    `<=`, `==`, `is_between`, `is_in`, and `&` and `|` of these) narrow the scan to
    key ranges. The scan applies the full predicate to each batch, so the result is
    always `index_table` filtered by the predicate. It needs `polars` to be installed.
    Tested with Polars 2.1.

    A join reads the full index: Polars and DuckDB do not send the join keys to the
    scan. For a small frame of keys, filter with `is_in` first.

    >>> tiles = scan_index(session, "tile")  # doctest: +SKIP
    >>> mine = tiles.filter(pl.col("value").is_in(df["tile"].implode()))  # doctest: +SKIP
    >>> df.lazy().join(mine, left_on="tile", right_on="value").collect()  # doctest: +SKIP

    DuckDB pushes a ``WHERE`` into the lazy frame. The scan applies it. This needs
    ``pyarrow``, because DuckDB reads the schema through it. DuckDB collects the
    filtered rows once for each scan.

    >>> duckdb.sql("SELECT * FROM tiles WHERE value >= 'T02'")  # doctest: +SKIP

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
    schema = pl.Schema(session.index_table(index))

    def source(
        with_columns: list[str] | None,
        predicate: pl.Expr | None,
        n_rows: int | None,
        batch_size: int | None,
    ) -> Iterator[pl.DataFrame]:
        query = None if predicate is None else _to_query(predicate, index)
        table = session._session.index_table(index, *table_filter(query), superset=True)
        remaining = n_rows
        for batch in table._batches():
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

    return register_io_source(source, schema=schema)


def _to_query(predicate: pl.Expr, index: str) -> Query | None:
    """A query on `index` whose rows hold every row that `predicate` keeps; None for all rows."""
    try:
        node = json.loads(predicate.meta.serialize(format="json"))
    except pl.exceptions.PolarsError:
        return None
    return _node_query(node, index)


def _node_query(node: Any, index: str) -> Query | None:
    """Syntax translation only; the Rust filter applies all type rules to the literals."""
    match node:
        case {"BinaryExpr": {"left": left, "op": "And", "right": right}}:
            a, b = _node_query(left, index), _node_query(right, index)
            # a dropped side of `&` only widens the result
            return b if a is None else a if b is None else a & b
        case {"BinaryExpr": {"left": left, "op": "Or", "right": right}}:
            a, b = _node_query(left, index), _node_query(right, index)
            return None if a is None or b is None else a | b
        # DuckDB casts a timestamp column to the unit that it already has
        case {
            "BinaryExpr": {
                "left": {"Column": "value"}
                | {
                    "Function": {
                        "input": [{"Column": "value"}],
                        "function": {"TemporalExpr": {"CastTimeUnit": "Microseconds"}},
                    }
                },
                "op": op,
                "right": lit,
            }
        }:
            return _compare(op, _evaluate(lit), index)
        case {
            "Function": {
                "input": [{"Column": "value"}, lo, hi],
                "function": {"Boolean": {"IsBetween": {"closed": str(closed)}}},
            }
        } if closed in CLOSED:
            lo_lit, hi_lit = _evaluate(lo), _evaluate(hi)
            if lo_lit is None or hi_lit is None:
                return None
            return Range(index, lo_lit, hi_lit, *CLOSED[closed])
        case {
            "Function": {
                "input": [{"Column": "value"}, values],
                "function": {"Boolean": {"IsIn": {"nulls_equal": False}}},
            }
        }:
            items = _evaluate(values)
            if items is not None and isinstance(items.dtype, pl.List | pl.Array):
                items = items.explode()
            # an empty `Or` is invalid; no leaf keeps all rows
            if items is None or items.len() == 0:
                return None
            return Or(tuple(Eq(index, items.slice(i, 1)) for i in range(items.len())))
        # DuckDB wraps `IN` in this null test; a filter drops the null rows
        case {
            "Ternary": {
                "truthy": {"Literal": {"Scalar": {"Null": _}}},
                "falsy": falsy,
            }
        }:
            return _node_query(falsy, index)
    return None


def _compare(op: str, lit: pl.Series | None, index: str) -> Query | None:
    if lit is None:
        return None
    match op:
        case "GtEq" | "Gt":
            return Range(index, lo=lit, lo_inclusive=op == "GtEq")
        case "LtEq" | "Lt":
            return Range(index, hi=lit, hi_inclusive=op == "LtEq")
        case "Eq":
            return Eq(index, lit)
    return None


def _is_literal(node: Any) -> bool:
    """A literal under any casts and aliases."""
    match node:
        case {"Literal": {"Series": _} | {"Scalar": _} | {"Dyn": _}}:
            return True
        case {"Cast": {"expr": expr}} | {"Alias": [expr, _]}:
            return _is_literal(expr)
    return False


def _evaluate(node: Any) -> pl.Series | None:
    """The values of a constant node as a Series in their Polars type; None if not constant.
    The Rust filter takes a Series of one non-null value as a comparison literal."""
    if not _is_literal(node):
        return None
    try:
        expr = pl.Expr.deserialize(io.StringIO(json.dumps(node)), format="json")
        return pl.select(expr).to_series()
    except pl.exceptions.PolarsError:
        return None
