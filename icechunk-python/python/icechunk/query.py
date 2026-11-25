"""Index queries and index definitions (spec version 3 repositories)."""

import datetime
import numbers
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

__all__ = [
    "And",
    "Eq",
    "IndexDefinition",
    "IndexKind",
    "Intersects",
    "Missing",
    "Or",
    "Query",
    "Range",
    "UnsupportedIndex",
    "ValueType",
]

type ValueType = Literal["int64", "float64", "timestamp", "bool", "string"]
type IndexKind = Literal["btree"]


def query_value(value: Any) -> Any:
    """A query value as JSON: datetimes and dates as ISO 8601 strings (a naive
    datetime stays naive), numpy scalars as Python numbers."""
    match value:
        case datetime.datetime() | datetime.date():
            return value.isoformat()
        case bool() | int() | float() | str() | None:
            return value
        case numbers.Integral():
            return int(value)
        case numbers.Real():
            return float(value)
        case _:
            raise TypeError(f"unsupported query value type: {type(value).__name__}")


class QueryOps:
    def __and__(self, other: "Query") -> "And":
        return And((*and_items(self), *and_items(other)))

    def __or__(self, other: "Query") -> "Or":
        return Or((*or_items(self), *or_items(other)))


def and_items(q: Any) -> tuple["Query", ...]:
    return q.items if isinstance(q, And) else (q,)


def or_items(q: Any) -> tuple["Query", ...]:
    return q.items if isinstance(q, Or) else (q,)


@dataclass(frozen=True)
class Eq(QueryOps):
    """Nodes with `value` among the index's values."""

    index: str
    value: Any

    def to_json(self) -> dict[str, Any]:
        return {"eq": {"index": self.index, "value": query_value(self.value)}}


@dataclass(frozen=True)
class Range(QueryOps):
    """Nodes with a value `v` of the index in `lo <= v < hi`; a `None` bound is open."""

    index: str
    lo: Any = None
    hi: Any = None

    def to_json(self) -> dict[str, Any]:
        r: dict[str, Any] = {"index": self.index}
        if self.lo is not None:
            r["lo"] = query_value(self.lo)
        if self.hi is not None:
            r["hi"] = query_value(self.hi)
        return {"range": r}


@dataclass(frozen=True)
class Missing(QueryOps):
    """Nodes the index's `where` accepts that have no value in it; the index must
    have been created with `index_missing=True`."""

    index: str

    def to_json(self) -> dict[str, Any]:
        return {"missing": {"index": self.index}}


@dataclass(frozen=True)
class Intersects(QueryOps):
    """Nodes whose box intersects `bbox`, on an index with an ``xz2`` transform.

    `bbox` is ``[west, south, east, north]``; intervals are closed, and ``west >
    east`` wraps around the x extent (the antimeridian).
    """

    index: str
    bbox: Sequence[float]

    def to_json(self) -> dict[str, Any]:
        bbox = [query_value(v) for v in self.bbox]
        return {"intersects": {"index": self.index, "bbox": bbox}}


@dataclass(frozen=True)
class And(QueryOps):
    """Nodes matching every item."""

    items: tuple["Query", ...]

    def to_json(self) -> dict[str, Any]:
        return {"and": [i.to_json() for i in self.items]}


@dataclass(frozen=True)
class Or(QueryOps):
    """Nodes matching any item."""

    items: tuple["Query", ...]

    def to_json(self) -> dict[str, Any]:
        return {"or": [i.to_json() for i in self.items]}


type Query = Eq | Range | Missing | Intersects | And | Or


@dataclass(frozen=True)
class IndexDefinition:
    """An index of a spec version 3 repository, as stored in its snapshots.

    `selector` is an attribute JSON Pointer (`"/a/b"`) or `{"meta": "dtype" |
    "shape" | "dimension_names"}`; `where` and `transforms` are the JSON forms
    given to `Session.create_index`.
    """

    id: str
    name: str
    value_type: ValueType
    selector: str | dict[str, str]
    where: dict[str, Any] | None
    transforms: list[dict[str, Any]]
    strict: bool
    kind: IndexKind = "btree"
    index_missing: bool = False


@dataclass(frozen=True)
class UnsupportedIndex:
    """An index this version of Icechunk can't use: it can't be queried, and the branch can't be committed to.

    `definition` is the stored definition as text; `reason` says why it isn't
    understood.
    """

    id: str
    name: str
    kind: str
    kind_version: int
    definition: str
    reason: str


def definition_json(
    name: str,
    kind: IndexKind,
    value_type: ValueType,
    selector: str | dict[str, str],
    where: dict[str, Any] | None,
    transforms: list[dict[str, Any]] | None,
    strict: bool,
    index_missing: bool,
) -> dict[str, Any]:
    sel = {"attr": selector} if isinstance(selector, str) else selector
    d: dict[str, Any] = {
        "name": name,
        "kind": kind,
        "value_type": value_type,
        "pipeline": {"selector": sel, "transforms": transforms or []},
        "strict": strict,
        "index_missing": index_missing,
    }
    if where is not None:
        d["where"] = where
    return d


def definition_from_json(
    index_id: str, d: dict[str, Any]
) -> IndexDefinition | UnsupportedIndex:
    if d.get("unsupported", False):
        return UnsupportedIndex(
            id=index_id,
            name=d["name"],
            kind=d["kind"],
            kind_version=d["kind_version"],
            definition=d["definition"],
            reason=d["reason"],
        )
    sel = d["pipeline"]["selector"]
    return IndexDefinition(
        id=index_id,
        name=d["name"],
        value_type=d["value_type"],
        selector=sel.get("attr", sel),
        where=d.get("where"),
        transforms=d["pipeline"].get("transforms", []),
        strict=d.get("strict", False),
        kind=d.get("kind", "btree"),
        index_missing=d.get("index_missing", False),
    )
