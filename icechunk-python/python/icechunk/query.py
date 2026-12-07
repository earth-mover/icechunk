"""Index queries and index definitions (spec version 3 repositories)."""

import datetime
import json
import numbers
from dataclasses import dataclass
from typing import Any, Literal

__all__ = [
    "And",
    "Eq",
    "IndexDefinition",
    "IndexKind",
    "Missing",
    "Or",
    "Query",
    "Range",
    "UnsupportedIndex",
    "ValueType",
]

type ValueType = Literal["int64", "float64", "timestamp", "bool", "string"]
type IndexKind = Literal["btree"]


@dataclass(frozen=True)
class ArrowLiteral:
    """Placeholder for an object with `__arrow_c_stream__`.

    `to_wire` puts it in the literal list.
    """

    value: Any


def query_value(value: Any) -> Any:
    """A query value as JSON: datetimes and dates as ISO 8601 strings (a naive
    datetime stays naive), numpy scalars as Python numbers, an Arrow object as an
    `ArrowLiteral`."""
    if hasattr(value, "__arrow_c_stream__"):
        return ArrowLiteral(value)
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
    """Nodes with `value` among the index's values.

    In `Session.index_table(where=...)` only, a `value` with `__arrow_c_stream__` is an
    Arrow literal. `Session.query` raises `TypeError` for it. The index uses the stored
    value with no index pipeline. It must hold exactly one non-null value of a type
    that fits the index. The NaN rule of JSON floats does not apply.
    A query with an Arrow literal is not hashable. Its `==` can raise an error.
    """

    index: str
    value: Any

    def to_json(self) -> dict[str, Any]:
        return {"eq": {"index": self.index, "value": query_value(self.value)}}


@dataclass(frozen=True)
class Range(QueryOps):
    """Nodes with a value `v` of the index in `lo <= v < hi`; a `None` bound is open.

    `lo_inclusive=False` changes `lo <=` to `lo <`. `hi_inclusive=True` changes
    `< hi` to `<= hi`. In `Session.query`, the range selects nodes. In a table filter,
    it selects rows. In a table filter only, a bound with `__arrow_c_stream__` is an
    Arrow literal: see `Eq`.
    One leaf cannot mix JSON and Arrow literals.
    A query with an Arrow literal is not hashable. Its `==` can raise an error.
    """

    index: str
    lo: Any = None
    hi: Any = None
    lo_inclusive: bool = True
    hi_inclusive: bool = False

    def to_json(self) -> dict[str, Any]:
        r: dict[str, Any] = {"index": self.index}
        if self.lo is not None:
            r["lo"] = query_value(self.lo)
        if self.hi is not None:
            r["hi"] = query_value(self.hi)
        if self.lo is not None and not self.lo_inclusive:
            r["lo_inclusive"] = False
        if self.hi is not None and self.hi_inclusive:
            r["hi_inclusive"] = True
        return {"range": r}


@dataclass(frozen=True)
class Missing(QueryOps):
    """Nodes the index's `where` accepts that have no value in it; the index must
    have been created with `index_missing=True`."""

    index: str

    def to_json(self) -> dict[str, Any]:
        return {"missing": {"index": self.index}}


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


type Query = Eq | Range | Missing | And | Or


def to_wire(q: Query) -> tuple[str, list[object]]:
    """The JSON of `q` with each Arrow literal as `{"arrow": i}`, and the literals."""
    literals: list[object] = []

    def arrow(v: object) -> dict[str, int]:
        if not isinstance(v, ArrowLiteral):
            raise TypeError(f"not JSON serializable: {type(v).__name__}")
        literals.append(v.value)
        return {"arrow": len(literals) - 1}

    return json.dumps(q.to_json(), default=arrow), literals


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
