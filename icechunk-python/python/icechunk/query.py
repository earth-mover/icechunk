"""Index queries and index definitions (spec version 3 repositories)."""

import datetime
import numbers
from dataclasses import dataclass
from typing import Any, Literal

__all__ = [
    "And",
    "Eq",
    "IndexDefinition",
    "Or",
    "Query",
    "Range",
    "ValueType",
]

type ValueType = Literal["int64", "float64", "timestamp", "bool", "string"]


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


type Query = Eq | Range | And | Or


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


def definition_json(
    name: str,
    value_type: ValueType,
    selector: str | dict[str, str],
    where: dict[str, Any] | None,
    transforms: list[dict[str, Any]] | None,
    strict: bool,
) -> dict[str, Any]:
    sel = {"attr": selector} if isinstance(selector, str) else selector
    d: dict[str, Any] = {
        "name": name,
        "value_type": value_type,
        "pipeline": {"selector": sel, "transforms": transforms or []},
        "strict": strict,
    }
    if where is not None:
        d["where"] = where
    return d


def definition_from_json(index_id: str, d: dict[str, Any]) -> IndexDefinition:
    sel = d["pipeline"]["selector"]
    return IndexDefinition(
        id=index_id,
        name=d["name"],
        value_type=d["value_type"],
        selector=sel.get("attr", sel),
        where=d.get("where"),
        transforms=d["pipeline"].get("transforms", []),
        strict=d.get("strict", False),
    )
