"""Typed dataclass representations for the four Phase 2.2 Orion-style SCOs."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Union

if TYPE_CHECKING:
    from .types import DataType


class _OmittedSentinel:
    """Distinct sentinel separating an omitted default from an explicit None (null)."""

    def __repr__(self) -> str:
        return "OMITTED"


OMITTED = _OmittedSentinel()


@dataclass(frozen=True)
class AddAttrOp:
    """Orion-style ADD ATTR operation on a single top-level field."""

    collection: str
    attribute: str
    data_type: DataType | None = None
    default_value: Any = OMITTED
    selector_variations: tuple[str, ...] = field(default_factory=tuple)
    for_all: bool = False


@dataclass(frozen=True)
class DeleteFeatureOp:
    """Orion-style DELETE operation on one or more top-level fields."""

    collection: str
    attributes: tuple[str, ...]
    selector_variations: tuple[str, ...] = field(default_factory=tuple)
    for_all: bool = False

    def __post_init__(self) -> None:
        if isinstance(self.attributes, str):
            object.__setattr__(self, "attributes", (self.attributes,))
        elif not isinstance(self.attributes, tuple):
            object.__setattr__(self, "attributes", tuple(self.attributes))


@dataclass(frozen=True)
class RenameFeatureOp:
    """Orion-style RENAME operation on a single top-level field."""

    collection: str
    source_attribute: str
    target_attribute: str
    selector_variations: tuple[str, ...] = field(default_factory=tuple)
    for_all: bool = False


@dataclass(frozen=True)
class CastAttrOp:
    """Orion-style CAST ATTR operation on one or more top-level fields."""

    collection: str
    attributes: tuple[str, ...]
    target_type: DataType
    selector_variations: tuple[str, ...] = field(default_factory=tuple)
    for_all: bool = False

    def __post_init__(self) -> None:
        if isinstance(self.attributes, str):
            object.__setattr__(self, "attributes", (self.attributes,))
        elif not isinstance(self.attributes, tuple):
            object.__setattr__(self, "attributes", tuple(self.attributes))


SchemaChangeOperation = Union[
    AddAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    CastAttrOp,
]
