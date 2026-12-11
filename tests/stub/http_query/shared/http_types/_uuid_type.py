from __future__ import annotations

import typing as t
import uuid

import typing_extensions as te

from nutkit import protocol as types

from ._base import (
    HttpType,
    ValueDict,
)
from ._protocol_version import ProtocolVersion

__all__ = ("Uuid",)


class Uuid(HttpType):
    value: uuid.UUID

    def __init__(self, value: uuid.UUID) -> None:
        self.value = value

    def serialize(
        self,
        protocol_version: ProtocolVersion,
    ) -> t.Any:
        return ValueDict("UUID", str(self.value)).serialize()

    @classmethod
    def _deserialize(
        cls,
        value: object,
        protocol_version: ProtocolVersion,
    ) -> te.Self | None:
        value_dict = ValueDict.deserialize(value)
        if value_dict is None:
            return None
        if value_dict.type_name != "UUID":
            return None

        v = value_dict.value
        if not isinstance(v, str):
            value_dict.invalid_value(f"must be string, was {type(v)}")
            return None
        try:
            return cls(uuid.UUID(v))
        except ValueError:
            value_dict.invalid_value(f"must be a UUID string, was {v!r}")
            return None

    @classmethod
    def _from_native(
        cls,
        value: object,
    ) -> te.Self | None:
        if isinstance(value, uuid.UUID):
            return cls(value)
        return None

    @classmethod
    def _from_cypher_type(cls, value: object) -> te.Self | None:
        if isinstance(value, types.CypherUUID):
            return cls(uuid.UUID(value.value))
        return None

    def __eq__(self, other: object) -> bool:
        if type(self) is type(other):
            return self.value == t.cast(Uuid, other).value
        return NotImplemented

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.value!s}>"
