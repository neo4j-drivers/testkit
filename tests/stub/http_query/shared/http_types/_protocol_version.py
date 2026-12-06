from __future__ import annotations

import enum
import functools

__all__ = ("ProtocolVersion",)


@functools.total_ordering
class ProtocolVersion(enum.Enum):
    V1_0 = "1.0"
    V1_1 = "1.1"
    V1_2 = "1.2"

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, ProtocolVersion):
            return NotImplemented
        return self._number() < other._number()

    def _number(self) -> tuple[int, ...]:
        return tuple(int(part) for part in self.value.split("."))
