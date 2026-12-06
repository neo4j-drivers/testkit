from __future__ import annotations

import abc
import base64
import dataclasses
import json
import threading
import typing as t
import urllib.parse

import typing_extensions as te
from pytest_httpserver.httpserver import (
    HandlerType,
    RequestMatcher,
)
from werkzeug import Response
from werkzeug.datastructures import MIMEAccept
from werkzeug.http import parse_accept_header

from ..http_types import (
    HttpType,
    ProtocolVersion,
)

if t.TYPE_CHECKING:
    from werkzeug import Request
    from werkzeug.datastructures import Headers

    from nutkit import protocol as types

    from ..http_server import TestKitStubHttpServer

    T_Handler: t.TypeAlias = t.Callable[[Request], Response]


T = t.TypeVar("T")


__all__: tuple[str, ...] = (
    "AnyValue",
    "AutoRespond",
    "CountersMap",
    "CustomAuthToken",
    "HttpEndpoint",
    "MaybeNull",
    "Plan",
    "Position",
    "Profile",
    "ProtocolVersion",
    "serialize_any",
    "TestKitRequestMatcher",
    "url_encode",
)


@dataclasses.dataclass
class MaybeNull(t.Generic[T]):
    """
    Instruct a matcher to accept requests with this value missing/being None.

    E.g., ``MaybeNull({})`` is supposed to match json values ``null``, ``{}``,
    and omission of the key-value if inside an object.
    """

    value: T


if t.TYPE_CHECKING:
    TOptionalValue: t.TypeAlias = T | MaybeNull[T]

    __all__ += ("TOptionalValue",)


@dataclasses.dataclass
class AnyValue:
    pass


@dataclasses.dataclass
class AutoRespond:
    pass


@dataclasses.dataclass
class CountersMap:
    contains_updates: int = True
    nodes_created: int = 0
    nodes_deleted: int = 0
    properties_set: int = 0
    relationships_created: int = 0
    relationships_deleted: int = 0
    labels_added: int = 0
    labels_removed: int = 0
    indexes_added: int = 0
    indexes_removed: int = 0
    constraints_added: int = 0
    constraints_removed: int = 0
    contains_system_updates: int = False
    system_updates: int = 0

    def json_dict(self) -> dict[str, object]:
        return {
            "containsUpdates": self.contains_updates,
            "nodesCreated": self.nodes_created,
            "nodesDeleted": self.nodes_deleted,
            "propertiesSet": self.properties_set,
            "relationshipsCreated": self.relationships_created,
            "relationshipsDeleted": self.relationships_deleted,
            "labelsAdded": self.labels_added,
            "labelsRemoved": self.labels_removed,
            "indexesAdded": self.indexes_added,
            "indexesRemoved": self.indexes_removed,
            "constraintsAdded": self.constraints_added,
            "constraintsRemoved": self.constraints_removed,
            "containsSystemUpdates": self.contains_system_updates,
            "systemUpdates": self.system_updates,
        }


@dataclasses.dataclass
class Plan:
    identifiers: list[str] = dataclasses.field(default_factory=list)
    operator_type: str = "ProduceResults@neo4j"
    arguments: dict[str, HttpType] = dataclasses.field(default_factory=dict)
    children: list[Plan] = dataclasses.field(default_factory=list)

    def json_dict(
        self,
        protocol_version: ProtocolVersion,
    ) -> dict[str, object]:
        return {
            "identifiers": self.identifiers,
            "operatorType": self.operator_type,
            "arguments": {
                k: v.serialize(protocol_version)
                for k, v in self.arguments.items()
            },
            "children": [
                child.json_dict(protocol_version) for child in self.children
            ],
        }


@dataclasses.dataclass
class Profile:
    db_hits: int | None = 0
    records: int | None = 0
    has_page_cache_stats: bool = False
    page_cache_hits: int | None = 0
    page_cache_misses: int | None = 0
    page_cache_hit_ratio: float | None = 0.0
    time: int | None = 0
    identifiers: list[str] = dataclasses.field(default_factory=list)
    operator_type: str = "ProduceResults@neo4j"
    arguments: dict[str, HttpType] = dataclasses.field(default_factory=dict)
    children: list[Profile] = dataclasses.field(default_factory=list)

    def json_dict(
        self,
        protocol_version: ProtocolVersion,
    ) -> dict[str, object]:
        res: dict[str, object] = {
            "identifiers": self.identifiers,
            "operatorType": self.operator_type,
            "arguments": {
                k: v.serialize(protocol_version)
                for k, v in self.arguments.items()
            },
            "children": [
                child.json_dict(protocol_version) for child in self.children
            ],
        }
        if self.db_hits is not None:
            res["dbHits"] = self.db_hits
        if self.records is not None:
            res["records"] = self.records
        if self.has_page_cache_stats is not None:
            res["hasPageCacheStats"] = self.has_page_cache_stats
        if self.page_cache_hits is not None:
            res["pageCacheHits"] = self.page_cache_hits
        if self.page_cache_misses is not None:
            res["pageCacheMisses"] = self.page_cache_misses
        if self.page_cache_hit_ratio is not None:
            res["pageCacheHitRatio"] = self.page_cache_hit_ratio
        if self.time is not None:
            res["time"] = self.time
        return res


@dataclasses.dataclass
class Position:
    offset: int = -1
    line: int = -1
    column: int = -1

    def json_dict(self) -> dict[str, object]:
        return {
            "offset": self.offset,
            "line": self.line,
            "column": self.column,
        }


@dataclasses.dataclass
class Notification:
    code: str | None = "Neo.DatabaseError.General.UnknownError"
    description: str | None = "An unknown error occurred"
    severity: str = "N/A"
    title: str | None = "UnknownError"
    position: Position | None = dataclasses.field(default_factory=Position)
    category: str | None = None

    def json_dict(self) -> dict[str, object]:
        position = None if self.position is None else self.position.json_dict()
        result: dict[str, object] = {
            "code": self.code,
            "description": self.description,
            "severity": self.severity,
            "title": self.title,
            "position": position,
        }
        if self.category is not None:
            result["category"] = self.category
        return result


class TestKitRequestMatcher(RequestMatcher, abc.ABC):
    @abc.abstractmethod
    def pprint(self, prefix: str | None) -> str: ...

    @staticmethod
    def format_matcher(handler: RequestMatcher, prefix: str | None) -> str:
        if isinstance(handler, TestKitRequestMatcher):
            return handler.pprint(prefix)
        return f"{prefix or ''}{handler!r}"


class HttpEndpoint(abc.ABC):
    _server: TestKitStubHttpServer

    def _set_server(self, server: TestKitStubHttpServer) -> None:
        """Must be called before calling _matcher() or __handler()."""
        self._server = server

    @abc.abstractmethod
    def _matcher(self) -> RequestMatcher: ...

    @abc.abstractmethod
    def _handler(self) -> t.Callable[[Request], Response]: ...

    def install(
        self,
        server: TestKitStubHttpServer,
        handler_type: HandlerType = HandlerType.ORDERED,
    ) -> None:
        self._set_server(server)
        handler = server.expect(
            self._matcher(),
            handler_type=handler_type,
        )
        handler.respond_with_handler(self._handler())

    @staticmethod
    def _auth_to_header(
        auth: types.AuthorizationToken | CustomAuthToken,
    ) -> dict[str, str]:
        if isinstance(auth, CustomAuthToken):
            return auth.expected_headers
        if auth.scheme == "basic":
            username = auth.principal  # type: ignore
            password = auth.credentials  # type: ignore
            if getattr(auth, "realm", None) is not None:
                raise ValueError(
                    "Basic auth `realm` is not supported via HTTP"
                )
            auth_bytes = f"{username}:{password}".encode()
            b64_auth_bytes = base64.b64encode(auth_bytes).decode("ascii")
            return {"Authorization": f"Basic {b64_auth_bytes}"}
        if auth.scheme == "bearer":
            token = auth.credentials  # type: ignore
            return {"Authorization": f"Bearer {token}"}

        raise ValueError(
            f"Auth scheme {auth.scheme} is not supported via HTTP. "
            "Available schemes: basic, bearer"
        )

    @classmethod
    def _verify_version_header(
        cls,
        protocol_version: ProtocolVersion,
        headers: Headers,
    ) -> bool:
        content_type = headers.get("Content-Type")
        if content_type is None:
            return False
        if protocol_version == ProtocolVersion.V1_0:
            return content_type in {
                "application/vnd.neo4j.query",
                "application/vnd.neo4j.query.v1.0",
            }
        return content_type == _media_type(protocol_version)

    @classmethod
    def _version_as_header(
        cls,
        protocol_version: ProtocolVersion,
        jsonl: bool = False,
    ) -> dict[str, str]:
        media_type = _media_type(protocol_version)
        if jsonl:
            media_type += "+jsonl"
        return {"Content-Type": media_type}

    @classmethod
    def _jsonl_version(
        cls,
        max_version: ProtocolVersion,
        headers: Headers,
    ) -> ProtocolVersion | None:
        """
        Pick the newest typed JSONL version the request accepts.

        Versions above ``max_version`` are ignored, as are wildcards and
        media types with ``q=0``. Returns ``None`` if the request accepts none.
        """
        accept = parse_accept_header(
            ", ".join(headers.getlist("Accept")), MIMEAccept
        )
        accepted = {value for value, quality in accept if quality > 0}
        candidates = (v for v in ProtocolVersion if v <= max_version)
        for version in sorted(candidates, reverse=True):
            if f"{_media_type(version)}+jsonl" in accepted:
                return version
        return None

    @classmethod
    def _response_version(
        cls,
        protocol_version: ProtocolVersion,
        jsonl: bool,
        headers: Headers,
    ) -> ProtocolVersion:
        if not jsonl:
            return protocol_version
        version = cls._jsonl_version(protocol_version, headers)
        if version is None:
            raise ValueError("The request accepts no typed JSONL version")
        return version

    @classmethod
    def _respond(
        cls,
        body: dict[str, t.Any],
        status_code: int,
        protocol_version: ProtocolVersion,
        jsonl: bool,
        ends_early: bool = False,
        hold_after_first_record: threading.Event | None = None,
    ) -> Response:
        if not jsonl or status_code in {401, 406}:
            return Response(
                json.dumps(body),
                status=status_code,
                headers=cls._version_as_header(protocol_version),
            )
        headers = cls._version_as_header(protocol_version, jsonl=True)
        if status_code >= 300:
            error = {"$event": "Error", "_body": body.get("errors", [])}
            return Response(
                json.dumps(error), status=status_code, headers=headers
            )
        events = _jsonl_events(body, ends_early)
        return Response(
            _jsonl_lines(events, hold_after_first_record),
            status=status_code,
            headers=headers,
        )


def _media_type(protocol_version: ProtocolVersion) -> str:
    if protocol_version == ProtocolVersion.V1_0:
        return "application/vnd.neo4j.query"
    return f"application/vnd.neo4j.query.v{protocol_version.value}"


def _jsonl_events(
    body: dict[str, t.Any], ends_early: bool
) -> t.Iterator[dict[str, t.Any]]:
    """
    Split a buffered response body into the events of a JSONL stream.

    A body carrying ``errors`` ends with an Error event and no Summary, as a
    server does when a query fails after its stream has started.
    ``ends_early`` stops after the records, as a stream that is cut off does.
    """
    rest = dict(body)
    data = rest.pop("data", {})
    errors = rest.pop("errors", None)
    header = {"fields": data["fields"]} if "fields" in data else {}
    yield {"$event": "Header", "_body": header}
    for values in data.get("values", ()):
        yield {"$event": "Record", "_body": list(values)}
    if ends_early:
        return
    if errors:
        yield {"$event": "Error", "_body": errors}
        return
    yield {"$event": "Summary", "_body": rest}


def _jsonl_lines(
    events: t.Iterable[dict[str, t.Any]], hold: threading.Event | None
) -> t.Iterator[str]:
    """
    Write the events as JSONL, sending each line as it is produced.

    With ``hold``, wait after the first Record until it is set, and end the
    stream there if it isn't set within ``_HOLD_TIMEOUT_SECONDS``.
    """
    indent = ""
    for event in events:
        yield f"{indent}{json.dumps(event)}\n"
        indent = " "
        if hold is not None and event["$event"] == "Record":
            released = hold.wait(_HOLD_TIMEOUT_SECONDS)
            hold = None
            if not released:
                return


_HOLD_TIMEOUT_SECONDS = 5


class HttpEndpointStateful(HttpEndpoint, abc.ABC):
    @abc.abstractmethod
    def done(self) -> bool: ...


@dataclasses.dataclass
class CustomAuthToken:
    expected_headers: dict[str, str] = dataclasses.field(
        default_factory=dict, kw_only=True
    )


def is_str_dict(value: object) -> te.TypeGuard[dict[str, object]]:
    return isinstance(value, dict) and all(isinstance(k, str) for k in value)


def serialize_any(value: object, protocol_version: ProtocolVersion) -> object:
    if isinstance(value, HttpType):
        return value.serialize(protocol_version)
    elif isinstance(value, list):
        return [serialize_any(v, protocol_version) for v in value]
    elif isinstance(value, dict):
        return {
            k: serialize_any(v, protocol_version) for k, v in value.items()
        }
    else:
        return value


def url_encode(s: str) -> str:
    return urllib.parse.quote(s, safe="")
