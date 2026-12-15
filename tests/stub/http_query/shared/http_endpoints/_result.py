from __future__ import annotations

import abc
import dataclasses
import json
import threading
import typing as t

from werkzeug import Response

from nutkit.backend.backend import DEFAULT_TIMEOUT

from ._base import (
    HttpEndpoint,
    serialize_any,
)

if t.TYPE_CHECKING:
    from werkzeug import Request

    from ..http_types import ProtocolVersion
    from ._base import (
        Notification,
        Plan,
        Profile,
    )

    T_Handler: t.TypeAlias = t.Callable[[Request], Response]


_HOLD_TIMEOUT_SECONDS = (
    None if DEFAULT_TIMEOUT is None else DEFAULT_TIMEOUT + 1
)


class ResultResponse(t.Protocol):
    fields: list[str] | None
    records: list[list[t.Any]] | None
    result_available_after: int | None
    result_consumed_after: int | None
    query_type: str | None
    plan: Plan | None
    profile: Profile | None
    notifications: list[Notification] | None
    errors: list[dict[str, object]] | None
    status_code: int | None

    def _get_counters(self, req: Request) -> t.Any: ...


@dataclasses.dataclass
class ResultParts:
    status_code: int
    fields: list[str] | None
    records: list[tuple[t.Any, ...]] | None
    summary: dict[str, t.Any]
    errors: list[dict[str, t.Any]] | None
    hold_after_first_record: threading.Event | None = None


def build_result_parts(
    res: ResultResponse,
    req: Request,
    version: ProtocolVersion,
    summary: dict[str, t.Any] | None = None,
    hold_after_first_record: threading.Event | None = None,
) -> ResultParts:
    summary = {} if summary is None else dict(summary)

    counters = res._get_counters(req)
    if counters is not None:
        summary["counters"] = counters
    if res.result_available_after is not None:
        summary["resultAvailableAfter"] = res.result_available_after
    if res.result_consumed_after is not None:
        summary["resultConsumedAfter"] = res.result_consumed_after
    if res.query_type is not None:
        summary["queryType"] = res.query_type
    if res.plan is not None:
        summary["queryPlan"] = res.plan.json_dict(version)
    if res.profile is not None:
        summary["profiledQueryPlan"] = res.profile.json_dict(version)
    if res.notifications is not None:
        summary["notifications"] = [
            notification.json_dict() for notification in res.notifications
        ]

    records = None
    if res.records is not None:
        records = [
            tuple(value.serialize(version) for value in record)
            for record in res.records
        ]
    errors = None
    if res.errors is not None:
        errors = [
            {k: serialize_any(v, version) for k, v in error.items()}
            for error in res.errors
        ]

    if res.status_code is not None:
        status_code = res.status_code
    else:
        status_code = 400 if res.errors else 202

    return ResultParts(
        status_code=status_code,
        fields=res.fields,
        records=records,
        summary=summary,
        errors=errors,
        hold_after_first_record=hold_after_first_record,
    )


class ResultWriter(abc.ABC):
    @abc.abstractmethod
    def respond(
        self, parts: ResultParts, headers: dict[str, str]
    ) -> Response: ...


class TypedJsonWriter(ResultWriter):
    def __init__(self, always_send_data: bool = False) -> None:
        self._always_send_data = always_send_data

    def respond(
        self, parts: ResultParts, headers: dict[str, str]
    ) -> Response:
        body: dict[str, t.Any] = {}
        data: dict[str, t.Any] = {}
        if parts.fields is not None:
            data["fields"] = parts.fields
        if parts.records is not None:
            data["values"] = parts.records
        if data or self._always_send_data:
            body["data"] = data
        body.update(parts.summary)
        if parts.errors is not None:
            body["errors"] = parts.errors
        return Response(
            json.dumps(body), status=parts.status_code, headers=headers
        )


class JsonlWriter(ResultWriter):
    def respond(
        self, parts: ResultParts, headers: dict[str, str]
    ) -> Response:
        if parts.status_code >= 300:
            error = {"$event": "Error", "_body": parts.errors or []}
            return Response(
                json.dumps(error),
                status=parts.status_code,
                headers=headers,
            )
        return Response(
            self._lines(parts),
            status=parts.status_code,
            headers=headers,
        )

    @classmethod
    def _lines(cls, parts: ResultParts) -> t.Iterator[str]:
        """
        Write the events as JSONL, sending each line as it is produced.

        With ``hold_after_first_record``, wait after the first Record until
        it is set, and end the stream there if it isn't set in time.
        """
        hold = parts.hold_after_first_record
        indent = ""
        for event in cls._events(parts):
            yield f"{indent}{json.dumps(event)}\n"
            indent = " "
            if hold is not None and event["$event"] == "Record":
                released = hold.wait(_HOLD_TIMEOUT_SECONDS)
                hold = None
                if not released:
                    return

    @staticmethod
    def _events(parts: ResultParts) -> t.Iterator[dict[str, t.Any]]:
        header = {} if parts.fields is None else {"fields": parts.fields}
        yield {"$event": "Header", "_body": header}
        for values in parts.records or ():
            yield {"$event": "Record", "_body": list(values)}
        if parts.errors:
            yield {"$event": "Error", "_body": parts.errors}
            return
        yield {"$event": "Summary", "_body": parts.summary}


class HttpResultEndpoint(HttpEndpoint, abc.ABC):
    _protocol_version: ProtocolVersion
    _jsonl: bool
    _always_send_data = False

    @abc.abstractmethod
    def _result_parts(
        self, req: Request, version: ProtocolVersion
    ) -> ResultParts: ...

    def _handler(self) -> T_Handler:
        writer: ResultWriter
        if self._jsonl:
            writer = JsonlWriter()
        else:
            writer = TypedJsonWriter(self._always_send_data)

        def handler(req: Request) -> Response:
            version = self._response_version(
                self._protocol_version, self._jsonl, req.headers
            )
            parts = self._result_parts(req, version)
            headers = self._version_as_header(version, jsonl=self._jsonl)
            return writer.respond(parts, headers)

        return handler
