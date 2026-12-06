from __future__ import annotations

import threading

from nutkit import protocol as types
from tests.stub.http_query.shared import (
    http_types,
    HttpTestCase,
)
from tests.stub.http_query.shared.http_endpoint_builders import (
    TxEndpointBuilder,
)
from tests.stub.http_query.shared.http_endpoints import (
    CountersMap,
    HttpQueryEndpoint,
    Notification,
)
from tests.stub.http_query.shared.http_server import HandlerType
from tests.stub.http_query.shared.http_types import ProtocolVersion

DB = "neo4j"
QUERY = "UNWIND range(1, 3) AS n RETURN n"
FIELDS = ["n"]
ERROR: dict[str, object] = {
    "code": "Neo.ClientError.Statement.ArithmeticError",
    "message": "/ by zero",
}


def _ints(*values: int) -> list[list[http_types.HttpType]]:
    return [[http_types.Int(value)] for value in values]


def _cypher_ints(*values: int) -> list[list[types.CypherInt]]:
    return [[types.CypherInt(value)] for value in values]


def _streamed_query_endpoint(
    response: HttpQueryEndpoint.ResponseData,
) -> HttpQueryEndpoint:
    return HttpQueryEndpoint(
        HttpQueryEndpoint.RequestData(
            db=DB, auth=HttpTestCase.AUTH, query=QUERY
        ),
        response,
        protocol_version=ProtocolVersion.V1_1,
        request_version=ProtocolVersion.V1_0,
        jsonl=True,
    )


class TestStreaming(HttpTestCase):
    required_features = (types.Feature.HTTP_QUERY_API_JSONL,)

    def test_auto_commit_result(self) -> None:
        with self.server() as server:
            for values in ((1, 2, 3), ()):
                with (
                    self.subTest(values=values),
                    self.server_session(server),
                ):
                    endpoint = _streamed_query_endpoint(
                        HttpQueryEndpoint.ResponseData(
                            fields=FIELDS,
                            records=_ints(*values),
                            bookmarks=["bookmark:1"],
                        )
                    )
                    server.install_discovery_endpoint()
                    server.install_endpoint(
                        endpoint, handler_type=HandlerType.ONESHOT
                    )
                    with (
                        self.driver(server, self.AUTH) as driver,
                        driver.session("w", database=DB) as session,
                    ):
                        result = session.run(QUERY)
                        keys = result.keys()
                        records = result.list()
                        bookmarks = session.last_bookmarks()

                    self.assertEqual(keys, FIELDS)
                    self.assertEqual(
                        [record.values for record in records],
                        _cypher_ints(*values),
                    )
                    self.assertEqual(bookmarks, ["bookmark:1"])

    def test_records_reach_the_caller_before_the_stream_ends(self) -> None:
        release = threading.Event()
        endpoint = _streamed_query_endpoint(
            HttpQueryEndpoint.ResponseData(
                fields=FIELDS,
                records=_ints(1, 2, 3),
                hold_after_first_record=release,
            )
        )

        with self.server() as server:
            server.install_discovery_endpoint()
            server.install_endpoint(endpoint, handler_type=HandlerType.ONESHOT)
            with (
                self.driver(server, self.AUTH) as driver,
                driver.session("w", database=DB) as session,
            ):
                result = session.run(QUERY)
                first = result.next()
                release.set()
                rest = result.list()

        self.assertEqual(first.values, [types.CypherInt(1)])
        self.assertEqual(
            [record.values for record in rest], _cypher_ints(2, 3)
        )

    def test_consume_reads_the_summary_without_reading_records(self) -> None:
        notification = Notification(
            code="Neo.ClientNotification.Statement.CartesianProduct",
            severity="INFORMATION",
        )
        endpoint = _streamed_query_endpoint(
            HttpQueryEndpoint.ResponseData(
                fields=FIELDS,
                records=_ints(1, 2, 3),
                bookmarks=["bookmark:1"],
                counters=CountersMap(nodes_created=3),
                query_type="rw",
                notifications=[notification],
            )
        )

        with self.server() as server:
            server.install_discovery_endpoint()
            server.install_endpoint(endpoint, handler_type=HandlerType.ONESHOT)
            with (
                self.driver(server, self.AUTH) as driver,
                driver.session("w", database=DB) as session,
            ):
                summary = session.run(QUERY).consume()
                bookmarks = session.last_bookmarks()

        self.assertEqual(summary.counters.nodes_created, 3)
        self.assertEqual(summary.query_type, "rw")
        self.assertEqual(len(summary.notifications), 1)
        self.assertEqual(
            summary.notifications[0].get("code"), notification.code
        )
        self.assertEqual(bookmarks, ["bookmark:1"])

    def test_records_before_a_failed_stream_are_delivered(self) -> None:
        with self.server() as server:
            for cut_off in (False, True):
                with (
                    self.subTest(cut_off=cut_off),
                    self.server_session(server),
                ):
                    if cut_off:
                        response = HttpQueryEndpoint.ResponseData(
                            fields=FIELDS, records=_ints(1, 2), ends_early=True
                        )
                    else:
                        response = HttpQueryEndpoint.ResponseData(
                            fields=FIELDS,
                            records=_ints(1, 2),
                            errors=[ERROR],
                            status_code=202,
                        )
                    endpoint = _streamed_query_endpoint(response)
                    server.install_discovery_endpoint()
                    server.install_endpoint(
                        endpoint, handler_type=HandlerType.ONESHOT
                    )
                    with (
                        self.driver(server, self.AUTH) as driver,
                        driver.session("w", database=DB) as session,
                    ):
                        result = session.run(QUERY)
                        first = result.next()
                        second = result.next()
                        with self.assertRaises(types.DriverError) as exc:
                            result.next()

                    self.assertEqual(first.values, [types.CypherInt(1)])
                    self.assertEqual(second.values, [types.CypherInt(2)])
                    if not cut_off:
                        self.assertEqual(exc.exception.code, ERROR["code"])

    def test_error_before_the_stream_starts(self) -> None:
        endpoint = _streamed_query_endpoint(
            HttpQueryEndpoint.ResponseData(errors=[ERROR], status_code=400)
        )

        with self.server() as server:
            server.install_discovery_endpoint()
            server.install_endpoint(endpoint, handler_type=HandlerType.ONESHOT)
            with (
                self.driver(server, self.AUTH) as driver,
                driver.session("w", database=DB) as session,
            ):
                with self.assertRaises(types.DriverError) as exc:
                    result = session.run(QUERY)
                    result.keys()

        self.assertEqual(exc.exception.code, ERROR["code"])

    def test_transaction_results(self) -> None:
        query2 = "RETURN 4 AS n"
        with self.server() as server:
            for read_first_before_second_run in (True, False):
                with (
                    self.subTest(
                        read_first_before_second_run=(
                            read_first_before_second_run
                        )
                    ),
                    self.server_session(server),
                ):
                    tx_endpoint = (
                        TxEndpointBuilder(db=DB, auth=self.AUTH)
                        .with_query(QUERY, FIELDS, _ints(1, 2, 3), jsonl=True)
                        .with_query(query2, FIELDS, _ints(4), jsonl=True)
                        .with_commit(bookmarks=["bookmark:2"])
                        .build()
                    )
                    server.install_discovery_endpoint()
                    server.install_endpoint(
                        tx_endpoint, handler_type=HandlerType.PERMANENT
                    )
                    with (
                        self.driver(server, self.AUTH) as driver,
                        driver.session("w", database=DB) as session,
                    ):
                        tx = session.begin_transaction()
                        result1 = tx.run(QUERY)
                        if read_first_before_second_run:
                            records1 = result1.list()
                            records2 = tx.run(query2).list()
                        else:
                            records2 = tx.run(query2).list()
                            records1 = result1.list()
                        tx.commit()
                        bookmarks = session.last_bookmarks()

                    self.assertEqual(
                        [record.values for record in records1],
                        _cypher_ints(1, 2, 3),
                    )
                    self.assertEqual(
                        [record.values for record in records2],
                        _cypher_ints(4),
                    )
                    self.assertEqual(bookmarks, ["bookmark:2"])

    def test_mid_stream_error_terminates_the_transaction(self) -> None:
        tx_endpoint = (
            TxEndpointBuilder(db=DB, auth=self.AUTH)
            .with_query(
                QUERY,
                FIELDS,
                _ints(1),
                query_errors=[ERROR],
                query_status_code=202,
                jsonl=True,
            )
            .build()
        )

        with self.server() as server:
            server.install_discovery_endpoint()
            server.install_endpoint(
                tx_endpoint, handler_type=HandlerType.PERMANENT
            )
            with (
                self.driver(server, self.AUTH) as driver,
                driver.session("w", database=DB) as session,
            ):
                tx = session.begin_transaction()
                result = tx.run(QUERY)
                first = result.next()
                with self.assertRaises(types.DriverError) as fetch_exc:
                    result.next()
                with self.assertRaises(types.DriverError):
                    tx.run("RETURN 1 AS n")
                tx.close()

        self.assertEqual(first.values, [types.CypherInt(1)])
        self.assertEqual(fetch_exc.exception.code, ERROR["code"])
