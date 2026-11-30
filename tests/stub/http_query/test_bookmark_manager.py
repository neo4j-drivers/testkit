from __future__ import annotations

import typing as t
from contextlib import contextmanager

from nutkit import protocol as types
from nutkit.frontend import (
    BookmarkManager,
    Driver,
    Neo4jBookmarkManagerConfig,
)
from tests.shared import driver_feature
from tests.stub.http_query.shared import (
    http_types,
    HttpTestCase,
)
from tests.stub.http_query.shared.http_endpoint_builders import (
    TxEndpointBuilder,
)
from tests.stub.http_query.shared.http_endpoints import (
    HttpEndpoint,
    HttpQueryEndpoint,
    HttpSequenceEndpoint,
    HttpTxCommitEndpoint,
)
from tests.stub.http_query.shared.http_server import HandlerType

DB = "dba"
QUERY = "RETURN 1 AS n"
FIELDS = ["n"]
RECORDS: list[list[http_types.HttpType]] = [[http_types.Int(1)]]


def _make_query_endpoint(
    bookmarks_in: list[str], bookmarks_out: list[str]
) -> HttpEndpoint:
    return HttpQueryEndpoint(
        HttpQueryEndpoint.RequestData(
            db=DB,
            auth=HttpTestCase.AUTH,
            query=QUERY,
            bookmarks=bookmarks_in,
        ),
        HttpQueryEndpoint.ResponseData(
            fields=FIELDS,
            records=RECORDS,
            bookmarks=bookmarks_out,
        ),
    )


def _make_tx_endpoint(
    bookmarks_in: list[str], bookmarks_out: list[str]
) -> HttpEndpoint:
    return (
        TxEndpointBuilder(
            db=DB, auth=HttpTestCase.AUTH, bookmarks=bookmarks_in
        )
        .with_query(QUERY, FIELDS, RECORDS)
        .with_commit(bookmarks=bookmarks_out)
        .build()
    )


def _make_uncommitted_tx_endpoint(
    tx_id: str, bookmarks_in: list[str]
) -> HttpEndpoint:
    return (
        TxEndpointBuilder(
            db=DB,
            auth=HttpTestCase.AUTH,
            tx_id=tx_id,
            bookmarks=bookmarks_in,
        )
        .with_query(QUERY, FIELDS, RECORDS)
        .build()
    )


def _make_commit_endpoint(
    tx_id: str, bookmarks_out: list[str]
) -> HttpEndpoint:
    return HttpTxCommitEndpoint(
        HttpTxCommitEndpoint.RequestData(
            db=DB, tx_id=tx_id, auth=HttpTestCase.AUTH
        ),
        HttpTxCommitEndpoint.ResponseData(bookmarks=bookmarks_out),
    )


class TestBookmarkManager(HttpTestCase):
    required_features = (types.Feature.API_BOOKMARK_MANAGER,)

    def setUp(self) -> None:
        super().setUp()
        self._bookmark_managers: list[BookmarkManager] = []

    def tearDown(self) -> None:
        for bookmark_manager in self._bookmark_managers:
            bookmark_manager.close()
        self._bookmark_managers.clear()
        super().tearDown()

    def _new_bookmark_manager(
        self,
        initial_bookmarks: list[str] | None = None,
        bookmarks_supplier: t.Callable[[], list[str]] | None = None,
        bookmarks_consumer: t.Callable[[list[str]], None] | None = None,
    ) -> BookmarkManager:
        bookmark_manager = BookmarkManager(
            self._backend,
            Neo4jBookmarkManagerConfig(
                initial_bookmarks=initial_bookmarks,
                bookmarks_supplier=bookmarks_supplier,
                bookmarks_consumer=bookmarks_consumer,
            ),
        )
        self._bookmark_managers.append(bookmark_manager)
        return bookmark_manager

    @contextmanager
    def _driver_expecting(
        self, *endpoints: HttpEndpoint
    ) -> t.Generator[Driver]:
        with self.server() as server:
            server.install_discovery_endpoint()
            server.install_endpoint(
                HttpSequenceEndpoint(*endpoints),
                handler_type=HandlerType.PERMANENT,
            )
            with self.driver(server, self.AUTH) as driver:
                yield driver

    @staticmethod
    def _run_in_session(
        driver: Driver,
        bookmark_manager: BookmarkManager | None,
        bookmarks: list[str] | None = None,
    ) -> None:
        with driver.session(
            "w",
            database=DB,
            bookmarks=bookmarks,
            bookmark_manager=bookmark_manager,
        ) as session:
            list(session.run(QUERY))

    @staticmethod
    def _run_in_tx(
        driver: Driver,
        bookmark_manager: BookmarkManager | None,
        bookmarks: list[str] | None = None,
    ) -> None:
        with (
            driver.session(
                "w",
                database=DB,
                bookmarks=bookmarks,
                bookmark_manager=bookmark_manager,
            ) as session,
            session.begin_transaction() as tx,
        ):
            list(tx.run(QUERY))
            tx.commit()

    def test_should_keep_track_of_session_run(self) -> None:
        manager = self._new_bookmark_manager()
        with self._driver_expecting(
            _make_query_endpoint([], ["bm1"]),
            _make_query_endpoint(["bm1"], ["bm2"]),
            _make_query_endpoint(["bm2"], ["bm3"]),
        ) as driver:
            self._run_in_session(driver, manager)
            self._run_in_session(driver, manager)
            self._run_in_session(driver, manager)

    def test_should_keep_track_of_tx_in_sequence(self) -> None:
        manager = self._new_bookmark_manager()
        with self._driver_expecting(
            _make_tx_endpoint([], ["bm1"]),
            _make_tx_endpoint(["bm1"], ["bm2"]),
            _make_tx_endpoint(["bm2"], ["bm3"]),
        ) as driver:
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, manager)

    def test_should_not_replace_bookmarks_with_empty_bookmarks(self) -> None:
        manager = self._new_bookmark_manager()
        with self._driver_expecting(
            _make_tx_endpoint([], ["bm1"]),
            _make_tx_endpoint(["bm1"], []),
            _make_tx_endpoint(["bm1"], ["bm3"]),
        ) as driver:
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, manager)

    def test_should_send_all_bookmarks_and_replace_it_by_the_new_one(
        self,
    ) -> None:
        manager = self._new_bookmark_manager(
            initial_bookmarks=["first_bm", "adb:bm1"]
        )
        with self._driver_expecting(
            _make_tx_endpoint(["first_bm", "adb:bm1"], ["bm1"]),
            _make_tx_endpoint(["bm1"], ["bm2"]),
        ) as driver:
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, manager)

    def test_should_manage_explicitly_session_bookmarks(self) -> None:
        manager = self._new_bookmark_manager()
        with self._driver_expecting(
            _make_tx_endpoint([], ["bm1"]),
            _make_tx_endpoint(["bm1"], ["bm2"]),
            _make_tx_endpoint(["bm2", "unmanaged"], ["bm3"]),
            _make_tx_endpoint(["bm3"], ["bm4"]),
        ) as driver:
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, manager, bookmarks=[])
            self._run_in_tx(driver, manager, bookmarks=["bm2", "unmanaged"])
            self._run_in_tx(driver, manager)

    @driver_feature(types.Feature.API_DRIVER_EXECUTE_QUERY)
    def test_execute_query_should_chain_through_the_default_manager(
        self,
    ) -> None:
        with self._driver_expecting(
            _make_tx_endpoint([], ["bm1"]),
            _make_tx_endpoint(["bm1"], ["bm2"]),
        ) as driver:
            driver.execute_query(QUERY, database=DB)
            driver.execute_query(QUERY, database=DB)

    def test_should_keep_track_of_tx_in_parallel(self) -> None:
        manager = self._new_bookmark_manager()
        with self._driver_expecting(
            _make_uncommitted_tx_endpoint("tx1", []),
            _make_uncommitted_tx_endpoint("tx2", []),
            _make_commit_endpoint("tx1", ["bm1"]),
            _make_commit_endpoint("tx2", ["bm2"]),
            _make_tx_endpoint(["bm1", "bm2"], ["bm3"]),
        ) as driver:
            with (
                driver.session(
                    "w", database=DB, bookmark_manager=manager
                ) as session1,
                driver.session(
                    "w", database=DB, bookmark_manager=manager
                ) as session2,
            ):
                tx1 = session1.begin_transaction()
                list(tx1.run(QUERY))
                tx2 = session2.begin_transaction()
                list(tx2.run(QUERY))
                tx1.commit()
                tx2.commit()
            self._run_in_tx(driver, manager)

    def test_should_ignore_bookmark_manager_not_set_in_a_session(
        self,
    ) -> None:
        manager = self._new_bookmark_manager()
        with self._driver_expecting(
            _make_tx_endpoint([], ["bm1"]),
            _make_tx_endpoint([], ["bm2"]),
            _make_tx_endpoint(["unmanaged"], ["bm3"]),
            _make_tx_endpoint(["bm1"], ["bm4"]),
        ) as driver:
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, None)
            self._run_in_tx(driver, None, bookmarks=["unmanaged"])
            self._run_in_tx(driver, manager)

    def test_should_enrich_bookmarks_with_bookmark_supplier_result(
        self,
    ) -> None:
        supplier_calls = 0

        def supplier() -> list[str]:
            nonlocal supplier_calls
            supplier_calls += 1
            return ["extra", f"supplied{supplier_calls}"]

        manager = self._new_bookmark_manager(
            initial_bookmarks=["initial"], bookmarks_supplier=supplier
        )
        with self._driver_expecting(
            _make_tx_endpoint(["initial", "extra", "supplied1"], ["bm1"]),
            _make_tx_endpoint(["bm1", "extra", "supplied2"], ["bm2"]),
        ) as driver:
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, manager)

    def test_should_not_change_bmm_state_with_supplied_bookmarks(
        self,
    ) -> None:
        supplier_calls = 0

        def supplier() -> list[str]:
            nonlocal supplier_calls
            supplier_calls += 1
            return ["extra"] if supplier_calls == 2 else []

        manager = self._new_bookmark_manager(bookmarks_supplier=supplier)
        with self._driver_expecting(
            _make_tx_endpoint([], []),
            _make_tx_endpoint(["extra"], ["bm1"]),
            _make_tx_endpoint(["bm1"], ["bm2"]),
        ) as driver:
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, manager)

    def test_should_call_bookmarks_consumer_when_new_bookmarks_arrive(
        self,
    ) -> None:
        consumed: list[list[str]] = []
        manager = self._new_bookmark_manager(
            initial_bookmarks=["initial"], bookmarks_consumer=consumed.append
        )
        with self._driver_expecting(
            _make_tx_endpoint(["initial"], ["bm1"]),
            _make_tx_endpoint(["bm1"], ["bm2"]),
        ) as driver:
            self._run_in_tx(driver, manager)
            self._run_in_tx(driver, manager)

        self.assertEqual([["bm1"], ["bm2"]], consumed)

    def test_multiple_bookmark_manager(self) -> None:
        manager1 = self._new_bookmark_manager(initial_bookmarks=["initial1"])
        manager2 = self._new_bookmark_manager(initial_bookmarks=["initial2"])
        with self._driver_expecting(
            _make_tx_endpoint(["initial1"], ["bm1"]),
            _make_tx_endpoint(["initial2"], ["bm2"]),
            _make_tx_endpoint(["bm2"], ["bm3"]),
            _make_tx_endpoint(["bm1"], ["bm4"]),
        ) as driver:
            self._run_in_tx(driver, manager1)
            self._run_in_tx(driver, manager2)
            self._run_in_tx(driver, manager2)
            self._run_in_tx(driver, manager1)

    @driver_feature(types.Feature.API_DRIVER_EXECUTE_QUERY)
    def test_execute_query_should_not_chain_without_a_bookmark_manager(
        self,
    ) -> None:
        with self._driver_expecting(
            _make_tx_endpoint([], ["bm1"]),
            _make_tx_endpoint([], ["bm2"]),
        ) as driver:
            driver.execute_query(QUERY, database=DB, bookmark_manager=None)
            driver.execute_query(QUERY, database=DB, bookmark_manager=None)

    @driver_feature(types.Feature.API_DRIVER_EXECUTE_QUERY)
    def test_execute_query_should_chain_through_a_custom_manager(
        self,
    ) -> None:
        manager = self._new_bookmark_manager(initial_bookmarks=["initial"])
        with self._driver_expecting(
            _make_tx_endpoint(["initial"], ["bm1"]),
            _make_tx_endpoint(["bm1"], ["bm2"]),
        ) as driver:
            driver.execute_query(
                QUERY, database=DB, bookmark_manager=manager
            )
            driver.execute_query(
                QUERY, database=DB, bookmark_manager=manager
            )
