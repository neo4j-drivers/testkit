from contextlib import contextmanager

import nutkit.protocol as types
from nutkit.frontend import Driver
from tests.stub.shared import StubServer
from tests.stub.tx_lifetime.base import TxLifetimeBase


class TestTxLifetime(TxLifetimeBase):
    def setUp(self):
        super().setUp()
        self._server = StubServer(9000)

    def tearDown(self):
        # If test raised an exception this will make sure that the stub server
        # is killed and it's output is dumped for analysis.
        self._server.reset()
        super().tearDown()

    @contextmanager
    def _start_session(self, script):
        uri = "bolt://%s" % self._server.address
        driver = Driver(self._backend, uri,
                        types.AuthorizationToken("basic", principal="",
                                                 credentials=""))
        self._server.start(path=self.script_path("v4x4", script))
        session = driver.session("r", fetch_size=2)
        try:
            yield session
        finally:
            session.close()
            driver.close()

    def _test_unmanaged_tx(self, first_action, second_action):
        exc = None
        script = "tx_inf_results_until_end.script"
        with self._start_session(script) as session:
            tx = session.begin_transaction()
            res = tx.run("Query")
            res.consume()
            getattr(tx, first_action)()
            if second_action == "close":
                getattr(tx, second_action)()
            elif second_action == "run":
                with self.assertRaises(types.DriverError) as exc:
                    tx.run("Query").consume()
            else:
                with self.assertRaises(types.DriverError) as exc:
                    getattr(tx, second_action)()

        self._server.done()
        self.assertEqual(
            self._server.count_requests("ROLLBACK"),
            int(first_action in ["rollback", "close"])
        )
        self.assertEqual(
            self._server.count_requests("COMMIT"),
            int(first_action == "commit")
        )
        if exc is not None:
            self.assert_is_tx_closed_error(exc.exception)

    def test_unmanaged_tx_raises_tx_closed_exec(self):
        for first_action in ("commit", "rollback", "close"):
            for second_action in ("commit", "rollback", "close", "run"):
                with self.subTest(first_action=first_action,
                                  second_action=second_action):
                    self._test_unmanaged_tx(first_action, second_action)
                self._server.reset()
