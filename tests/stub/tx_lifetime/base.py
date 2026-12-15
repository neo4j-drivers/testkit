import nutkit.protocol as types
from tests.shared import (
    get_driver_name,
    TestkitTestCase,
)


class TxLifetimeBase(TestkitTestCase):
    def assert_is_tx_closed_error(self, exc):
        driver = get_driver_name()
        assert isinstance(exc, types.DriverError)
        if driver in ["python"]:
            self.assertEqual(exc.errorType,
                             "<class 'neo4j.exceptions.TransactionError'>")
            self.assertIn("closed", exc.msg.lower())
        elif driver in ["javascript", "go", "dotnet"]:
            self.assertIn("transaction", exc.msg.lower())
        elif driver in ["java"]:
            self.assertEqual(exc.errorType,
                             "org.neo4j.driver.exceptions.ClientException")
        elif driver in ["ruby"]:
            self.assertEqual(exc.errorType,
                             "Neo4j::Driver::Exceptions::ClientException")
        else:
            self.fail("no error mapping is defined for %s driver" % driver)

    def assert_is_tx_managed_error(self, exc):
        driver = get_driver_name()
        if driver in ["python"]:
            self.assertEqual(exc.errorType, "<class 'AttributeError'>")
            self.assertIn("managed", exc.msg.lower())
        elif driver in ["go"]:
            self.assertIn("retryable transaction", exc.msg.lower())
        else:
            self.fail("no error mapping is defined for %s driver" % driver)

    def assert_is_tx_terminated_error(self, exc):
        driver = get_driver_name()
        assert isinstance(exc, types.DriverError)
        if driver in ["dotnet"]:
            self.assertEqual(exc.errorType, "TransactionTerminatedError")
        else:
            self.fail("no error mapping is defined for %s driver" % driver)
