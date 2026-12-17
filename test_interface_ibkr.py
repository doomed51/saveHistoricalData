import unittest
from unittest.mock import patch

import interface_ibkr


class TestConnectOrRaise(unittest.TestCase):
    @patch.object(interface_ibkr, 'IB')
    def test_connect_failure_raises_and_disconnects(self, ib_cls):
        ib_cls.return_value.connect.side_effect = ConnectionRefusedError('down')

        with self.assertRaises(ConnectionError):
            interface_ibkr.connect_or_raise()

        ib_cls.return_value.disconnect.assert_called_once()

    @patch.object(interface_ibkr, 'IB')
    def test_connects_with_host_port_and_client_id(self, ib_cls):
        result = interface_ibkr.connect_or_raise(
            clientId=11, host='10.0.0.2', port=7497
        )

        ib_cls.return_value.connect.assert_called_once_with(
            '10.0.0.2', 7497, clientId=11
        )
        self.assertIs(result, ib_cls.return_value)

    @patch.object(interface_ibkr, 'IB')
    def test_disconnect_cleanup_error_still_raises_connection_error(self, ib_cls):
        ib_cls.return_value.connect.side_effect = ConnectionRefusedError('down')
        ib_cls.return_value.disconnect.side_effect = RuntimeError('cleanup')

        with self.assertRaises(ConnectionError):
            interface_ibkr.connect_or_raise()

    @patch.object(interface_ibkr, 'IB', side_effect=RuntimeError('ctor'))
    def test_constructor_failure_raises_connection_error(self, ib_cls):
        with self.assertRaises(ConnectionError):
            interface_ibkr.connect_or_raise()

    @patch.object(interface_ibkr, 'connect_or_raise')
    def test_setup_connection_still_exits_on_failure(self, connect):
        connect.side_effect = ConnectionError('down')

        with self.assertRaises(SystemExit):
            interface_ibkr.setupConnection()

    @patch.object(interface_ibkr, 'IB', side_effect=RuntimeError('ctor'))
    def test_setup_connection_exits_when_constructor_fails(self, ib_cls):
        with self.assertRaises(SystemExit):
            interface_ibkr.setupConnection()

    @patch.object(interface_ibkr, 'connect_or_raise')
    def test_setup_connection_delegates_and_returns_client(self, connect):
        self.assertIs(interface_ibkr.setupConnection(clientId=11), connect.return_value)
        connect.assert_called_once_with(clientId=11)


if __name__ == '__main__':
    unittest.main()
