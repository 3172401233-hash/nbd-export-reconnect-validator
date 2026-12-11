"""Boundary cases where journal replay meets new-generation geometry."""

import unittest

from nbd_service import (
    ConnectionClosed,
    NbdClient,
    NbdServer,
    OffsetOutOfRange,
    StaleGeneration,
    Volume,
)


BLOCK = 4096


class BoundaryTest(unittest.TestCase):
    def test_replayed_request_still_range_checked_on_new_generation(self):
        server = NbdServer()
        server.create_export(
            "disk", BLOCK * 8, volume=Volume(BLOCK * 8)
        )
        conn = NbdClient(server, client_id="c1").open("disk")
        # Record a successful write under request id 5 at block 6 (valid on
        # the old, larger device).
        reply = server.write(conn.token, 5, BLOCK * 6, b"a" * BLOCK)
        self.assertTrue(reply)
        # Shrink the device; block 6 no longer exists.
        server.rollover(
            "disk", BLOCK * 2, new_volume=Volume(BLOCK * 2)
        )
        conn.reconnect()
        # Even though the journal remembers request 5 as successful, the
        # geometry check must run first and reject the stale offset rather
        # than silently returning the cached verdict.
        with self.assertRaises(OffsetOutOfRange):
            server.write(conn.token, 5, BLOCK * 6, b"a" * BLOCK)

    def test_disconnect_only_closes_calling_connection(self):
        server = NbdServer()
        server.create_export("disk", BLOCK * 2)
        first = NbdClient(server, client_id="c1").open("disk")
        second = NbdClient(server, client_id="c2").open("disk")
        server.disconnect(first.token)
        self.assertEqual(server.connection_count("disk"), 1)
        # The surviving connection continues to serve I/O.
        self.assertTrue(server.write(second.token, 1, 0, b"k" * BLOCK))
        self.assertTrue(server.export_exists("disk"))

    def test_double_disconnect_is_an_error_not_export_removal(self):
        server = NbdServer()
        server.create_export("disk", BLOCK * 2)
        conn = NbdClient(server).open("disk")
        token = conn.token
        server.disconnect(token)
        from nbd_service import ConnectionClosed

        with self.assertRaises(ConnectionClosed):
            server.disconnect(token)
        self.assertTrue(server.export_exists("disk"))

    def test_unknown_export_and_removed_export(self):
        server = NbdServer()
        from nbd_service import UnknownExport

        with self.assertRaises(UnknownExport):
            server.connect("ghost")
        server.create_export("disk", BLOCK)
        server.remove_export("disk")
        with self.assertRaises(UnknownExport):
            server.connect("disk")

    def test_old_token_against_recreated_export_is_fenced(self):
        server = NbdServer()
        server.create_export("disk", BLOCK)
        conn = NbdClient(server, client_id="c1").open("disk")
        token = conn.token
        server.remove_export("disk")
        server.create_export("disk", BLOCK)
        # Either way the stale token is rejected before touching the new
        # export's volume: fenced by generation, or unknown as a connection.
        with self.assertRaises((StaleGeneration, ConnectionClosed)):
            server.read(token, 1, 0, BLOCK)


if __name__ == "__main__":
    unittest.main()
