"""Generation fencing: old connections must never touch the new export."""

import unittest

from nbd_service import (
    Limits,
    NbdClient,
    NbdServer,
    OffsetOutOfRange,
    StaleGeneration,
    Volume,
)


BLOCK = 4096


class FencingTest(unittest.TestCase):
    def setUp(self):
        self.server = NbdServer()
        self.server.create_export("disk", BLOCK * 4)
        self.client = NbdClient(self.server, client_id="c1")
        self.conn = self.client.open("disk")

    def test_all_ops_fenced_after_rollover(self):
        old = self.conn.token
        self.server.rollover("disk", BLOCK * 8)
        for op in (
            lambda: self.server.read(old, 1, 0, BLOCK),
            lambda: self.server.write(old, 1, 0, b"x" * BLOCK),
            lambda: self.server.trim(old, 1, 0, BLOCK),
            lambda: self.server.flush(old, 1),
            lambda: self.server.disconnect(old),
        ):
            with self.assertRaises(StaleGeneration):
                op()

    def test_old_offset_write_cannot_reach_new_volume(self):
        # Old device has 4 blocks; new one has 8. A write at block 6 is valid
        # on the new device but must be rejected on the old token regardless.
        old = self.conn.token
        new_volume = Volume(BLOCK * 8)
        self.server.rollover("disk", BLOCK * 8, new_volume=new_volume)
        with self.assertRaises(StaleGeneration):
            self.server.write(old, 1, BLOCK * 6, b"q" * BLOCK)
        self.assertEqual(new_volume.read(BLOCK * 6, BLOCK), b"\x00" * BLOCK)

    def test_offsets_validated_against_current_generation_size(self):
        # An offset that fit the old (larger) device must fail range checks on
        # a smaller new generation, even with a freshly connected client.
        server = NbdServer()
        server.create_export(
            "disk", BLOCK * 8, volume=Volume(BLOCK * 8)
        )
        conn = NbdClient(server, client_id="c1").open("disk")
        conn.write(BLOCK * 6, b"z" * BLOCK)
        server.rollover(
            "disk", BLOCK * 2, new_volume=Volume(BLOCK * 2)
        )
        conn.reconnect()
        with self.assertRaises(OffsetOutOfRange):
            conn.write(BLOCK * 6, b"z" * BLOCK)

    def test_stale_disconnect_keeps_new_export_and_client(self):
        stale = self.conn.token
        self.server.rollover("disk", BLOCK * 4)
        newcomer = NbdClient(self.server, client_id="c2").open("disk")
        with self.assertRaises(StaleGeneration):
            self.server.disconnect(stale)
        self.assertTrue(self.server.export_exists("disk"))
        self.assertEqual(self.server.connection_count("disk"), 1)
        newcomer.write(0, b"n" * BLOCK)

    def test_reconnect_rejects_old_token_but_accepts_new_one(self):
        self.server.rollover("disk", BLOCK * 4)
        with self.assertRaises(StaleGeneration):
            self.server.read(self.conn.token, 1, 0, BLOCK)
        self.conn.reconnect()
        reply = self.conn.read(0, BLOCK)
        self.assertTrue(reply.ok)
        self.assertEqual(reply.generation_id, 1)

    def test_each_connection_belongs_to_one_generation(self):
        gen0_token = self.conn.token
        self.server.rollover("disk", BLOCK * 4)
        self.conn.reconnect()
        self.assertEqual(gen0_token.generation_id, 0)
        self.assertEqual(self.conn.token.generation_id, 1)
        self.assertEqual(self.server.current_generation_id("disk"), 1)

    def test_closed_connection_rejected(self):
        token = self.conn.token
        self.server.disconnect(token)
        from nbd_service import ConnectionClosed

        with self.assertRaises(ConnectionClosed):
            self.server.read(token, 1, 0, BLOCK)


if __name__ == "__main__":
    unittest.main()
