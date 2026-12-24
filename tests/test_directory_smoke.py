from __future__ import annotations

import socket
import threading
import unittest
import uuid

from speedtest.directory.server import DirectoryServer
from speedtest.net.framing import write_frame
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    DeregisterMessage,
    DirectoryAckMessage,
    DirectoryServersMessage,
    DiscoverMessage,
    ErrorCode,
    ErrorMessage,
    RegisterMessage,
    ServerEndpoint,
)


class DirectoryLiveSmokeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.server = DirectoryServer(
            host="127.0.0.1",
            port=0,
            max_workers=8,
            allow_replace=False,
        )
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            name="dir-smoke-server",
            daemon=True,
        )
        self.thread.start()

        # Wait briefly until listener socket binds an ephemeral port.
        for _ in range(50):
            host, port = self.server.bound_address
            if port != 0:
                break
            self.thread.join(timeout=0.02)

        self.host, self.port = self.server.bound_address
        self.assertNotEqual(self.port, 0, "DirectoryServer failed to bind ephemeral port")
        self.codec = JsonFrameCodec()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.thread.join(timeout=3.0)
        self.assertFalse(self.thread.is_alive(), "DirectoryServer thread did not exit cleanly")

    def _connect(self) -> socket.socket:
        sock = socket.create_connection((self.host, self.port), timeout=3.0)
        sock.settimeout(3.0)
        return sock

    def test_empty_register_duplicate_discover_deregister_and_malformed(self) -> None:
        with self._connect() as sock:
            # 1. Empty registry discovery
            req_id = f"req-{uuid.uuid4().hex[:8]}"
            self.codec.send_message(sock, DiscoverMessage(request_id=req_id))
            resp = self.codec.recv_message(sock)
            self.assertIsInstance(resp, DirectoryServersMessage)
            assert isinstance(resp, DirectoryServersMessage)
            self.assertEqual(resp.request_id, req_id)
            self.assertEqual(resp.servers, ())

            # 2. Register two servers
            ep1 = ServerEndpoint("srv-1", "127.0.0.1", 7001, 7002)
            ep2 = ServerEndpoint("srv-2", "127.0.0.1", 7101, 7102)

            self.codec.send_message(sock, RegisterMessage(request_id="r1", server=ep1))
            ack1 = self.codec.recv_message(sock)
            self.assertIsInstance(ack1, DirectoryAckMessage)

            self.codec.send_message(sock, RegisterMessage(request_id="r2", server=ep2))
            ack2 = self.codec.recv_message(sock)
            self.assertIsInstance(ack2, DirectoryAckMessage)

            # 3. Duplicate server_id rejected
            self.codec.send_message(sock, RegisterMessage(request_id="r-dup", server=ep1))
            dup_resp = self.codec.recv_message(sock)
            self.assertIsInstance(dup_resp, ErrorMessage)
            assert isinstance(dup_resp, ErrorMessage)
            self.assertEqual(dup_resp.code, ErrorCode.DUPLICATE_SERVER_ID)

            # 4. Discover both servers
            self.codec.send_message(sock, DiscoverMessage(request_id="d2"))
            disc = self.codec.recv_message(sock)
            self.assertIsInstance(disc, DirectoryServersMessage)
            assert isinstance(disc, DirectoryServersMessage)
            self.assertEqual({s.server_id for s in disc.servers}, {"srv-1", "srv-2"})

            # 5. Malformed JSON returns ERROR without dropping connection
            write_frame(sock, b"{not-valid-json")
            bad_resp = self.codec.recv_message(sock)
            self.assertIsInstance(bad_resp, ErrorMessage)
            assert isinstance(bad_resp, ErrorMessage)
            self.assertEqual(bad_resp.code, ErrorCode.INVALID_JSON)

            # 6. Deregister srv-1 and verify remaining entry
            self.codec.send_message(sock, DeregisterMessage(request_id="del-1", server_id="srv-1"))
            del_ack = self.codec.recv_message(sock)
            self.assertIsInstance(del_ack, DirectoryAckMessage)

            self.codec.send_message(sock, DiscoverMessage(request_id="d3"))
            disc_after = self.codec.recv_message(sock)
            self.assertIsInstance(disc_after, DirectoryServersMessage)
            assert isinstance(disc_after, DirectoryServersMessage)
            self.assertEqual([s.server_id for s in disc_after.servers], ["srv-2"])


if __name__ == "__main__":
    unittest.main()
