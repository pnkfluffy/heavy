"""A plug reply line that nests deeper than the JSON parser can follow (well under LINE_MAX) is an invalid reply:
offer says no and strikes the plug, start ends at prepare and cancels, as for any other broken line
(router/outside.py). One fake plug socket in this process; no plug code."""
import os
import shutil
import socket
import sys
import tempfile
import threading
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "router"))
import outside  # noqa: E402

DEEP = b"[" * 200000


class DeepReply(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="op-deep-")
        self.addCleanup(shutil.rmtree, self.root, True)
        self.rest_file = os.path.join(self.root, "rest.json")
        self.requests = []

    def plug(self, lines):
        """A plug that answers every request with lines(request)."""
        path = os.path.join(self.root, "%d.sock" % len(os.listdir(self.root)))
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(path)
        server.listen(8)
        self.addCleanup(server.close)

        def serve():
            while True:
                try:
                    conn, _ = server.accept()
                except OSError:
                    return
                with conn:
                    data = b""
                    while b"\n" not in data:
                        chunk = conn.recv(65536)
                        if not chunk:
                            break
                        data += chunk
                    self.requests.append(data)
                    try:
                        conn.sendall(b"".join(line + b"\n" for line in lines(data)))
                    except OSError:
                        pass
        threading.Thread(target=serve, daemon=True).start()
        return outside.Plug("deep", path)

    def test_offer_says_no_and_strikes_the_plug(self):
        plug = self.plug(lambda request: [b'{"v":1,"take":' + DEEP])
        found = outside.offer(plug, {"job": "j"}, {}, rest_file=self.rest_file)
        self.assertEqual((found.take, found.why), (False, "plug reply invalid: not JSON"))
        self.assertTrue(os.path.exists(self.rest_file), "the invalid reply counts against the plug")

    def test_start_ends_at_prepare_and_cancels_the_lease(self):
        def lines(request):
            if b'"op":"cancel"' in request:
                return [b'{"v":1,"confirmed":true,"why":null}']
            return [b'{"v":1,"ev":"accepted","lease":"L-1","machine":"m","cost":"free"}', b'{"v":1,"ev":' + DEEP]
        end = outside.start(self.plug(lines), {"job": "j", "deadline_s": 60}, lambda event: None,
                            rest_file=self.rest_file)
        self.assertTrue(end.infra)
        self.assertIn("plug reply invalid", end.why)
        self.assertTrue(any(b'"op":"cancel"' in one for one in self.requests), "heavy cancels the accepted lease")


if __name__ == "__main__":
    unittest.main()
