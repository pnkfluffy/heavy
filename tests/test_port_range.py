"""each heavy job on a mini gets its own port range (HEAVY_PORT_BASE, HEAVY_PORT_COUNT)."""
import os
import socket
import sys
import tempfile
import unittest
from unittest import mock

# This file is in tests/ and not in router/: deploy.py refuses a new file in a managed section after enrollment.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router", "remote"))
import cr_remote


class PortRange(unittest.TestCase):
    def setUp(self):
        self.base, self.locks = cr_remote.BASE, list(cr_remote._PORT_LOCKS)
        self.temp = tempfile.TemporaryDirectory(prefix="ports-test-")
        cr_remote.BASE = self.temp.name
        del cr_remote._PORT_LOCKS[:]

    def tearDown(self):
        for handle in cr_remote._PORT_LOCKS:
            handle.close()
        cr_remote.BASE = self.base
        cr_remote._PORT_LOCKS[:] = self.locks
        self.temp.cleanup()

    def test_two_first_starts_can_finish_the_service_shims(self):
        for operation in ("rename", "symlink"):
            with self.subTest(operation=operation):
                cr_remote.BASE = os.path.join(self.temp.name, operation)
                publish = getattr(os, operation)

                def finish_other_start(source, target):
                    with mock.patch.object(os, operation, publish):
                        cr_remote.ensure_pgshim()
                    publish(source, target)

                with mock.patch.object(os, operation, finish_other_start):
                    directory = cr_remote.ensure_pgshim()
                for role in ("initdb", "postgres", "pg_isready", "createdb", "redis-server"):
                    command = os.path.join(directory, role)
                    self.assertTrue(os.access(command, os.X_OK))
                    with open(command) as stream:
                        self.assertEqual(stream.read(), cr_remote.PGSHIM)

    @mock.patch.object(socket, "socket")
    def test_two_jobs_get_two_ranges_and_an_ended_job_gives_its_range_back(self, probe):
        first = cr_remote.job_port_range(first=23000, last=23200)
        second = cr_remote.job_port_range(first=23000, last=23200)
        self.assertEqual(first, (23000, 20))
        self.assertEqual(second, (23020, 20))
        self.assertEqual(probe.return_value.bind.call_args_list,
                         [mock.call(("127.0.0.1", p)) for p in range(23000, 23040)])
        cr_remote._PORT_LOCKS[0].close()                      # the first runner ends
        del cr_remote._PORT_LOCKS[0]
        self.assertEqual(cr_remote.job_port_range(first=23000, last=23200)[0], first[0])

    def test_a_range_with_a_port_in_use_is_left_out(self):
        with mock.patch.object(socket, "socket") as probe:
            probe.return_value.bind.side_effect = [None] * 5 + [OSError()] + [None] * 20
            self.assertEqual(cr_remote.job_port_range(first=23400, last=23460), (23420, 20))
        with socket.socket() as busy:
            busy.bind(("127.0.0.1", 0))
            port = busy.getsockname()[1]
            self.assertIsNone(cr_remote.job_port_range(count=1, first=port, last=port + 1))

    @mock.patch.object(socket, "socket")
    def test_no_free_range_gives_none(self, probe):
        self.assertIsNotNone(cr_remote.job_port_range(first=23600, last=23620))
        self.assertIsNone(cr_remote.job_port_range(first=23600, last=23620))


if __name__ == "__main__":
    unittest.main()
