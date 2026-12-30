import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "router", "remote"))
import cr_remote


class NodeInstall(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        (self.base / "node").mkdir()
        (self.base / "tmp").mkdir()
        base = mock.patch.object(cr_remote, "BASE", str(self.base))
        base.start()
        self.addCleanup(base.stop)
        self.version = "22.23.5"
        self.archive = f"node-v{self.version}-linux-x64"
        self.dest = self.base / "node" / f"v{self.version}"
        linux = mock.patch.object(cr_remote, "LINUX", True)
        linux.start()
        self.addCleanup(linux.stop)

    def test_rejects_invalid_versions_before_accessing_the_cache_or_starting_processes(self):
        versions = ("22.23", "v22.23.5", "２２.23.5", "22.23.5\n", "22.23.5; echo hostile", "../22.23.5")
        with mock.patch.object(cr_remote.os.path, "exists") as exists:
            for version in versions:
                with self.subTest(version=version), self.assertRaisesRegex(ValueError, "invalid Node version"):
                    cr_remote.ensure_node(version)
            exists.assert_not_called()

    def attempt_install(self, curl_status=0, tar_status=0):
        def extract(command, stdin, check):
            self.assertEqual(command[:3], ["tar", "-xz", "-C"])
            self.assertIs(stdin, download.stdout)
            self.assertTrue(check)
            if tar_status:
                raise subprocess.CalledProcessError(tar_status, command)
            binary = Path(command[3], self.archive, "bin", "node")
            binary.parent.mkdir(parents=True)
            binary.touch()

        curl = ["curl", "-fsSL", "--", f"https://nodejs.org/dist/v{self.version}/{self.archive}.tar.gz"]
        download = mock.MagicMock(args=curl)
        download.wait.return_value = curl_status
        with mock.patch.object(cr_remote.platform, "machine", return_value="x86_64"), \
             mock.patch.object(cr_remote.subprocess, "Popen") as popen, \
             mock.patch.object(cr_remote.subprocess, "run", side_effect=extract):
            popen.return_value.__enter__.return_value = download
            if curl_status or tar_status:
                with self.assertRaises(subprocess.CalledProcessError) as failure:
                    cr_remote.ensure_node(self.version)
                self.assertEqual(failure.exception.returncode, tar_status or curl_status)
                self.assertFalse(self.dest.exists())
            else:
                self.assertEqual(cr_remote.ensure_node(self.version), str(self.dest / "bin"))
                self.assertTrue((self.dest / "bin" / "node").is_file())
            popen.assert_called_once_with(curl, stdout=subprocess.PIPE)
        self.assertEqual(download.kill.call_count, bool(tar_status))
        self.assertEqual(list((self.base / "tmp").iterdir()), [])

    def test_download_failure_cannot_publish_even_if_tar_succeeds(self):
        self.attempt_install(curl_status=18)

    def test_extraction_failure_stops_download_and_allows_retry(self):
        self.attempt_install(tar_status=2)
        self.attempt_install()


if __name__ == "__main__":
    unittest.main()
