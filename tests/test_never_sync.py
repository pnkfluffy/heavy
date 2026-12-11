"""Credential files stay on the caller: every sync path drops them, whatever the config says."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "router"))
import heavy

CREDENTIALS = (
    ".env", ".npmrc", ".netrc", ".git-credentials", ".pypirc", "kubeconfig", ".kube/config",
    ".docker/config.json", ".aws/credentials", ".aws/config", ".gem/credentials", "deploy/id_rsa",
    "deploy/id_ed25519", "deploy/id_ecdsa", "certs/server.pem", "certs/server.key", "certs/client.p12",
    "certs/client.pfx",
)
SOURCES = ("main.py", "src/app.py", "config/settings.json", ".env.example")


def write(root, names):
    for name in names:
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("fixture\n")


def git(root, *args):
    subprocess.run(["git", "-C", str(root), "-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid",
                    "-c", "commit.gpgsign=false", *args], check=True, capture_output=True)


class NeverSync(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name) / "repo"
        self.root.mkdir()

    def test_untracked_credentials_stay_and_sources_sync_without_config(self):
        git(self.root, "init", "-q")
        write(self.root, ["main.py", "tools/.npmrc"])
        git(self.root, "add", ".")
        git(self.root, "commit", "-qm", "fixture")
        write(self.root, SOURCES + CREDENTIALS)
        (self.root / "main.py").write_text("changed\n")
        for cfg in ({}, {"sync": {"never_sync_globs": [], "never_sync_untracked_globs": []}}):
            with self.subTest(cfg=cfg):
                files = heavy.list_files(str(self.root), cfg, True)
                self.assertEqual(sorted(files), sorted(SOURCES + ("tools/.npmrc",)))

    def test_folder_without_git_drops_credentials(self):
        write(self.root, SOURCES + CREDENTIALS)
        self.assertEqual(sorted(heavy.list_files(str(self.root), {}, False)), sorted(SOURCES))

    def test_allow_path_still_syncs_a_named_file_of_a_folder_without_git(self):
        write(self.root, ["main.py", ".npmrc"])
        cfg = {"sync": {"untracked_allow_paths": [".npmrc"]}}
        self.assertEqual(sorted(heavy.list_files(str(self.root), cfg, False)), [".npmrc", "main.py"])

    def test_named_ignored_folder_syncs_without_its_credentials(self):
        git(self.root, "init", "-q")
        write(self.root, [".gitignore", "out/run.sh", "out/.netrc", "out/.aws/credentials", "out/tls.key"])
        (self.root / ".gitignore").write_text("out/\n")
        extra = heavy.referenced_ignored(str(self.root), str(self.root), "sh out/run.sh", set(), {})
        self.assertEqual(extra, ["out/run.sh"])


if __name__ == "__main__":
    unittest.main()
