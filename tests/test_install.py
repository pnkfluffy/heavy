"""heavy install (router/install.py): ~/.local/bin/heavy, linked to this checkout, on PATH.

Each test runs heavy through a link to the checkout's folder, as its own process, with a temporary folder as the
passwd home and a chosen login shell, and reads what a user sees: the lines, the exit code, the link and the start
files of the shell.
"""
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HEAVY = os.path.realpath(os.path.join(ROOT, "router", "heavy.py"))
DRIVER = """import os, pwd, runpy, sys
home, shell, platform, checkout = sys.argv[1:5]
real = pwd.getpwuid(os.getuid())
fake = pwd.struct_passwd((real.pw_name, "x", real.pw_uid, real.pw_gid, "", home, shell))
pwd.getpwuid = lambda uid: fake
sys.platform = platform
sys.path.insert(0, os.path.join(checkout, "router"))
sys.argv = [os.path.join(checkout, "router", "heavy.py"), *sys.argv[5:]]
runpy.run_path(sys.argv[0], run_name="__main__")
"""


class Install(unittest.TestCase):
    def setUp(self):
        self.work = os.path.realpath(tempfile.mkdtemp(prefix="heavy-install-"))
        self.addCleanup(shutil.rmtree, self.work)
        self.home = os.path.join(self.work, "home")
        os.makedirs(self.home)
        self.alias = os.path.join(self.work, "alias")
        os.symlink(ROOT, self.alias)
        self.bin = os.path.join(self.home, ".local", "bin")
        self.link = os.path.join(self.bin, "heavy")
        self.path = "/usr/bin:/bin"

    def install(self, *argv, shell="/bin/sh", platform="linux", code=0):
        env = {**os.environ, "PATH": self.path, "HOME": os.path.join(self.work, "not-the-home")}
        env.pop("COMPUTE_ROUTING_CONFIG", None)
        run = subprocess.run([sys.executable, "-c", DRIVER, self.home, shell, platform, self.alias, "install", *argv],
                             env=env, capture_output=True, text=True, timeout=60)
        self.assertEqual(run.returncode, code, run.stdout + run.stderr)
        self.assertEqual(run.stderr, "")
        return run.stdout.splitlines()

    def read(self, name):
        with open(os.path.join(self.home, name), encoding="utf-8") as stream:
            return stream.read()

    def files(self):
        return sorted(name for name in os.listdir(self.home) if name != ".local")

    def test_with_the_folder_on_path_it_links_says_so_and_a_second_run_changes_nothing(self):
        self.path = self.bin + ":/usr/bin:/bin"
        self.assertEqual(self.install(), ["linked %s -> %s" % (self.link, HEAVY), "`heavy` is on your PATH"])
        self.assertEqual(os.readlink(self.link), HEAVY)
        self.assertEqual(self.install(), ["%s already links to %s: nothing changed" % (self.link, HEAVY),
                                          "`heavy` is on your PATH"])
        self.assertEqual(self.files(), [])
        run = subprocess.run(["sh", "-c", "heavy --version"], env={**os.environ, "PATH": self.path},
                             capture_output=True, text=True)
        self.assertTrue(run.stdout.startswith("heavy "), run.stdout + run.stderr)

    def test_a_file_or_a_link_of_another_program_stays_unless_force_and_an_old_heavy_link_is_replaced(self):
        self.path = self.bin
        os.makedirs(self.bin)
        with open(self.link, "w", encoding="utf-8") as stream:
            stream.write("mine\n")
        said = self.install(code=1)
        self.assertEqual(said, ["heavy install: %s is a file, not a link to a Heavy checkout; nothing changed "
                                "(--force replaces it)" % self.link])
        with open(self.link, encoding="utf-8") as stream:
            self.assertEqual(stream.read(), "mine\n")
        os.unlink(self.link)
        os.symlink("/usr/bin/true", self.link)
        self.assertIn("a link to /usr/bin/true", self.install(code=1)[0])
        self.assertEqual(self.install("--force")[0], "linked %s -> %s (it linked to /usr/bin/true)"
                         % (self.link, HEAVY))
        os.unlink(self.link)
        old = os.path.join(self.work, "old-heavy", "router", "heavy.py")
        os.symlink(old, self.link)
        self.assertEqual(self.install()[0], "linked %s -> %s (it linked to %s)" % (self.link, HEAVY, old))
        self.assertEqual(os.readlink(self.link), HEAVY)
        os.unlink(self.link)
        other = os.path.join(self.work, "other-heavy")
        os.makedirs(os.path.join(other, "router"))
        os.makedirs(os.path.join(other, "bin"))
        open(os.path.join(other, "router", "heavy.py"), "w").close()
        os.symlink("../router/heavy.py", os.path.join(other, "bin", "heavy"))
        os.symlink(os.path.join(other, "bin", "heavy"), self.link)
        self.assertEqual(self.install()[0], "linked %s -> %s (it linked to %s)"
                         % (self.link, HEAVY, os.path.join(other, "bin", "heavy")))
        self.assertEqual(os.readlink(self.link), HEAVY)

    def test_off_path_it_adds_one_marked_line_to_the_start_file_of_each_login_shell_once(self):
        for shell, platform, start, before in (("/bin/zsh", "darwin", ".zshrc", None),
                                               ("/usr/bin/bash", "linux", ".bashrc", None),
                                               ("/bin/bash", "darwin", ".profile", None),
                                               ("/bin/bash", "darwin", ".bash_profile", "alias ll=ls"),
                                               ("/bin/sh", "linux", ".profile", "umask 022")):
            with self.subTest(shell=shell, platform=platform):
                for name in self.files():
                    os.unlink(os.path.join(self.home, name))
                if before is not None:
                    with open(os.path.join(self.home, start), "w", encoding="utf-8") as stream:
                        stream.write(before)
                line = 'export PATH=%s:"$PATH"' % self.bin
                said = self.install(shell=shell, platform=platform)
                self.assertEqual(said[1:], ["%s is not on your PATH: added it to %s for new shells"
                                            % (self.bin, os.path.join(self.home, start)),
                                            "for this shell: run this line too, as only a new shell reads %s"
                                            % os.path.join(self.home, start), line])
                self.assertEqual(self.files(), [start])
                text = self.read(start)
                self.assertEqual(text, ("" if before is None else before + "\n") + line
                                 + "  # added by heavy install\n")
                again = self.install(shell=shell, platform=platform)
                self.assertEqual(again[1], "%s already adds %s to PATH: nothing changed"
                                 % (os.path.join(self.home, start), self.bin))
                self.assertEqual(self.read(start), text)
        found = subprocess.run(["sh", "-c", ". %s/.profile; command -v heavy" % self.home],
                               env={**os.environ, "PATH": "/usr/bin:/bin"}, capture_output=True, text=True)
        self.assertEqual(found.stdout.strip(), self.link)

    def test_fish_csh_and_tcsh_get_the_line_in_their_own_syntax_and_no_start_file(self):
        for shell, start, line in (("/usr/bin/fish", ".config/fish/config.fish", "set -gx PATH %s $PATH"),
                                   ("/bin/csh", ".cshrc", "setenv PATH %s:$PATH"),
                                   ("/bin/tcsh", ".tcshrc", "setenv PATH %s:$PATH")):
            with self.subTest(shell=shell):
                said = self.install(shell=shell)
                self.assertEqual(said[1:], ["%s is not on your PATH. Your login shell, %s, does not read ~/.profile, "
                                            "so heavy install changes no start file: add this line to %s, and run it "
                                            "in this shell too:" % (self.bin, os.path.basename(shell),
                                                                    os.path.join(self.home, start)),
                                            line % self.bin])
                self.assertEqual(self.files(), [])

    def test_a_start_file_that_cannot_be_read_or_changed_keeps_the_link_and_says_why_in_one_line(self):
        start = os.path.join(self.home, ".profile")
        line = 'export PATH=%s:"$PATH"' % self.bin
        for case, why in (("read-only", "Permission denied"), ("dangling link", "No such file or directory"),
                          ("not UTF-8", "it is not UTF-8 text"), ("a folder", "Is a directory")):
            with self.subTest(case=case):
                if os.path.isdir(start) and not os.path.islink(start):
                    os.rmdir(start)
                elif os.path.lexists(start):
                    os.unlink(start)
                if case == "read-only":
                    with open(start, "w", encoding="utf-8") as stream:
                        stream.write("umask 022\n")
                    os.chmod(start, 0o444)
                elif case == "dangling link":
                    os.symlink(os.path.join(self.work, "gone", "profile"), start)
                elif case == "not UTF-8":
                    with open(start, "wb") as stream:
                        stream.write(b"\xff\n")
                else:
                    os.mkdir(start)
                said = self.install(code=1)
                self.assertEqual(said[1:], ["the link is made, but %s is not on your PATH and %s could not be changed: "
                                            "%s; add the line below to it yourself" % (self.bin, start, why),
                                            "for this shell: run this line too", line])
                self.assertEqual(os.readlink(self.link), HEAVY)

    def test_the_temporary_link_has_a_name_of_its_own_and_is_gone_on_every_path(self):
        self.path = self.bin
        os.makedirs(self.bin)
        mine = os.path.join(self.bin, "heavy.heavy-install")
        with open(mine, "w", encoding="utf-8") as stream:
            stream.write("mine\n")
        self.install()
        os.unlink(self.link)
        os.mkdir(self.link)
        said = self.install("--force", code=1)
        self.assertTrue(said[0].startswith("heavy install: cannot link %s: " % self.link), said)
        self.assertEqual(sorted(os.listdir(self.bin)), ["heavy", "heavy.heavy-install"])
        with open(mine, encoding="utf-8") as stream:
            self.assertEqual(stream.read(), "mine\n")

    def test_no_profile_prints_the_line_and_writes_no_start_file(self):
        said = self.install("--no-profile", shell="/bin/zsh")
        self.assertEqual(said[1:], ["%s is not on your PATH: add this line to %s, and run it in this shell:"
                                    % (self.bin, os.path.join(self.home, ".zshrc")),
                                    'export PATH=%s:"$PATH"' % self.bin])
        self.assertEqual(self.files(), [])
        self.assertEqual(os.readlink(self.link), HEAVY)

    def test_help_documents_every_option_and_each_shell_rule(self):
        lines = self.install("--help")
        self.assertIn("usage: heavy install [--force] [--no-profile]", lines)
        for words in ("--force", "--no-profile", "~/.zshrc", "~/.bashrc", "~/.profile", "passwd", "exit codes",
                      "fish, csh, tcsh", "~/.config/fish/config.fish", "cannot be read or changed"):
            self.assertTrue(any(words in line for line in lines), words)

    def test_with_a_fleet_heavy_install_links_heavy_as_with_no_fleet(self):
        compute = os.path.join(self.home, ".config", "compute")
        os.makedirs(compute)
        with open(os.path.join(compute, "system.json"), "w", encoding="utf-8") as stream:
            stream.write('{"version": 1, "hosts": {"box": {"ssh": "box.invalid"}}}')
        self.path = self.bin + ":/usr/bin:/bin"
        self.assertEqual(self.install(), ["linked %s -> %s" % (self.link, HEAVY), "`heavy` is on your PATH"])
        self.assertEqual(os.readlink(self.link), HEAVY)


if __name__ == "__main__":
    unittest.main()
