"""heavy install: put `heavy` on your PATH.

usage: heavy install [--force] [--no-profile]

  --force        replace a file, or a link of another program, at ~/.local/bin/heavy
  --no-profile   change no shell start file; print the line to add

Links ~/.local/bin/heavy to router/heavy.py of this Heavy checkout (the one you ran, through any path), and makes
~/.local/bin when it is missing. ~ is the home of your account in the passwd file, as for every file of Heavy, not
$HOME. A link to router/heavy.py of another Heavy checkout is replaced. A file or another link stays unless you give
--force.

When ~/.local/bin is not on your PATH, it adds one line, marked "added by heavy install", at the end of the start
file of your login shell (the shell of your account in the passwd file), and prints the command that gives this
shell the new PATH:
  zsh    ~/.zshrc, which every interactive zsh reads
  bash   on Linux ~/.bashrc, which the shell of each new terminal reads; on macOS, where a new terminal starts a
         login shell, the first of ~/.bash_profile and ~/.bash_login that exists, else ~/.profile, as bash reads them
  other  ~/.profile, which a POSIX login shell reads
A second run changes nothing and says so.

exit codes: 0 heavy is linked, 1 a file is in the way (see --force) or the link failed, 2 a wrong option
"""
import argparse
import os
import pwd
import shlex
import sys

HEAVY = os.path.join(os.path.dirname(os.path.realpath(__file__)), "heavy.py")
MARK = "  # added by heavy install"


def heavy_link(target):
    return os.path.basename(target) == "heavy.py" and os.path.basename(os.path.dirname(target)) == "router"


def profile(home, shell, platform):
    if shell == "zsh":
        return os.path.join(home, ".zshrc")
    if shell == "bash" and platform.startswith("linux"):
        return os.path.join(home, ".bashrc")
    if shell == "bash":
        found = [name for name in (".bash_profile", ".bash_login") if os.path.exists(os.path.join(home, name))]
        return os.path.join(home, (found or [".profile"])[0])
    return os.path.join(home, ".profile")


def link(path, force):
    """The line that says what happened to the link, or None when a file is in the way."""
    if os.path.islink(path):
        target = os.readlink(path)
        if os.path.realpath(path) == HEAVY:
            return "%s already links to %s: nothing changed" % (path, HEAVY)
        if not heavy_link(target) and not force:
            return None
        before = " (it linked to %s)" % target
    elif os.path.lexists(path):
        if not force:
            return None
        before = " (it replaced a file)"
    else:
        before = ""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fresh = path + ".heavy-install"
    if os.path.lexists(fresh):
        os.unlink(fresh)
    os.symlink(HEAVY, fresh)
    os.replace(fresh, path)
    return "linked %s -> %s%s" % (path, HEAVY, before)


def main(argv):
    parser = argparse.ArgumentParser(prog="heavy install", usage="heavy install [--force] [--no-profile]",
                                     add_help=False)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--no-profile", action="store_true")
    parser.add_argument("-h", "--help", action="store_true")
    args = parser.parse_args(argv)
    if args.help:
        print(__doc__.strip())
        return 0
    account = pwd.getpwuid(os.getuid())
    folder = os.path.join(account.pw_dir, ".local", "bin")
    path = os.path.join(folder, "heavy")
    try:
        said = link(path, args.force)
    except OSError as error:
        print("heavy install: cannot link %s: %s" % (path, error.strerror))
        return 1
    if said is None:
        what = "a link to %s" % os.readlink(path) if os.path.islink(path) else "a file"
        print("heavy install: %s is %s, not a link to a Heavy checkout; nothing changed (--force replaces it)"
              % (path, what))
        return 1
    print(said)
    if any(os.path.realpath(entry) == os.path.realpath(folder)
           for entry in os.environ.get("PATH", "").split(os.pathsep) if entry):
        print("`heavy` is on your PATH")
        return 0
    line = "export PATH=%s:\"$PATH\"" % shlex.quote(folder)
    start = profile(account.pw_dir, os.path.basename(account.pw_shell), sys.platform)
    if args.no_profile:
        print("%s is not on your PATH: add this line to %s, and run it in this shell:" % (folder, start))
        print(line)
        return 0
    try:
        with open(start, encoding="utf-8") as stream:
            text = stream.read()
    except FileNotFoundError:
        text = ""
    if line + MARK in text.splitlines():
        print("%s already adds %s to PATH: nothing changed" % (start, folder))
    else:
        with open(start, "a", encoding="utf-8") as stream:
            stream.write(("\n" if text and not text.endswith("\n") else "") + line + MARK + "\n")
        print("%s is not on your PATH: added it to %s for new shells" % (folder, start))
    print("for this shell: %s" % line)
    return 0
