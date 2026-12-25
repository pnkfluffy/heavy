"""The dependency boundary of the published tree.

Core code imports only the Python standard library and modules of this tree, names no overflow provider or
notifier product outside the adapter folders (nor do the setup guides), and names no network host other than the code host. The known
exceptions below are open leaks: each entry states what removes it. A new exception fails, and so does an entry
that no longer matches (delete it when its leak is fixed).
"""
import ast
import os
import re
import subprocess
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import admission_surface  # noqa: E402

# The standard library's module names. Python 3.9, /usr/bin/python3 on a Mac, has no sys.stdlib_module_names: there
# the router's own list answers (the built-in modules and the standard library folder's entries).
STANDARD = admission_surface.standard_modules()

NOT_CORE = re.compile(r"""(^|/)(tests?|testdata)/|(^|/)test_[^/]*$|\.test\.mjs$|\.md$|^\.github/|^(LICENSE|NOTICE|VERSION)$""")
SETUP_DOCS = ("README.md",)
ADAPTERS = ("router/providers/", "pipeline/adapters/", "router/notify.py", "watcher/notify.mjs")

PRODUCTS = re.compile(r"\b(cloudvm|cloudflare|wrangler|durable ?objects?|slack|discord|pagerduty|ntfy|pushover"
                      r"|aws|ec2|gcp|azure|hetzner)\b", re.I)
HOSTS = re.compile(r"""https?://([a-z0-9.-]+)|["']((?:[a-z0-9-]+\.)+(?:com|net|org|io|dev|cloud|ai))["']"""
                   r"""|["'](\d{1,3}(?:\.\d{1,3}){3})["']""")
ALLOWED_HOSTS = {
    "github.com": "the code host (gh and Git)",
    "api.github.com": "the code host API, for a release source of the dashboard",
    "nodejs.org": "the Node runtime that every job gets on its PATH, downloaded once per job host and version",
    "json-schema.org": "a schema identifier, never fetched",
    "www.w3.org": "an SVG namespace, never fetched",
    "www.apple.com": "a property list DTD identifier, never fetched",
    "www.apache.org": "the licence text",
    "docs.github.com": "GitHub's runner price page, a link on the Gate page's cost card, never fetched",
    "127.0.0.1": "this machine",
    "0.0.0.0": "this machine",
}

KNOWN_IMPORTS = {
    ("router/agent_inplace.py", "agent_run"): "the in-place agent watcher is private; guard off_path() like enter()",
    ("router/heavy.py", "runner_inventory"): "--runner-inventory is a private command; drop it from the public CLI",
}
KNOWN_PRODUCTS = {
    "router/heavy.py": (5, "copy hygiene requires the .wrangler cache folder; make runtime_stray_dirs a project setting"),
    "router/cleanup.py": (1, "the .wrangler cache folder is skipped by name"),
    "router/git_seed_common.py": (2, "the CLI credential files that never sync are named by path"),
    "router/remote/cr_remote.py": (6, "the .wrangler folder"),
    "pipeline/engine/config.py": (4, "the cloudflare-worker release driver; move it to a release adapter"),
    "pipeline/engine/schema/factory.v2.schema.json": (4, "the cloudflare-worker release driver schema"),
    "ciq/units/ciq.service": (1, "a unit description names the provider"),
    "dashboard/factory/web_remote.py": (2, "a private project's batch reader"),
    "dashboard/factory/reds.py": (3, "the provider's Actions runner labels"),
}


def tracked_files():
    try:
        listed = subprocess.run(["git", "-C", ROOT, "ls-files", "-z"], capture_output=True, check=True).stdout
        return sorted(os.fsdecode(listed).split("\0")[:-1])
    except (OSError, subprocess.CalledProcessError):
        out = []
        for folder, dirs, files in os.walk(ROOT):
            dirs[:] = [d for d in dirs if d not in (".git", "__pycache__", "node_modules")]
            out += [os.path.relpath(os.path.join(folder, name), ROOT).replace(os.sep, "/") for name in files]
        return sorted(out)


def links_to_checked(rel, checked):
    """A link whose target is a file that this test checks, so the target's own entry checks its text."""
    path = os.path.join(ROOT, rel)
    target = os.path.relpath(os.path.realpath(path), os.path.realpath(ROOT)).replace(os.sep, "/")
    return os.path.islink(path) and target in checked


def published_files():
    core = [rel for rel in tracked_files() if not NOT_CORE.search(rel)]
    checked = {rel for rel in core if not os.path.islink(os.path.join(ROOT, rel))}
    return [rel for rel in core if not links_to_checked(rel, checked)]


def text_of(rel):
    try:
        with open(os.path.join(ROOT, rel), encoding="utf-8") as stream:
            return stream.read()
    except UnicodeDecodeError:
        return ""


def local_modules():
    names = set()
    for rel in tracked_files():
        parts = rel.split("/")
        names.update(parts[:-1])
        if rel.endswith(".py"):
            names.add(parts[-1][:-3])
    return names


def guarded(node, parents):
    while node in parents:
        node = parents[node]
        if isinstance(node, ast.Try) and any(
                handler.type is None or "ImportError" in ast.dump(handler.type) or "Exception" in ast.dump(handler.type)
                for handler in node.handlers):
            return True
    return False


class CoreBoundary(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.files = published_files()

    def test_core_parses_as_python_3_10(self):
        failed = []
        for rel in (rel for rel in tracked_files() if rel.endswith(".py")):
            try:
                ast.parse(text_of(rel), rel, feature_version=(3, 10))
            except SyntaxError as error:
                failed.append("%s:%s %s" % (rel, error.lineno, error.msg))
        self.assertEqual(failed, [], "the core promises Python 3.10")

    def test_core_imports_only_the_standard_library_and_this_tree(self):
        local = local_modules()
        found = {}
        for rel in self.files:
            if not rel.endswith(".py"):
                continue
            tree = ast.parse(text_of(rel), rel)
            parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    names = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and not node.level:
                    names = [node.module]
                else:
                    continue
                for name in names:
                    top = name.split(".")[0]
                    if top in STANDARD or top in local or top == "__future__" or guarded(node, parents):
                        continue
                    found[(rel, top)] = node.lineno
        self.assertEqual(sorted(set(found) - set(KNOWN_IMPORTS)), [], "core imports a module outside the standard "
                         "library and this tree; keep it in an adapter or guard it as optional")
        self.assertEqual(sorted(set(KNOWN_IMPORTS) - set(found)), [], "fixed: delete the entry from KNOWN_IMPORTS")

    def test_core_names_no_provider_or_notifier_outside_the_adapters(self):
        self.maxDiff = None
        counts = {}
        for rel in self.files + [rel for rel in SETUP_DOCS if os.path.isfile(os.path.join(ROOT, rel))]:
            if rel.startswith(ADAPTERS):
                continue
            hits = len(PRODUCTS.findall(text_of(rel)))
            if hits:
                counts[rel] = hits
        self.assertEqual(counts, {rel: count for rel, (count, _) in KNOWN_PRODUCTS.items()},
                         "a provider or notifier name outside router/providers/, pipeline/adapters/ or the notify "
                         "adapters; move the code to an adapter, or lower KNOWN_PRODUCTS when a leak is fixed")

    def test_core_names_no_network_host_but_the_code_host(self):
        found = []
        for rel in self.files:
            for number, line in enumerate(text_of(rel).splitlines(), 1):
                for match in HOSTS.finditer(line.lower()):
                    host = next(group for group in match.groups() if group)
                    if host in ALLOWED_HOSTS or host.endswith((".invalid", ".example", ".test", ".local")) \
                            or host.startswith(("example.", "192.0.2.", "198.51.100.", "203.0.113.")) \
                            or "." not in host or "$" in host or "{" in host:
                        continue
                    found.append("%s:%d %s" % (rel, number, host))
        self.assertEqual(found, [], "a host outside ALLOWED_HOSTS; add it there with its feature, or remove it")


if __name__ == "__main__":
    unittest.main()
