"""The compiled code reuse of fast_tools keeps the loader's call signature on every Python version."""
import importlib.util
import os
import shutil
import sys
import tempfile
import types
import unittest
from importlib.machinery import SourceFileLoader

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fast_tools  # noqa: E402


class ReuseCompiledCode(unittest.TestCase):
    def setUp(self):
        if 'source_to_code' in SourceFileLoader.__dict__:
            self.addCleanup(setattr, SourceFileLoader, 'source_to_code', SourceFileLoader.source_to_code)
        else:
            self.addCleanup(delattr, SourceFileLoader, 'source_to_code')
        self.folder = tempfile.mkdtemp(prefix='fast-tools-test-')
        self.addCleanup(shutil.rmtree, self.folder, True)
        self.path = os.path.join(self.folder, 'loaded_by_path.py')
        with open(self.path, 'w') as stream:
            stream.write('VALUE = 41 + 1\n')

    def load(self):
        spec = importlib.util.spec_from_file_location('loaded_by_path', self.path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def test_a_module_loaded_by_path_runs_and_its_code_is_reused(self):
        fast_tools.reuse_compiled_code()
        self.assertEqual(self.load().VALUE, 42)
        self.assertEqual(self.load().VALUE, 42)
        loader = SourceFileLoader('loaded_by_path', self.path)
        data = loader.get_data(self.path)
        code = loader.source_to_code(data, self.path, _optimize=-1)
        self.assertIs(loader.source_to_code(data, self.path, _optimize=-1), code)
        self.assertIsNot(loader.source_to_code(b'VALUE = 7\n', self.path, _optimize=-1), code)

    def test_every_argument_reaches_the_loader_and_is_part_of_the_key(self):
        calls = []

        def compile_source(self, data, path, *args, **kwargs):
            calls.append((data, path, args, kwargs))
            return object()

        SourceFileLoader.source_to_code = compile_source
        fast_tools.reuse_compiled_code()
        loader = SourceFileLoader('loaded_by_path', self.path)
        three = loader.source_to_code(b'x = 1\n', self.path, _optimize=-1)
        four = loader.source_to_code(b'x = 1\n', self.path, -1)
        self.assertIs(loader.source_to_code(b'x = 1\n', self.path, _optimize=-1), three)
        self.assertIs(loader.source_to_code(b'x = 1\n', self.path, -1), four)
        self.assertIsNot(three, four)
        self.assertEqual(calls, [(b'x = 1\n', self.path, (), {'_optimize': -1}), (b'x = 1\n', self.path, (-1,), {})])



class ReuseGitReads(unittest.TestCase):
    def test_only_an_answer_about_one_commit_id_is_kept(self):
        commit, asked = 'a' * 40, []
        answers = {commit + ':f': (0, ''), commit + ':none': (128, "fatal: path 'none' does not exist in '%s'" % commit),
                   commit: (128, 'fatal: not a tree object'), 'main:f': (0, ''), commit + ':g': (128, 'fatal: bad object')}

        def run(args, error=None, timeout=None):
            asked.append(args[-1])
            return types.SimpleNamespace(returncode=answers[args[-1]][0], stderr=answers[args[-1]][1])

        tree = types.SimpleNamespace(_command=run)
        fast_tools.reuse_git_reads(tree)
        for repo in ('one', 'one', 'two'):
            for name in answers:
                tree._command(['git', '-C', repo, 'show', name])
        kept = [commit + ':f', commit + ':none']
        self.assertEqual({name: asked.count(name) for name in answers},
                         {name: 2 if name in kept else 3 for name in answers})


if __name__ == '__main__':
    unittest.main()
