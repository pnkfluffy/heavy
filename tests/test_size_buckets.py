"""Use peak history for the declared CPU size so large jobs do not inflate small reservations."""
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'router'))
import gate_capacity
import heavy
import peak_admission as pa
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

COMMAND = "python3 -c 'import json, sys\nvalue = json.loads(sys.argv[1])'"
REPO = T('example__{web}')


def rows(count, peak, size=None, repo=None, memory=None):
    family = pa.family_of(COMMAND)
    out = []
    for index in range(count):
        row = {'class': 'compute', 'cmd': COMMAND, 'host': T('{mini1}'), 'repo': repo, 'signature_family': family,
               'ts': '2026-01-18T10:%02d:00+00:00' % (index % 60),
               'resources': dict(cpu_peak=peak, memory_peak_gb=memory or peak)}
        if size:
            row['signature_size'] = size
        out.append(row)
    return out


def config():
    return json.loads((ROOT / 'config' / 'routing.json').read_text())


class SizeKeyTests(unittest.TestCase):
    def test_declared_values_round_to_half_cpu_steps(self):
        self.assertEqual(pa.size_key('3.5'), 'declared-3.5')
        self.assertEqual(pa.size_key(9.5), 'declared-9.5')
        self.assertEqual(pa.size_key(2.4), 'declared-2.5')
        self.assertEqual(pa.size_key('0.1'), 'declared-0.5')
        for value in (None, '', 'x', 0, '0', 'nan', 'inf', -3):
            self.assertIsNone(pa.size_key(value))

    def test_signature_carries_size_only_when_declared(self):
        self.assertNotIn('size', pa.signature(REPO, 'compute', COMMAND, T('{web}-thin-1')))
        self.assertEqual(pa.signature(REPO, 'compute', COMMAND, T('{web}-thin-1'), declared='3.5')['size'], 'declared-3.5')


class SizedLookupTests(unittest.TestCase):
    def setUp(self):
        self.settings = pa.SETTINGS
        self.assertEqual(self.settings['size_min_samples'], 10)

    def reserve(self, history, declared):
        sig = pa.signature(None, 'compute', COMMAND, T('{web}-thin-1'), declared=declared)
        return pa.reserve(history, sig, 'test', COMMAND, self.settings, declared=declared, cores=10)

    def test_small_gate_uses_its_own_measured_peak_and_large_gate_keeps_its_peak(self):
        history = pa.PeakHistory(rows(100, 9.4, 'declared-9.5') + rows(12, 1.6, 'declared-3.5'), self.settings)
        self.assertEqual(self.reserve(history, '3.5'), (3.5, 'coarse+size', 12))
        cpus, source, samples = self.reserve(history, '9.5')
        self.assertEqual((cpus, source, samples), (9.65, 'coarse+size', 100))

    def test_declaration_is_the_floor_and_a_heavy_small_bucket_charges_its_peak(self):
        history = pa.PeakHistory(rows(12, 6.0, 'declared-3.5') + rows(100, 9.4), self.settings)
        self.assertEqual(self.reserve(history, '3.5'), (6.25, 'coarse+size', 12))

    def test_unmeasured_size_keeps_the_old_family_peak(self):
        history = pa.PeakHistory(rows(100, 9.4) + rows(9, 1.6, 'declared-3.5'), self.settings)
        cpus, source, _ = self.reserve(history, '3.5')
        self.assertEqual(source, 'coarse')
        self.assertGreater(cpus, 9)

    def test_old_rows_without_size_never_fill_size_buckets(self):
        history = pa.PeakHistory(rows(100, 9.4) + rows(50, 1.6), self.settings)
        self.assertEqual(history.sized_coarse, {})
        self.assertEqual(self.reserve(history, '3.5')[1], 'coarse')

    def test_repo_sized_bucket_comes_first(self):
        history = pa.PeakHistory(rows(12, 2.0, 'declared-3.5', repo=REPO) + rows(12, 5.0, 'declared-3.5'), self.settings)
        sig = pa.signature(REPO, 'compute', COMMAND, T('{web}-thin-1'), declared='3.5')
        self.assertEqual(history.lookup(sig)[1], 'fine+size')

    def test_memory_ask_ignores_size_buckets(self):
        history = rows(100, 9.4, memory=10.0) + rows(12, 1.6, 'declared-3.5', memory=1.0)
        sized = pa.signature(None, 'compute', COMMAND, T('{web}-thin-1'), declared='3.5')
        plain = pa.signature(None, 'compute', COMMAND, T('{web}-thin-1'))
        self.assertEqual(heavy.memory_ask(history, sized, 'compute'), heavy.memory_ask(history, plain, 'compute'))


class HeavyWiringTests(unittest.TestCase):

    def test_timing_row_records_the_size_for_future_lookups(self):
        with tempfile.TemporaryDirectory() as folder:
            log, timing = os.path.join(folder, 'jobs.log'), os.path.join(folder, 'jobs-timing.log')
            with patch.object(heavy, 'LOG', log), patch.object(heavy, 'TIMING_LOG', timing), patch.object(heavy, 'DATA', folder):
                heavy.log_job(dict(ts='t', job='j', host=T('{mini1}'), cmd=COMMAND, signature_family=pa.family_of(COMMAND),
                                   signature_task_shape=T('{web}-thin-<n>'), signature_size='declared-3.5',
                                   resources=dict(cpu_peak=1.5), exit=0, **{'class': 'compute'}))
            row = json.loads(Path(timing).read_text().splitlines()[-1])
        self.assertEqual(row['signature_size'], 'declared-3.5')
        history = pa.PeakHistory([row] * 10, pa.SETTINGS)
        self.assertEqual(len(history.sized_coarse[('compute', pa.family_of(COMMAND), 'declared-3.5')]), 10)



if __name__ == '__main__':
    unittest.main()
