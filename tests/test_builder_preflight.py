import json
import io
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'router'))
import heavy
import agent_placement as policy
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


class BuilderPreflight(unittest.TestCase):
    def setUp(self):
        self.cfg = json.loads((ROOT / 'config/routing.json').read_text())
        self.task = 'author-preflight-units-1-123'


    def test_builder_work_keeps_the_requested_platform_without_a_suite_rule(self):
        job = {'task': self.task, 'named_lane': 'work'}
        kind = policy.dry_kind(job['task'], self.cfg)
        self.assertEqual(policy.dry_platform(kind, 'work', 'darwin', local=False), 'darwin')
        self.assertEqual(policy.dry_platform(kind, 'work', 'linux', local=False), 'linux')
        self.assertIsNone(policy.dry_rule(kind, self.cfg))

    def test_identity_persists_selected_labels_and_preserves_queue_state(self):
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(heavy, 'DATA', folder):
            path = Path(folder) / 'queue-state' / (str(os.getpid()) + '.json')
            path.parent.mkdir()
            state = {'pid': os.getpid(), 'state': 'queued', 'queued_at': 123, 'worker_limit_id': 'group'}
            path.write_text(json.dumps(state))
            record = dict(job='job-1', project=T('{web}'), repo=T('example__{web}'), task=self.task,
                          job_id='caller-1', worker='w1', cmd='not published', secret='not published')
            heavy.publish_queue_identity(record)
            value = json.loads(path.read_text())
            for key, val in state.items():
                self.assertEqual(value[key], val)
            self.assertEqual(value['repo'], T('example__{web}'))
            self.assertEqual(value['caller_job'], 'caller-1')
            self.assertNotIn('secret', value)
            self.assertNotIn('cmd', value)
            heavy.write_job_state('running', T('{mini1}'))
            self.assertEqual(json.loads(path.read_text())['caller_job'], 'caller-1')

    def test_main_sets_project_and_repo(self):
        source = Path(heavy.__file__).read_text()
        self.assertIn("project=rec['project']", source)
        self.assertIn('rec["repo"] = rec.get("repo") or job_repo_key(root)', source)

    def test_placement_inspect_and_cleanup_are_work_but_runners_keep_real_ci(self):
        base = Path(heavy.site_config.home_path('paths.local_agent'))      # site.json paths.local_agent
        self.assertTrue(heavy.is_local_agent_maintenance(str(base / 'jobs/linux/probe'), ['./control.sh', 'inspect']))
        self.assertTrue(heavy.is_local_agent_maintenance(str(base / 'jobs/linux/local-job-a'), ['./cleanup.sh', 'local-job-a']))
        self.assertFalse(heavy.is_local_agent_maintenance(str(base / 'jobs/linux/local-job-a'), ['./runner.sh', 'generic', T('{web}')]))
        self.assertFalse(heavy.is_local_agent_maintenance('/untrusted/probe', ['./control.sh', 'inspect']))

    def test_attribution_does_not_move_anonymous_peak_history(self):
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(heavy, 'DATA', folder), \
                mock.patch.object(heavy, 'LOG', str(Path(folder) / 'jobs.log')), \
                mock.patch.object(heavy, 'TIMING_LOG', str(Path(folder) / 'timing.log')):
            heavy.log_job(dict(job='tagged', repo=T('example__{web}'), signature_repo=None,
                               signature_family='inline:python:c9806b75dc'))
            job = json.loads((Path(folder) / 'jobs.log').read_text())
            timing = json.loads((Path(folder) / 'timing.log').read_text())
            self.assertEqual(job['repo'], T('example__{web}'))
            self.assertIsNone(timing['repo'])


if __name__ == '__main__':
    unittest.main()
