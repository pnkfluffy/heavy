"""the verdict model (engine/verdict.py)."""
import unittest

from engine import verdict


def r(spec, result, tests=(), inherited=None):
    row = {'spec': spec, 'result': result, 'tests': list(tests)}
    if inherited is not None:
        row['inherited'] = list(inherited)
    return row


class Verdict(unittest.TestCase):
    def test_green(self):
        out = verdict.decide([r('a', 'passed'), r('b', 'passed')])
        self.assertEqual((out['verdict'], out['specs'], out['startsBisect']), ('green', 2, False))

    def test_flaky_and_quarantined(self):
        self.assertEqual(verdict.decide([r('a', 'flaky'), r('b', 'passed')])['verdict'], 'flaky')
        out = verdict.decide([r('a', 'failed', ['t'])], quarantine=['a'])
        self.assertEqual((out['verdict'], out['quarantined'], out['red']), ('flaky', ['a'], []))

    def test_red_outranks_infra(self):
        out = verdict.decide([r('a', 'failed', ['t1']), r('b', 'missing')], ['batch-shard-2: no result'])
        self.assertEqual(out['verdict'], 'red')
        self.assertEqual(out['red'], ['a'])
        self.assertEqual(out['infraClasses'], ['receipt-missing'])
        self.assertTrue(out['startsBisect'])

    def test_infra_never_starts_a_bisect(self):
        out = verdict.decide([r('a', 'flaky'), r('b', 'infra')])
        self.assertEqual((out['verdict'], out['startsBisect']), ('infra', False))

    def test_inherited(self):
        out = verdict.decide([r('a', 'failed', ['x'], inherited=['x']), r('b', 'flaky')])
        self.assertEqual((out['verdict'], out['inherited'], out['flaky']), ('inherited', ['a'], ['b']))
        # one new id on top of an inherited one is a new red
        out = verdict.decide([r('a', 'failed', ['x', 'y'], inherited=['x'])])
        self.assertEqual((out['verdict'], out['red'], out['failures']), ('red', ['a'], {'a': ['x', 'y']}))

    def test_same_spec_red_in_one_part_wins(self):
        out = verdict.decide([r('a', 'flaky'), r('a', 'failed', ['t'])])
        self.assertEqual((out['verdict'], out['flaky']), ('red', []))

    def test_bad_rows(self):
        with self.assertRaises(verdict.VerdictError):
            verdict.decide([{'spec': 'a', 'result': 'odd'}])

    def test_infra_classes(self):
        self.assertEqual(verdict.infra_class('tests (2): cancelled or timed out'), 'job-cancelled')
        self.assertEqual(verdict.infra_class('batch-shard-1: slow-vm: shard failed after 900 s'), 'slow-vm')
        self.assertEqual(verdict.infra_class('something new'), 'unclassified')

    def test_heavy_infra_reasons_classify_and_fail_closed(self):
        expected = {
            'transport failure': 'ssh-lost',
            'caller signal SIGTERM after 2 SSH reconnects': 'ssh-lost',
            'caller signal SIGTERM after 2 SSH reconnects, host unreachable at the signal': 'ssh-lost',
            'copy in failed': 'copy-in',
            'copy-in source disappeared before execution': 'copy-in',
            'copy-in source disappeared during rsync': 'copy-in',
            'copy-in source missing': 'copy-in',
            'sync failed before execution': 'copy-in',
            'copy-in failed 2 times (timing-sensitive job)': 'copy-in',
            'copy_reservation_changed': 'copy-in',
            'copy back failed': 'copy-back',
            'disk full': 'enospc',
            'batch-shard-2: transport failure': 'ssh-lost',
            'batch-shard-2: caller signal SIGTERM after 2 SSH reconnects': 'ssh-lost',
            'batch-shard-2: copy in failed': 'copy-in',
            'batch-shard-2: copy-in source missing': 'copy-in',
            'batch-shard-2: copy_reservation_changed': 'copy-in',
            'batch-checks: copy_reservation_changed': 'copy-in',
            'batch-shard-2: copy back failed': 'copy-back',
            'batch-shard-2: disk full': 'enospc',
            'ssh exit 255': 'exit-255',
            'launcher exit 255': 'exit-255',
            'exit 98': 'exit-98',
        }
        for reason, want in expected.items():
            with self.subTest(reason=reason):
                self.assertEqual(verdict.infra_class(reason, 'lease1'), want)

        fail_closed = (
            'copy-back refused: out/report is a symbolic link',
            'git_history_excluded_path',
            'command or unclassified preparation failure',
            'something new',
            'useUnmounted.test.ts: infrastructure',
            'copy_back.test.mjs: infrastructure',
            'etimedout-handling.test.ts: infrastructure',
            'disk-full.test.ts: infrastructure',
            'transport-failure.test.ts: infrastructure',
            'tests/copy_reservation_changed.test.py: infrastructure',
            'tests/copy in source.spec.ts: infrastructure',
            'tests/copy back failed.spec.ts: infrastructure',
            'tests/2 SSH reconnects.spec.ts: infrastructure',
            "heavy: --git-state: reason=git_history_excluded_path: HEAD deadbeef tracks 'copy_reservation_changed/dummy.pem', which is on sync.never_sync_globs ('*.pem'). Remove it from Git or change the list.",
            "heavy: --git-state: reason=git_history_excluded_path: HEAD deadbeef tracks 'copy in source/dummy.pem', which is on sync.never_sync_globs ('*.pem'). Remove it from Git or change the list.",
            'prefix transport failure suffix',
            'prefix disk full suffix',
        )
        for reason in fail_closed:
            with self.subTest(fail_closed=reason):
                self.assertEqual(verdict.infra_class(reason, 'lease1'), 'unclassified')

        names = [name for name, _ in verdict.infra_patterns('lease1')]
        self.assertEqual(names, [
            'receipt-missing', 'lease1-cap', 'lease1-launcher', 'machine-silent', 'runner-missing',
            'job-cancelled', 'test-process-signal', 'copy-in', 'copy-back', 'ssh-lost', 'exit-98',
            'exit-137-oom', 'exit-255', 'enospc', 'missing-dependency', 'node-mismatch', 'slow-vm',
            'timeout-no-output', 'receipt-missing', 'client-disconnect', 'art-sync',
        ])

    def test_lease_classes_are_named_after_the_provider(self):
        for lease in ('cloudvm', 'lease1'):
            with self.subTest(lease=lease):
                self.assertEqual(verdict.infra_class('%s cap reached for today' % lease, lease), lease + '-cap')
                self.assertEqual(verdict.infra_class('start cap reached', lease), lease + '-cap')
                self.assertEqual(verdict.infra_class('launcher unreachable (502)', lease), lease + '-launcher')
                self.assertEqual(verdict.infra_class('tests (2): cancelled or timed out', lease), 'job-cancelled')
                names = [name for name, _ in verdict.infra_patterns(lease)]
                self.assertEqual(names[1:3], [lease + '-cap', lease + '-launcher'])
        self.assertEqual(verdict.infra_class('other cap reached', 'lease1'), 'unclassified')

    def test_the_lease_id_is_the_site_setting_and_a_missing_one_is_an_error(self):
        site = lambda runners: {'outside_runners': runners}
        self.assertEqual(verdict.lease_id(site({'lease_id': 'rig1'})), 'rig1')
        with self.assertRaisesRegex(KeyError, 'outside_runners.lease_id is missing'):
            verdict.lease_id(site({'allow_paid': False}))
        for bad in ('Bad-Id', '', 7):
            with self.assertRaisesRegex(ValueError, 'outside_runners.lease_id must be'):
                verdict.lease_id(site({'lease_id': bad}))

if __name__ == '__main__':
    unittest.main()
