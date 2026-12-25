import unittest

import gate_cost


def row(at, **checks):
    return {'at': at, 'checks': checks}


class GateCostTest(unittest.TestCase):
    def test_a_runner_is_the_smallest_with_enough_cpus_else_the_largest(self):
        self.assertEqual(gate_cost.runner(gate_cost.GITHUB_LINUX, 3)[0], 4)
        self.assertEqual(gate_cost.runner(gate_cost.GITHUB_LINUX, 2)[0], 2)
        self.assertEqual(gate_cost.runner(gate_cost.GITHUB_LINUX, 128)[0], 96)

    def test_github_rounds_each_job_up_to_the_minute(self):
        rows = [row(1, build={'seconds': 90, 'host': 'mini1', 'os': 'darwin', 'cpus': 10, 'log': 'a.log'})]
        card = gate_cost.cost(rows, days=30)
        usd = {p['id']: p['usd'] for p in card['providers']}
        # 10 CPUs: GitHub Linux 16-core, macOS M2 Pro 5-core (the largest)
        self.assertEqual(usd['github_linux'], round(2 * 0.042, 2))
        self.assertEqual(usd['github_macos'], round(2 * 0.102, 2))
        self.assertEqual((card['minutes'], card['cpu_minutes'], card['runs']), (1.5, 15.0, 1))

    def test_a_reused_run_counts_once_and_retries_count_each_attempt(self):
        check = {'seconds': 60, 'host': 'linux1', 'os': 'linux', 'cpus': 4, 'log': 'same.log', 'attempts': 2}
        card = gate_cost.cost([row(1, test=check), row(2, test=dict(check))], days=7)
        self.assertEqual(card['runs'], 2)
        self.assertEqual(card['minutes'], 2.0)
        self.assertEqual([p['id'] for p in card['providers']], ['github_linux'])   # no macOS run
        self.assertEqual(card['checks'][0]['github_linux'], round(2 * 0.012, 3))

    def test_a_host_without_a_cpu_count_is_priced_at_two_and_counted(self):
        card = gate_cost.cost([row(1, lint={'seconds': 30, 'host': 'h', 'log': 'l.log'}),
                               row(2, lint={'seconds': 30, 'log': 'nohost.log'})], days=7)
        self.assertEqual((card['minutes'], card['unknown_minutes']), (0.5, 0.5))
        self.assertEqual(card['sizes'][0]['cpus'], 2)


if __name__ == '__main__':
    unittest.main()
