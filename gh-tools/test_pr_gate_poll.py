"""pr_gate_poll.py against a local HTTP stub of the GitHub API, reached through a stand-in `gh api -i` executable."""
import hashlib
import http.server
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

import batch_wake
import pr_gate
import pr_gate_poll

FAKE_GH = '''import os, sys, urllib.error, urllib.request
args = sys.argv[1:]
include = args[1] == '-i'
assert args[0] == 'api', args
headers = dict(args[i + 1].split(': ', 1) for i, arg in enumerate(args) if arg == '-H')
request = urllib.request.Request(os.environ['STUB_URL'] + '/' + args[2 if include else 1], headers=headers)
try:
    answer = urllib.request.urlopen(request, timeout=10)
except urllib.error.HTTPError as error:
    answer = error
body = answer.read().decode()
if include:
    print('HTTP/2.0 %d %s' % (answer.status, answer.reason))
    for name, value in answer.headers.items():
        print('%s: %s' % (name, value))
    print()
print(body)
sys.exit(0 if answer.status < 300 else 1)
'''
SLUG = 'owner/repo'
PULLS = f'repos/{SLUG}/pulls?state=open&sort=updated&direction=desc&per_page=100'
MAIN = f'repos/{SLUG}/git/ref/heads/main'
SIDE = f'repos/{SLUG}/git/ref/heads/side/x'


class Stub(http.server.ThreadingHTTPServer):
    """GitHub's rules for conditional requests: a 304 costs no quota, every other answer costs one request."""
    def __init__(self):
        super().__init__(('127.0.0.1', 0), Handler)
        self.bodies = {PULLS: [], MAIN: {'object': {'sha': 'a' * 40}}, SIDE: {'object': {'sha': 'b' * 40}}}
        self.remaining, self.reset = 5000, int(time.time()) + 3600
        self.forced = []
        self.answers = []
        self.lock = threading.Lock()

    def etag(self, path):
        return 'W/"%s"' % hashlib.sha256(json.dumps(self.bodies[path]).encode()).hexdigest()

    def count(self, status):
        return sum(1 for answer in self.answers if answer[1] == status)


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        stub, path = self.server, self.path.lstrip('/')
        with stub.lock:
            status, extra = stub.forced.pop(0) if stub.forced else (None, {})
            if status is None and path not in stub.bodies:
                status = 404
            if status is None:
                tag = stub.etag(path)
                status = 304 if self.headers.get('If-None-Match') in (tag, tag[2:]) else 200
            if status != 304:
                stub.remaining = max(0, stub.remaining - 1)
            stub.answers.append((path, status, self.headers.get('If-None-Match')))
            headers = {'X-RateLimit-Remaining': str(stub.remaining), 'X-RateLimit-Reset': str(stub.reset), **extra}
            body = json.dumps(stub.bodies.get(path)).encode() if status == 200 else b''
        self.send_response(status)
        if status in (200, 304):
            self.send_header('ETag', stub.etag(path))
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class FakeGate:
    def __init__(self, state_dir):
        self.slug, self.state_dir = SLUG, state_dir
        self.row = {'branch': 'main', 'gate_branches': ['side/x', 'main']}
        self.ticks, self.in_flight, self.fail = [], set(), False

    def tick(self):
        self.ticks.append(time.monotonic())
        if self.fail:
            raise RuntimeError('GitHub is down')
        return 0

    def flights(self):
        return frozenset(self.in_flight)

    def busy(self):
        return False


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class StubTest(unittest.TestCase):
    def setUp(self):
        self.stub = Stub()
        threading.Thread(target=self.stub.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(self.stub.server_close)
        self.addCleanup(self.stub.shutdown)
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.gh = self.tmp / 'gh'
        self.gh.write_text(f'#!{sys.executable}\n' + FAKE_GH)
        self.gh.chmod(0o700)
        patcher = mock.patch.dict(os.environ, {'STUB_URL': 'http://127.0.0.1:%d' % self.stub.server_address[1]})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.gate = FakeGate(self.tmp)
        self.logs = []

    def poll(self, interval=2, clock=None):
        return pr_gate_poll.Poll(interval, self.tmp / 'wake', str(self.gh), self.logs.append,
                                 **({'clock': clock} if clock else {}))

    def look(self, poll, times=1):
        for _ in range(times):
            poll.sweep([self.gate])


class PollTest(StubTest):
    def test_304_runs_no_pass_costs_no_quota_and_keeps_the_etags(self):
        poll = self.poll()
        self.look(poll, 2)
        self.assertEqual(len(self.gate.ticks), 2, 'the start pass, then the pass of the first probe (no ETag yet)')
        etags, remaining = dict(poll.seen[self.gate].etags), self.stub.remaining
        self.assertEqual(sorted(etags), sorted([PULLS, MAIN, SIDE]), 'one probe per path; main is probed once')
        self.look(poll, 5)
        self.assertEqual(len(self.gate.ticks), 2, 'no pass on 304')
        self.assertEqual(self.stub.count(304), 15)
        self.assertEqual(self.stub.remaining, remaining, '304 answers cost no quota')
        self.assertEqual(poll.seen[self.gate].etags, etags)

    def test_a_new_head_runs_a_pass_at_the_next_look_and_only_then(self):
        poll = self.poll()
        self.look(poll, 3)
        self.stub.bodies[MAIN] = {'object': {'sha': 'c' * 40}}
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 3)
        self.stub.bodies[PULLS] = [{'number': 7, 'head': {'sha': 'd' * 40}}]
        self.look(poll, 3)
        self.assertEqual(len(self.gate.ticks), 4)

    def test_a_finished_gate_or_a_rerun_request_runs_a_pass_while_github_answers_304(self):
        poll = self.poll()
        self.gate.in_flight = {('a' * 40, 'head')}
        self.look(poll, 3)
        self.assertEqual(len(self.gate.ticks), 2)
        self.gate.in_flight = {('a' * 40, 'head'), ('e' * 40, '7')}
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 2, 'a gate that started is no reason for a pass')
        self.gate.in_flight = {('e' * 40, '7')}
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 3, 'a gate finished')
        (self.tmp / 'rerun').mkdir()
        (self.tmp / 'rerun' / ('f' * 40)).write_text('now\n')
        self.look(poll, 2)
        self.assertEqual(len(self.gate.ticks), 4, 'one pass for a new rerun request, not one per look')
        self.assertEqual(self.stub.count(200), 3)

    def test_a_pass_runs_every_reconcile_interval_on_304_alone(self):
        clock = Clock()
        poll = self.poll(clock=clock)
        self.look(poll, 2)
        for _ in range(29):
            clock.now += 2
            self.look(poll)
        self.assertEqual(len(self.gate.ticks), 2, '58 s of 304')
        clock.now += 2
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 3, 'the safety pass at 60 s')

    def test_429_and_403_hold_probes_and_passes_then_refetch(self):
        clock = Clock()
        poll = self.poll(clock=clock)
        self.look(poll, 3)
        asked = len(self.stub.answers)
        self.stub.forced = [(429, {'Retry-After': '30'})]
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 2, 'no pass under a secondary limit')
        clock.now += 29
        poll.woken.set()
        self.look(poll, 3)
        self.assertEqual(len(self.stub.answers), asked + 3, 'no probe during Retry-After, not even for a wake')
        clock.now += 1
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 3, 'the wake runs once the hold ends')
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 4, 'the ETag of the limited path was cleared: a full 200 fetch')
        self.stub.remaining = 0
        self.stub.reset = int(time.time()) + 100
        self.stub.forced = [(403, {})]
        self.look(poll)
        self.assertGreater(poll.hold_until - clock.now, 90, 'no quota left: hold until the reset')
        self.assertTrue(any('rate limit' in line for line in self.logs))

    def test_a_change_seen_as_the_quota_runs_out_still_runs_its_pass_after_the_hold(self):
        clock = Clock()
        poll = self.poll(clock=clock)
        self.look(poll, 3)
        self.stub.bodies[MAIN] = {'object': {'sha': 'c' * 40}}
        self.stub.remaining, self.stub.reset = 1, int(time.time()) + 10
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 2, 'the 200 that used the last request holds the pass')
        clock.now += 20
        self.stub.remaining = 5000
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 3, 'the held 200 did not use up the change')

    def test_a_pass_that_keeps_failing_backs_off_up_to_the_reconcile_interval(self):
        clock = Clock()
        poll = self.poll(clock=clock)
        self.gate.fail = True
        for _ in range(60):
            self.look(poll)
            clock.now += 2
        self.assertEqual(len(self.gate.ticks), 5, 'passes at 0, 4, 12, 28 and 60 s in 120 s, not one per probe')

    def test_a_hold_stops_the_other_repositories_of_the_same_sweep(self):
        clock = Clock()
        poll = self.poll(clock=clock)
        other = FakeGate(self.tmp)
        other.row = None
        poll.sweep([other])
        clock.now += 30
        self.look(poll, 2)
        clock.now += 30
        self.stub.bodies[MAIN] = {'object': {'sha': 'c' * 40}}
        self.stub.forced = [(429, {'Retry-After': '30'})]
        poll.sweep([self.gate, other])
        self.assertEqual(len(other.ticks), 1, 'no reconcile pass of another repository under the hold')

    def test_a_403_that_is_no_rate_limit_is_an_error_of_that_repository_only(self):
        poll = self.poll()
        self.look(poll, 3)
        self.stub.forced = [(403, {})]
        self.look(poll)
        self.assertEqual((poll.hold_until, len(self.gate.ticks)), (0, 3), 'no hold; a full pass instead')

    def test_low_quota_slows_looks_to_the_reconcile_interval(self):
        clock = Clock()
        poll = self.poll(clock=clock)
        self.look(poll, 2)
        self.stub.remaining = 120
        self.look(poll)
        self.assertEqual(poll.slow_until - clock.now, pr_gate_poll.RECONCILE_S)
        self.assertEqual(poll.hold_until, 0, 'low quota is not a hold: the safety pass still runs')
        clock.now += pr_gate_poll.RECONCILE_S
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 3)

    def test_missing_or_corrupt_etags_and_broken_probes_fail_safe_to_a_full_pass(self):
        poll = self.poll()
        self.look(poll, 3)
        poll.seen[self.gate].etags[PULLS] = '"corrupt'
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 3, 'a corrupt ETag gets a 200')
        self.assertEqual(self.poll().due(self.gate), True, 'a new service has no ETag state: it passes first')
        clock = Clock()
        poll = self.poll(clock=clock)
        self.look(poll, 3)
        poll.fetch = lambda path, etag: pr_gate_poll.gh_fetch(str(self.tmp / 'no-gh'), path, etag)
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 6, 'no answer from gh: run the full pass')
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 6, 'and wait before the next try')
        clock.now += 4
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 7)
        self.assertEqual(poll.seen[self.gate].etags, {}, 'errors clear the ETags')

    def test_a_failed_pass_clears_the_etags_and_retries_later(self):
        clock = Clock()
        poll = self.poll(clock=clock)
        self.look(poll, 2)
        self.gate.fail = True
        self.stub.bodies[MAIN] = {'object': {'sha': 'c' * 40}}
        self.look(poll)
        self.assertEqual((len(self.gate.ticks), poll.seen[self.gate].etags), (3, {}))
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 3, 'no retry before the backoff')
        clock.now += 4
        self.gate.fail = False
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), 4)

    def test_parse_reads_gh_output_of_a_304(self):
        reply = pr_gate_poll.parse('HTTP/2.0 304 Not Modified\r\nEtag: "x"\r\nX-Ratelimit-Remaining: 4342\r\n\r\n')
        self.assertEqual(reply, pr_gate_poll.Reply(304, {'etag': '"x"', 'x-ratelimit-remaining': '4342'}))
        self.assertEqual(pr_gate_poll.parse('gh: connection refused'), pr_gate_poll.Reply(0, {}))

    def test_options_keep_the_interval_flag_and_default_to_2_s(self):
        self.assertEqual(pr_gate_poll.options([], 'w'), (2, Path('w')))
        self.assertEqual(pr_gate_poll.options(['--interval', '60', '--wake-file', '/x'], 'w'), (60, Path('/x')))

    def test_the_run_command_sweeps_every_gate_with_its_interval_and_wake_file(self):
        gates, polls = [], []

        def new_gate(slug, *, receipt):
            self.assertIsNone(receipt)
            gates.append(FakeGate(self.tmp))
            return gates[-1]

        def stop_after_one_pass(poll):
            polls.append(poll)
            return True
        with mock.patch.object(pr_gate.site_config, 'gate_home', return_value=str(self.tmp)), \
                mock.patch.object(pr_gate, 'Gate', side_effect=new_gate), \
                mock.patch.object(pr_gate_poll.Poll, 'wait', stop_after_one_pass), \
                mock.patch.object(pr_gate, 'log', self.logs.append), \
                mock.patch.dict(os.environ, {'HOME': os.environ.get('HOME', '')}):
            os.environ.pop('PR_GATE_RECEIPT', None)
            code = pr_gate.main(['run', '--interval', '7', '--wake-file', str(self.tmp / 'nudge')])
        self.assertTrue(any('PR_GATE_RECEIPT is not set' in line for line in self.logs))
        self.assertEqual(code, 0)
        self.assertTrue(gates)
        self.assertEqual([len(gate.ticks) for gate in gates], [1] * len(gates))
        self.assertEqual((polls[0].interval, polls[0].wake_file), (7, self.tmp / 'nudge'))


class LatencyTest(StubTest):
    def next_pass(self, poll, clock):
        started = clock.now
        ticks = len(self.gate.ticks)

        def advance(seconds):
            self.assertGreater(seconds, 0)
            clock.now += seconds
            self.assertLess(clock.now - started, 3)
            return False

        with mock.patch.object(poll.stopping, 'wait', side_effect=advance):
            self.assertFalse(poll.wait())
        self.look(poll)
        self.assertEqual(len(self.gate.ticks), ticks + 1)
        return clock.now - started

    def test_a_push_is_seen_within_the_2_s_interval_plus_one_probe(self):
        clock = Clock()
        poll = self.poll(clock=clock)
        self.look(poll, 2)
        for number, offset in enumerate((0.3, 1.1, 1.9)):
            with self.subTest(offset=offset):
                clock.now += offset
                self.stub.bodies[MAIN] = {'object': {'sha': str(number) * 40}}
                delay = self.next_pass(poll, clock)
                self.assertAlmostEqual(offset + delay, 2, delta=0.06)

    def test_sigusr1_and_the_wake_file_start_a_pass_within_200_ms(self):
        clock = Clock()
        with self.poll(interval=3600, clock=clock) as poll:
            self.look(poll)
            os.kill(os.getpid(), signal.SIGUSR1)
            self.assertLess(self.next_pass(poll, clock), 0.2)
            (self.tmp / 'wake').touch()
            self.assertLess(self.next_pass(poll, clock), 0.2)
            os.kill(os.getpid(), signal.SIGTERM)
            self.assertTrue(poll.wait())


class OwnGateBatchWatch(StubTest):
    def setUp(self):
        super().setUp()
        row = {'github': 'Owner/Repo', 'branch': 'main', 'gate_branches': [], 'gate': 'own', 'type': 'batch'}
        self.gate = batch_wake.Watch('agent', row, self.tmp, str(self.gh))
        self.request = self.tmp / 'batch' / 'agent' / 'batch.request'

    def taken(self):
        found = json.loads(self.request.read_text())
        self.request.unlink()
        return found

    def test_only_a_new_landing_tip_writes_the_request_of_the_project(self):
        poll = self.poll()
        self.look(poll, 3)
        self.assertEqual(self.taken(), {'sha': 'a' * 40, 'why': 'landing'})
        self.assertNotIn(SIDE, {answer[0] for answer in self.stub.answers}, 'the landing branch only')
        self.assertNotIn(PULLS, {answer[0] for answer in self.stub.answers}, 'Watch never reads pull requests')
        self.stub.bodies[PULLS] = [{'number': 7, 'head': {'sha': 'd' * 40}}]
        self.look(poll, 3)
        self.assertFalse(self.request.exists(), 'an unchanged tip asks for no batch')
        self.stub.bodies[MAIN] = {'object': {'sha': 'c' * 40}}
        self.look(poll)
        self.assertEqual(self.taken(), {'sha': 'c' * 40, 'why': 'landing'})

    def test_http_fetch_reuses_keep_alive_connection_and_handles_304(self):
        import http.client
        host, port = self.stub.server_address
        fetcher = pr_gate_poll.HttpFetch('stub-cred', host=host, port=port, factory=http.client.HTTPConnection)
        self.addCleanup(fetcher.close)
        first = fetcher(MAIN, None)
        self.assertEqual(first.status, 200)
        etag = first.headers['etag']
        second = fetcher(MAIN, etag)
        self.assertEqual(second.status, 304)
        self.assertEqual(len(fetcher._conns), 1, 'keep-alive connection reused across probes')
        self.stub.bodies[MAIN] = {'object': {'sha': 'e' * 40}}
        third = fetcher(MAIN, etag)
        self.assertEqual(third.status, 200)
        self.assertNotEqual(third.headers['etag'], etag)

    def test_a_github_error_writes_no_request_and_backs_off(self):
        self.stub.forced = [(502, {})]
        poll = self.poll()
        self.look(poll)
        self.assertFalse(self.request.exists())
        self.assertRegex(self.logs[-1], r'^owner/repo: pass failed: .*repos/owner/repo/git/ref/heads/main')


class OnePass:
    def __init__(self, *args):
        self.swept, self.stopping = [], threading.Event()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def sweep(self, gates):
        self.swept.extend(gates)
        OnePass.last = self

    def wait(self):
        return True


class ServiceGates(unittest.TestCase):
    def test_the_service_watches_each_batch_project_that_gates_itself_and_nothing_else(self):
        rows = {'agent': {'github': 'o/Agent', 'branch': 'main', 'gate': 'own', 'type': 'batch'},
                'web': {'github': 'o/web', 'branch': 'main', 'gate': 'own', 'type': 'direct'},
                'heavy': {'github': 'o/heavy', 'branch': 'main', 'gate': 'heavy', 'type': 'batch'}}
        with mock.patch.object(pr_gate.pr_gate_poll, 'Poll', OnePass), mock.patch.object(pr_gate, 'REPOS', {}), \
                mock.patch.object(pr_gate, 'REPO_OVERRIDE', ''), mock.patch.object(pr_gate, 'log'), \
                mock.patch.object(pr_gate.site_config, 'enrolled', return_value=rows):
            self.assertEqual(pr_gate.serve(2), 0)
        watches = [(type(gate).__name__, gate.slug, gate.state_dir) for gate in OnePass.last.swept]
        self.assertEqual(watches, [('Watch', 'o/agent', pr_gate.STATE_DIR / 'batch' / 'agent')])


class FaultServer(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(('127.0.0.1', 0), FaultHandler)
        self.rules = {}
        self.history = []
        self.lock = threading.Lock()

    def handle_error(self, *args):
        if not isinstance(sys.exc_info()[1], OSError):
            super().handle_error(*args)


class FaultHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def do_GET(self):
        server = self.server
        path = self.path.lstrip('/')
        with server.lock:
            rule = server.rules.get(path)
            if callable(rule):
                status, headers, mode = rule(self)
            elif rule:
                status, headers, mode = rule.pop(0)
            else:
                status, headers, mode = 200, {'ETag': '"ok"'}, ''
            server.history.append((path, status, self.headers.get('Authorization', ''), self.client_address[1]))
        if mode == 'hang':
            time.sleep(2.5)
            self.close_connection = True
            return
        if mode == 'headerdrip':
            raw = b'HTTP/1.1 200 OK\r\nETag: "drip"\r\nContent-Length: 0\r\n\r\n'
            for byte in raw:
                self.wfile.write(bytes([byte]))
                self.wfile.flush()
                time.sleep(0.08)
            self.close_connection = True
            return
        if mode == 'drop':
            self.close_connection = True
            return
        if mode.startswith('delay:'):
            time.sleep(float(mode.split(':', 1)[1]))
        body = b'' if status == 304 else b'{"ok":true}'
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header('Content-Length', str(len(body) + int(mode == 'short')))
        self.end_headers()
        if mode == 'drip':
            for byte in body:
                self.wfile.write(bytes([byte]))
                self.wfile.flush()
                time.sleep(0.12)
        else:
            self.wfile.write(body)
        if mode in ('short', 'close'):
            self.close_connection = True


class HttpFetchHardeningTest(unittest.TestCase):
    def setUp(self):
        self.server = FaultServer()
        threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.host, self.port = self.server.server_address

    def fetcher(self, cred='fixture-A', *, gh='', timeout=pr_gate_poll.PROBE_TIMEOUT_S):
        import http.client
        client = pr_gate_poll.HttpFetch(cred, host=self.host, port=self.port,
                                        factory=http.client.HTTPConnection, gh=gh, timeout=timeout)
        self.addCleanup(client.close)
        return client

    def write_script(self, name, body):
        path = self.tmp / name
        path.write_text(body)
        path.chmod(0o700)
        return str(path)

    def test_dead_keep_alive_connection_recovers_within_short_timeout(self):
        self.assertEqual(pr_gate_poll.REUSED_TIMEOUT_S, 3)
        self.assertEqual(self.fetcher(timeout=30).timeout, pr_gate_poll.HTTP_TIMEOUT_S)
        stale_ports = set()

        def answer(handler):
            if handler.client_address[1] in stale_ports:
                return 200, {}, 'hang'
            tag = '"v2"' if stale_ports else '"v1"'
            return 200, {'ETag': tag}, ''

        self.server.rules[MAIN] = answer
        with mock.patch.object(pr_gate_poll, 'REUSED_TIMEOUT_S', 0.2), \
                mock.patch.object(pr_gate_poll, 'HTTP_TIMEOUT_S', 0.8):
            client = self.fetcher(timeout=30)
            first = client(MAIN, None)
            self.assertEqual(first.headers['etag'], '"v1"')
            stale_ports.add(self.server.history[-1][3])
            started = time.monotonic()
            second = client(MAIN, '"v1"')
            elapsed = time.monotonic() - started
        self.assertEqual((second.status, second.headers.get('etag')), (200, '"v2"'))
        self.assertLess(elapsed, 0.7)

    def test_silent_and_dripping_endpoints_respect_deadline_and_unblock_next_repo(self):
        for mode in ('hang', 'drip'):
            gate = FakeGate(self.tmp)
            later = FakeGate(self.tmp)
            later.slug = 'owner/later'
            later.row = {'branch': 'main', 'gate_branches': []}
            self.server.rules[MAIN] = [(200, {'ETag': '"x"'}, mode)] * 2
            with mock.patch.object(pr_gate_poll, 'REUSED_TIMEOUT_S', 0.15), \
                    mock.patch.object(pr_gate_poll, 'HTTP_TIMEOUT_S', 0.25), \
                    mock.patch.object(pr_gate_poll, 'PROBE_TIMEOUT_S', 1.0):
                client = self.fetcher(timeout=30)
                with pr_gate_poll.Poll(2, self.tmp / 'wake', '', lambda _: None, fetch=client) as poll:
                    poll.sweep([gate, later])
                    started = time.monotonic()
                    poll.sweep([gate, later])
                    elapsed = time.monotonic() - started
            self.assertLess(elapsed, 1.0, mode)
            self.assertEqual(len(later.ticks), 2, mode)
            self.assertEqual(poll.seen[gate].errors, 1, mode)

    def test_truncated_429_403_and_rate_limited_401_preserve_hold_time(self):
        cases = [
            (429, {'Retry-After': '32'}, 'short', 32.0),
            (403, {'X-RateLimit-Remaining': '0', 'X-RateLimit-Reset': '122'}, 'short', 23.0),
            (401, {'X-RateLimit-Remaining': '0', 'X-RateLimit-Reset': '122'}, '', 23.0),
        ]
        for code, hdrs, mode, expected_hold in cases:
            self.server.history.clear()
            self.server.rules.clear()
            gate = FakeGate(self.tmp)
            gate.row = {'branch': 'main', 'gate_branches': []}
            later = FakeGate(self.tmp)
            later.slug = 'owner/later'
            later.row = {'branch': 'main', 'gate_branches': []}
            clock = Clock()
            clock.now = 10.0
            client = self.fetcher(gh='/bin/false')
            with pr_gate_poll.Poll(2, self.tmp / 'wake', '/bin/false', lambda _: None,
                                   fetch=client, clock=clock, wall=lambda: 100.0) as poll:
                poll.sweep([gate, later])
                for item in (gate, later):
                    poll.seen[item].etags = {f'repos/{item.slug}/git/ref/heads/main': '"ok"',
                                              f'repos/{item.slug}/pulls?state=open&sort=updated&direction=desc&per_page=100': '"ok"'}
                self.server.history.clear()
                self.server.rules[MAIN] = [(code, hdrs, mode), (304, {'ETag': '"ok"'}, '')]
                poll.sweep([gate, later])
            self.assertEqual(poll.hold_until - 10.0, expected_hold, (code, mode))
            self.assertEqual([row[1] for row in self.server.history if row[0] == MAIN], [code], (code, mode))
            self.assertEqual(len(later.ticks), 1, (code, mode))

    def test_account_change_detected_even_while_previous_account_still_works(self):
        cfg = self.tmp / 'gh-cfg'
        cfg.mkdir()
        hosts = cfg / 'hosts.yml'
        hosts.write_text('tok-A\n')
        gh = self.write_script('gh', f'''#!{sys.executable}
import os, sys
if sys.argv[1:3] == ['auth', 'token']:
    print(os.environ.get('GH_TOKEN') or open({str(hosts)!r}).read().strip())
    sys.exit(0)
sys.exit(1)
''')

        def answer(handler):
            who = handler.headers.get('Authorization', '').removeprefix('Bearer ')
            tag = f'"{who}"'
            return (304 if handler.headers.get('If-None-Match') == tag else 200), {'ETag': tag}, ''

        self.server.rules[MAIN] = answer
        with mock.patch.dict(os.environ, {'GH_CONFIG_DIR': str(cfg)}, clear=False):
            os.environ.pop('GH_TOKEN', None)
            client = self.fetcher('', gh=gh)
            r1 = client(MAIN, None)
            r2 = client(MAIN, r1.headers['etag'])
            self.assertEqual((r1.status, r1.headers['etag'], r2.status), (200, '"tok-A"', 304))
            os.environ['GH_TOKEN'] = 'tok-B'
            r3 = client(MAIN, r1.headers['etag'])
            self.assertEqual((r3.status, r3.headers['etag']), (200, '"tok-B"'))
            os.environ.pop('GH_TOKEN', None)
            hosts.write_text('tok-C-longer\n')
            r4 = client(MAIN, r3.headers['etag'])
            self.assertEqual((r4.status, r4.headers['etag']), (200, '"tok-C-longer"'))

    def test_sigusr1_wake_during_startup_does_not_kill_process(self):
        reading = self.tmp / 'reading'
        slow_gh = self.write_script('slow-gh', f'#!/bin/sh\ntouch "{reading}"\nsleep 1\nexit 1\n')
        runner = self.write_script('run-poll.py', f'''import sys
sys.path.insert(0, {str(Path(pr_gate_poll.__file__).parent)!r})
import pr_gate_poll
print('constructing', flush=True)
with pr_gate_poll.Poll(2, {str(self.tmp / 'wake')!r}, {slow_gh!r}, lambda _: None) as poll:
    print('entered', flush=True)
    if poll.woken.wait(2.0):
        print('wake received', flush=True)
''')
        proc = subprocess.Popen([sys.executable, '-B', runner], stdout=subprocess.PIPE, text=True)
        self.assertEqual(proc.stdout.readline().strip(), 'constructing')
        time.sleep(0.2)
        self.assertFalse(reading.exists())
        proc.send_signal(signal.SIGUSR1)
        out, _ = proc.communicate(timeout=4)
        self.assertEqual(proc.returncode, 0)
        self.assertIn('wake received', out)

    def test_malformed_token_with_newline_never_raises_or_leaks_secret(self):
        direct = self.fetcher('secret-head\nsecret-tail')
        self.assertEqual(direct(MAIN, None), pr_gate_poll.Reply(0, {}))
        self.assertEqual(self.server.history, [])
        gh = self.write_script('bad-gh', f'''#!{sys.executable}
import sys
if sys.argv[1:3] == ['auth', 'token']:
    print('secret-head\\nsecret-tail')
    sys.exit(0)
sys.exit(1)
''')
        logs = []
        gate = FakeGate(self.tmp)
        gate.row = {'branch': 'main', 'gate_branches': []}
        client = self.fetcher('', gh=gh)
        with pr_gate_poll.Poll(2, self.tmp / 'wake', gh, logs.append, fetch=client) as poll:
            poll.sweep([gate])
            poll.sweep([gate])
        self.assertEqual(len(gate.ticks), 2)
        self.assertEqual(self.server.history, [])
        self.assertNotIn('secret-', str(logs))

    def test_renamed_repository_301_redirect_follows_via_gh_fallback(self):
        moved = 'moved/main'
        self.server.rules[MAIN] = lambda _: (301, {'Location': f'http://{self.host}:{self.port}/{moved}'}, '')
        tag_state = ['"m1"']
        self.server.rules[moved] = lambda h: (
            304 if h.headers.get('If-None-Match') == tag_state[0] else 200, {'ETag': tag_state[0]}, '')
        direct = self.fetcher('fixture-A', gh='')
        self.assertEqual(direct(MAIN, None).status, 301)
        self.assertFalse(any(row[0] == moved for row in self.server.history))
        fake_gh = self.write_script('gh-redirect', f'#!{sys.executable}\n' + FAKE_GH)
        with mock.patch.dict(os.environ, {'STUB_URL': f'http://{self.host}:{self.port}'}):
            client = self.fetcher('fixture-A', gh=fake_gh)
            r1 = client(MAIN, None)
            r2 = client(MAIN, r1.headers['etag'])
            tag_state[0] = '"m2"'
            r3 = client(MAIN, r1.headers['etag'])
        self.assertEqual((r1.status, r1.headers.get('etag')), (200, '"m1"'))
        self.assertEqual(r2.status, 304)
        self.assertEqual((r3.status, r3.headers.get('etag')), (200, '"m2"'))

    def test_slow_answer_over_reused_timeout_succeeds_on_new_connection_without_gh_fallback(self):
        gh_calls = self.tmp / 'gh-calls'
        fake_gh = self.write_script('gh-slow', f'''#!{sys.executable}
import sys
if sys.argv[1:3] == ['auth', 'token']:
    print('fixture-A')
    sys.exit(0)
open({str(gh_calls)!r}, 'a').write('api\\n')
print('HTTP/2.0 200 OK\\nETag: "gh"\\n\\n{{}}')
''')
        slow = [False]
        self.server.rules[MAIN] = lambda _: (200, {'ETag': '"slow"' if slow[0] else '"fast"'}, 'delay:0.30' if slow[0] else '')
        with mock.patch.object(pr_gate_poll, 'REUSED_TIMEOUT_S', 0.15), \
                mock.patch.object(pr_gate_poll, 'HTTP_TIMEOUT_S', 0.8):
            client = self.fetcher('fixture-A', gh=fake_gh, timeout=30)
            self.assertEqual(client(MAIN, None).headers.get('etag'), '"fast"')
            slow[0] = True
            self.server.history.clear()
            r1 = client(MAIN, '"fast"')
            self.assertEqual((r1.status, r1.headers.get('etag')), (200, '"slow"'))
            self.assertFalse(gh_calls.exists())
            self.server.history.clear()
            t0 = time.monotonic()
            r2 = client(MAIN, '"fast"')
            elapsed = time.monotonic() - t0
            self.assertEqual((r2.status, r2.headers.get('etag')), (200, '"slow"'))
            self.assertEqual(len(self.server.history), 1)
            self.assertLess(elapsed, 0.55)
            self.assertFalse(gh_calls.exists())
            self.server.history.clear()
            self.server.rules[MAIN] = [(200, {}, 'drop')] * 2
            r3 = client(MAIN, None)
            self.assertEqual(r3.headers.get('etag'), '"gh"')
            self.assertEqual(len(self.server.history), 1)

    def test_slow_header_drip_obeys_attempt_and_total_deadline(self):
        self.server.rules[MAIN] = [(200, {}, 'headerdrip')]
        with mock.patch.object(pr_gate_poll, 'REUSED_TIMEOUT_S', 0.15), \
                mock.patch.object(pr_gate_poll, 'HTTP_TIMEOUT_S', 0.25), \
                mock.patch.object(pr_gate_poll, 'PROBE_TIMEOUT_S', 0.8):
            client = self.fetcher('fixture-A', gh='', timeout=30)
            started = time.monotonic()
            reply = client(MAIN, None)
            elapsed = time.monotonic() - started
        self.assertEqual(reply.status, 0)
        self.assertLess(elapsed, 0.6)

    def test_accept_header_matches_gh_so_etags_stay_equal_across_fallback(self):
        seen_headers = []
        drop_next = [False]

        def answer(handler):
            accept = handler.headers.get('Accept', 'none')
            seen_headers.append((handler.headers.get('User-Agent', ''), accept, handler.headers.get('Accept-Encoding', '')))
            if drop_next[0] and handler.headers.get('User-Agent') == 'cr-pr-gate':
                return 200, {}, 'drop'
            tag = f'"{accept}"'
            return (304 if handler.headers.get('If-None-Match') == tag else 200), {'ETag': tag}, ''

        self.server.rules[MAIN] = answer
        fake_gh = self.write_script('gh-accept', f'''#!{sys.executable}
import os, sys, urllib.error, urllib.request
args = sys.argv[1:]
headers = {{'Accept': '*/*', **dict(args[i + 1].split(': ', 1) for i, a in enumerate(args) if a == '-H')}}
req = urllib.request.Request(os.environ['STUB_URL'] + '/' + args[2], headers=headers)
try:
    ans = urllib.request.urlopen(req, timeout=5)
except urllib.error.HTTPError as err:
    ans = err
print('HTTP/2.0 %d %s' % (ans.status, ans.reason))
for k, v in ans.headers.items():
    print('%s: %s' % (k, v))
print()
sys.exit(0 if ans.status < 300 else 1)
''')
        with mock.patch.dict(os.environ, {'STUB_URL': f'http://{self.host}:{self.port}'}):
            client = self.fetcher('fixture-A', gh=fake_gh)
            r1 = client(MAIN, None)
            self.assertEqual((r1.status, r1.headers.get('etag')), (200, '"*/*"'))
            self.assertEqual(seen_headers[-1], ('cr-pr-gate', '*/*', 'gzip'))
            drop_next[0] = True
            r2 = client(MAIN, r1.headers['etag'])
            self.assertEqual(r2.status, 304)
            drop_next[0] = False
            r3 = client(MAIN, r1.headers['etag'])
            self.assertEqual(r3.status, 304)

    def test_non_utf8_token_in_env_does_not_crash_startup_or_probe(self):
        fake_gh = self.write_script('gh-nonutf8', f'''#!{sys.executable}
import sys
if sys.argv[1:3] == ['auth', 'token']:
    sys.stdout.buffer.write(b'fixture-\\xff\\n')
    sys.exit(0)
print('HTTP/2.0 304 Not Modified\\nETag: "v1"\\n')
sys.exit(1)
''')
        logs = []
        with mock.patch.dict(os.environ, {'GH_TOKEN': 'fixture-\udcff'}):
            fp = pr_gate_poll._auth_fingerprint()
            self.assertIsInstance(fp[0], bytes)
            self.assertEqual(pr_gate_poll.gh_auth_credential(fake_gh), '')
            gate = FakeGate(self.tmp)
            gate.row = {'branch': 'main', 'gate_branches': []}
            real_http = pr_gate_poll.HttpFetch
            with mock.patch.object(pr_gate_poll, 'HttpFetch', lambda v, gh: real_http(v, host=self.host, port=self.port,
                                   factory=__import__('http.client').client.HTTPConnection, gh=gh)):
                with pr_gate_poll.Poll(2, self.tmp / 'wake', fake_gh, logs.append) as poll:
                    poll.sweep([gate])
                    poll.sweep([gate])
        self.assertEqual(len(gate.ticks), 1)
        self.assertNotIn('fixture-', str(logs))

    def test_logs_once_without_secrets_when_staying_on_gh_and_recovers_after_reconcile(self):
        bad = self.tmp / 'fail-auth'
        bad.touch()
        fake_gh = self.write_script('gh-log', f'''#!{sys.executable}
import os, sys
if sys.argv[1:3] == ['auth', 'token']:
    if os.path.exists({str(bad)!r}):
        sys.exit(1)
    print('secret-tok-123')
    sys.exit(0)
print('HTTP/2.0 304 Not Modified\\nETag: "v1"\\n')
sys.exit(1)
''')
        self.server.rules[MAIN] = lambda _: (304, {'ETag': '"v1"'}, '')
        logs = []
        real_http = pr_gate_poll.HttpFetch
        with mock.patch.object(pr_gate_poll, 'HttpFetch', lambda v, gh: real_http(v, host=self.host, port=self.port,
                               factory=__import__('http.client').client.HTTPConnection, gh=gh)):
            fetch, close = pr_gate_poll._default_fetch(fake_gh, logs.append)
            self.addCleanup(close)
            self.assertEqual(fetch(MAIN, '"v1"').status, 304)
            self.assertEqual(fetch(MAIN, '"v1"').status, 304)
            self.assertEqual(len(logs), 1)
            self.assertIn('gh api', logs[0])
            self.assertNotIn('secret-', str(logs))
            bad.unlink()
            fetch._cred_at -= pr_gate_poll.RECONCILE_S + 1
            self.server.history.clear()
            self.assertEqual(fetch(MAIN, '"v1"').status, 304)
            self.assertEqual(len(self.server.history), 1)
            self.assertEqual(len(logs), 1)
            bad.touch()
            fetch._cred_at -= pr_gate_poll.RECONCILE_S + 1
            self.assertEqual(fetch(MAIN, '"v1"').status, 304)
            self.assertEqual(len(logs), 2)
            self.assertNotIn('secret-', str(logs))


if __name__ == '__main__':
    unittest.main()
