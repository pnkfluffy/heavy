"""The notify interface (router/notify.py): send(channel, text, target) -> Receipt through the stdout, webhook and
argv adapters or a site module, and mini_watch.py alerts through a fake webhook."""
import contextlib
import http.server
import io
import json
import os
import sys
import tempfile
import threading
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'router'))
import notify  # noqa: E402
import mini_watch  # noqa: E402


class FakeWebhook(object):
    """A local HTTP endpoint that records each JSON body; status is the answer code."""

    def __init__(self, status=204):
        self.bodies, self.status = [], status
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get('Content-Length', 0))
                owner.bodies.append(json.loads(self.rfile.read(length)))
                self.send_response(owner.status)
                self.end_headers()

            def log_message(self, *args):
                pass

        self.server = http.server.HTTPServer(('127.0.0.1', 0), Handler)
        self.url = 'http://127.0.0.1:%d/hook' % self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': 0.02}, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.server_close()


def site(adapter='stdout', pattern=''):
    values = {'notify.adapter': adapter, 'notify.target_pattern': pattern}
    return mock.patch.object(notify.site_config, 'get', side_effect=lambda key, default=None: values.get(key, default))


class Interface(unittest.TestCase):
    def test_stdout_adapter(self):
        out = io.StringIO()
        with site(), contextlib.redirect_stdout(out):
            receipt = notify.send('event', 'host down', '#ci')
        self.assertTrue(receipt.delivered)
        self.assertEqual((receipt.adapter, receipt.channel), ('stdout', 'event'))
        self.assertEqual(json.loads(out.getvalue()), {'channel': 'event', 'target': '#ci', 'text': 'host down'})

    def test_webhook_adapter_both_channels(self):
        with site(), FakeWebhook() as hook:
            for channel in notify.CHANNELS:
                self.assertTrue(notify.send(channel, 'x ' + channel, 'room', {'adapter': 'webhook', 'url': hook.url}))
        self.assertEqual(hook.bodies, [{'channel': 'event', 'target': 'room', 'text': 'x event'},
                                       {'channel': 'direct', 'target': 'room', 'text': 'x direct'}])

    def test_webhook_error_answer_is_not_delivered(self):
        with site(), FakeWebhook(status=500) as hook:
            receipt = notify.send('event', 'x', 'room', {'adapter': 'webhook', 'url': hook.url})
        self.assertFalse(receipt.delivered)
        self.assertIn('HTTPError', receipt.detail)

    def test_webhook_unreachable_is_not_delivered(self):
        with site():
            self.assertFalse(notify.send('event', 'x', 'room', {'adapter': 'webhook', 'url': 'http://127.0.0.1:9/',
                                                                'timeout_s': 2}).delivered)
            self.assertFalse(notify.send('event', 'x', 'room', {'adapter': 'webhook', 'url': 'file:///etc/passwd'}))

    def test_argv_adapter_replaces_placeholders_in_place(self):
        with tempfile.TemporaryDirectory() as tmp, site():
            out = os.path.join(tmp, 'out')
            script = [sys.executable, '-c', 'import sys; open(sys.argv[1], "w").write("|".join(sys.argv[2:]))', out]
            settings = {'adapter': 'argv', 'argv': script + ['--to={target}', '{channel}', '{text}']}
            self.assertTrue(notify.send('direct', 'a {target} b', '#ops', settings))
            self.assertEqual(Path(out).read_text(), '--to=#ops|direct|a {target} b')

    def test_argv_adapter_exit_and_reply(self):
        def run(code, reply=None):
            settings = {'adapter': 'argv', 'argv': [sys.executable, '-c', code]}
            if reply:
                settings['reply'] = reply
            return notify.send('event', 'x', 't', settings).delivered
        with site():
            self.assertFalse(run('raise SystemExit(3)'))
            self.assertTrue(run('print("anything")'))
            self.assertTrue(run('print(\'{"ok": true}\')', 'json-ok'))
            self.assertFalse(run('print(\'{"ok": false}\')', 'json-ok'))
            self.assertFalse(run('print("not json")', 'json-ok'))
            self.assertFalse(notify.send('event', 'x', 't', {'adapter': 'argv', 'argv': 'echo x'}).delivered)

    def test_module_adapter_from_the_site(self):
        sent = []
        module = types.ModuleType('fake_notify_site')
        module.send = lambda channel, text, target, settings: sent.append((channel, text, target, settings['k'])) or True
        module.check_target = lambda target, settings: None if target.startswith('@') else 'needs @'
        with mock.patch.dict(sys.modules, {'fake_notify_site': module}), site('fake_notify_site'):
            receipt = notify.send('direct', 'hi', '@owner', {'k': 1})
            refused = notify.send('event', 'hi', 'owner', {'k': 1})
        self.assertEqual((receipt.delivered, receipt.adapter), (True, 'fake_notify_site'))
        self.assertEqual(sent, [('direct', 'hi', '@owner', 1)])
        self.assertEqual((refused.delivered, refused.detail), (False, 'needs @'))

    def test_missing_module_is_not_delivered(self):
        with site('no_such_notify_module_423'):
            receipt = notify.send('event', 'x', 't')
        self.assertFalse(receipt.delivered)
        self.assertIn('cannot be loaded', receipt.detail)
        with site('../evil'):
            self.assertFalse(notify.send('event', 'x', 't').delivered)

    def test_target_checks(self):
        with site(pattern=r'#[a-z]+'):
            self.assertIsNone(notify.check_target('#ci'))
            self.assertIn("site's form", notify.check_target('ci'))
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertFalse(notify.send('event', 'x', 'ci').delivered)
            self.assertEqual(out.getvalue(), '')
        with site():
            for bad in ('', '  ', 'a\nb', None, 7):
                self.assertIsNotNone(notify.check_target(bad), bad)

    def test_no_adapter_is_not_delivered(self):
        values = {}
        with mock.patch.object(notify.site_config, 'get', side_effect=lambda key, default=None: values.get(key, default)):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                receipt = notify.send('event', 'x', 't')
            self.assertFalse(receipt.delivered)
            self.assertIn('no notify adapter', receipt.detail)
            self.assertEqual(out.getvalue(), '')

    def test_webhook_redirect_and_broken_answer_are_not_delivered(self):
        with site(), FakeWebhook(status=302) as hook:
            self.assertFalse(notify.send('event', 'x', 'room', {'adapter': 'webhook', 'url': hook.url}).delivered)
        import socket
        server = socket.socket()
        server.bind(('127.0.0.1', 0))
        server.listen(1)

        def answer():
            conn, _ = server.accept()
            conn.recv(65536)
            conn.sendall(b'garbage\r\n\r\n')
            conn.close()
        thread = threading.Thread(target=answer, daemon=True)
        thread.start()
        with site():
            receipt = notify.send('event', 'x', 'room', {'adapter': 'webhook',
                                                         'url': 'http://127.0.0.1:%d/' % server.getsockname()[1]})
        thread.join(5)
        server.close()
        self.assertFalse(receipt.delivered)

    def test_unreadable_site_file_is_not_delivered(self):
        with mock.patch.object(notify.site_config, 'get', side_effect=FileNotFoundError('no site settings')):
            receipt = notify.send('event', 'x', 't')
        self.assertFalse(receipt.delivered)
        self.assertIn('site settings', receipt.detail)

    def test_a_failure_detail_never_quotes_the_settings(self):
        secret = 'hook-' + 'Zx9Qw8Er7Ty6Ui5Op4As3Df2'
        cases = {
            'header with a newline': {'adapter': 'webhook', 'url': 'https://hooks.invalid/x',
                                      'headers': {'Authorization': 'Bearer %s\n' % secret}},
            'url with a space': {'adapter': 'webhook', 'url': 'https://hooks.invalid/T0/%s /x' % secret},
            'argv timeout': {'adapter': 'argv', 'argv': [sys.executable, '-c', 'import time; time.sleep(3)',
                                                         '--token=%s' % secret], 'timeout_s': 0.2},
            'argv missing program': {'adapter': 'argv', 'argv': ['/nonexistent/%s' % secret]},
        }
        with site():
            for name, settings in cases.items():
                with self.subTest(name):
                    receipt = notify.send('event', 'x', 'room', settings)
                    self.assertFalse(receipt.delivered)
                    self.assertNotIn(secret, receipt.detail)
                    self.assertTrue(receipt.detail)
        with mock.patch.object(notify.site_config, 'get', side_effect=ValueError('bad value %s' % secret)):
            self.assertNotIn(secret, notify.send('event', 'x', 't').detail)

    def test_unknown_channel_is_a_code_error(self):
        with site(), self.assertRaises(ValueError):
            notify.send('sms', 'x', 't')

    def test_site_template_default_is_stdout(self):
        example = json.loads((ROOT / 'config' / 'site.example.json').read_text())
        self.assertEqual(example['notify']['adapter'], 'stdout')
        self.assertEqual(example['notify']['target_pattern'], '')


class MiniWatchThroughAWebhook(unittest.TestCase):
    """Each mini_watch alert type reaches a fake webhook through mini_alerts.notify, on its channel."""

    def setUp(self):
        self.hook = FakeWebhook().__enter__()
        self.addCleanup(self.hook.__exit__)
        self.cfg = {'machines': {'mini2': {}, 'mini3': {}, 'mini1': {}},
                    'mini_alerts': {'enabled': True, 'hosts': ['mini2', 'mini1'], 'topic': 'ci-alerts',
                                    'down_after_s': 600, 'notify': {'adapter': 'webhook', 'url': self.hook.url},
                                    'disk_volumes': {'mini2': ['/mnt/ci']}}}
        patches = [site(), mock.patch.object(mini_watch.heavy, 'host_excluded', return_value=False),
                   mock.patch.object(mini_watch, 'probe_slow', return_value=None),
                   mock.patch.object(mini_watch, 'clock', return_value='10:00 UTC')]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)

    def texts(self, channel=None):
        return [b['text'] for b in self.hook.bodies if channel in (None, b['channel'])]

    def test_settings_merge_and_receipt(self):
        settings = mini_watch.notify_settings(self.cfg)
        self.assertEqual((settings['adapter'], settings['url'], settings['topic']), ('webhook', self.hook.url, 'ci-alerts'))
        self.assertNotIn('notify', settings)
        self.assertTrue(mini_watch.deliver_text('one', self.cfg))
        self.assertEqual(self.hook.bodies, [{'channel': 'event', 'target': 'ci-alerts', 'text': 'one'}])

    def test_host_down_up_and_repeat(self):
        state = {'episode': 0}
        self.assertTrue(mini_watch.post('mini2', 'DOWN', state, self.cfg))
        self.assertTrue(mini_watch.post('mini2', 'DOWN', state, self.cfg, repeat_at=21600))
        self.assertTrue(mini_watch.post('mini2', 'UP', state, self.cfg))
        down, repeat, up = self.texts('event')
        self.assertIn('mini mini2 DOWN', down)
        self.assertIn('Still down at', repeat)
        self.assertIn('mini mini2 UP', up)

    def test_disk_alert_and_recovery(self):
        states = {}
        with mock.patch.object(mini_watch, 'disk_read', return_value=('hang', 'no answer')):
            for now in range(1000, 1600, 60):
                self.assertEqual(mini_watch.disk_tick(self.cfg, states, now), [])
            self.assertEqual(mini_watch.disk_tick(self.cfg, states, 1600), [('mini2', '/mnt/ci', 'DISK HANG')])
        with mock.patch.object(mini_watch, 'disk_read', return_value=('ok', 'read 0.1s')):
            self.assertEqual(mini_watch.disk_tick(self.cfg, states, 1660), [('mini2', '/mnt/ci', 'RECOVERED')])
        alert, recovered = self.texts('event')
        self.assertIn('disk alert: mini2 /mnt/ci DISK HANG', alert)
        self.assertIn('disk recovered: mini2 /mnt/ci', recovered)

    def test_docker_alert_and_recovery(self):
        def answer(kind, at):
            return types.SimpleNamespace(stdout=json.dumps({'kind': kind, 'time': at}))
        host = mini_watch.DOCKER_WATCHDOG_HOST
        self.cfg['machines'][host] = {}
        self.cfg['mini_alerts']['hosts'] = [host]
        states = {}
        with mock.patch.object(mini_watch.subprocess, 'run', side_effect=[answer('docker-unavailable', 100), answer('ok', 101)]):
            self.assertEqual(mini_watch.docker_watchdog_tick(self.cfg, states, 100), [(host, 'docker', 'docker-unavailable')])
            self.assertEqual(mini_watch.docker_watchdog_tick(self.cfg, states, 101), [(host, 'docker', 'RECOVERED')])
        alert, recovered = self.texts('event')
        self.assertIn('Docker alert: %s docker-unavailable' % host, alert)
        self.assertIn('Docker recovered: %s' % host, recovered)

    def test_watcher_stall_goes_direct(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.cfg['mini_alerts']['watcher_heartbeats'] = {'max_age_s': 900, 'files': {'health': os.path.join(tmp, 'gone')}}
            states = {}
            mini_watch.watcher_heartbeat_tick(self.cfg, states, 1000)
            self.assertEqual(mini_watch.watcher_heartbeat_tick(self.cfg, states, 1901), [('health', 'SAMPLE_STALE')])
        self.assertEqual([b['channel'] for b in self.hook.bodies], ['direct'])
        self.assertIn('CI watcher stalled', self.hook.bodies[0]['text'])

    def test_tick_queues_events_and_flushes_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, 'mini-health.json')
            Path(path).write_text(json.dumps({'mini2': {'failed_since': 0, 'episode': 0, 'last_probe': 1900}}))
            with mock.patch.object(mini_watch, 'probe', return_value=False), \
                    mock.patch.object(mini_watch, 'disk_tick', return_value=[]), \
                    mock.patch.object(mini_watch, 'docker_watchdog_tick', return_value=[]):
                events = mini_watch.tick(self.cfg, state_path=path, now=2000)
            self.assertIn(('mini2', 'DOWN'), events)
            self.assertEqual(json.loads(Path(path).read_text())['_pending_alerts'], [])
        self.assertEqual(len(self.hook.bodies), 1)
        self.assertEqual(self.hook.bodies[0]['channel'], 'event')
        self.assertIn('mini mini2 DOWN', self.hook.bodies[0]['text'])

    def test_a_failed_delivery_keeps_the_queue(self):
        self.hook.status = 503
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, 'mini-health.json')
            Path(path).write_text(json.dumps({'mini2': {'failed_since': 0, 'episode': 0, 'last_probe': 1900}}))
            with mock.patch.object(mini_watch, 'probe', return_value=False), \
                    mock.patch.object(mini_watch, 'disk_tick', return_value=[]), \
                    mock.patch.object(mini_watch, 'docker_watchdog_tick', return_value=[]):
                mini_watch.tick(self.cfg, state_path=path, now=2000)
            self.assertEqual(len(json.loads(Path(path).read_text())['_pending_alerts']), 1)


if __name__ == '__main__':
    unittest.main()
