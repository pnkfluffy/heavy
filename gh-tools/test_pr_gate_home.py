import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pr_gate


class GateHome(unittest.TestCase):
    """The unit file sets no HOME: the gate takes it from the site setting paths.gate_home."""

    def test_home_from_site_setting(self):
        with tempfile.TemporaryDirectory() as tmp:
            site = Path(tmp) / 'site.json'
            for value, expected in (('gate', os.path.join(pr_gate.HOME, 'gate')), ('.', str(pr_gate.HOME)), ('/abs/home', '/abs/home')):
                site.write_text(json.dumps({'paths': {'gate_home': value}}))
                with mock.patch.dict(os.environ, {'COMPUTE_SITE_CONFIG': str(site)}):
                    sys.modules.pop('site_config', None)
                    self.assertEqual(pr_gate.site_config.gate_home(), expected)
            sys.modules.pop('site_config', None)

    def test_main_sets_home_before_any_command(self):
        with mock.patch.object(pr_gate.site_config, 'gate_home', return_value='/gate/home'), \
                mock.patch.dict(os.environ, {'HOME': '/elsewhere'}), \
                mock.patch.object(pr_gate, 'find', side_effect=lambda store, ref: (os.environ['HOME'], None)), \
                mock.patch.object(pr_gate, 'Store') as store, \
                mock.patch('builtins.print') as shown:
            store.return_value.posted.return_value = None
            pr_gate.main(['status', 'x'])
            self.assertIn('/gate/home', shown.call_args.args[0])

    def test_unit_file_sets_no_home(self):
        unit = (Path(__file__).resolve().parent.parent / 'systemd' / 'cr-pr-gate.service').read_text()
        self.assertNotIn('Environment=HOME=', unit)
