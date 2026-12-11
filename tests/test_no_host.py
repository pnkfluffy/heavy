"""With no answering host, heavy waits only when something can still start the job (the queue or an outside runner)."""
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router"))
import heavy


def answers(probes):
    """admission_probe answers: the given ones, then the last one again for every later call."""
    probes = list(probes)
    state = {"n": 0}

    def probe(*args, **kwargs):
        state["n"] += 1
        if state["n"] > 40:
            raise AssertionError("placement did not end after 40 probes")
        return probes[min(state["n"], len(probes)) - 1]
    return probe


def placement_patches(probes):
    return dict(mini_start_slot_block=mock.Mock(return_value=None), mini_memory_block=mock.Mock(return_value=None),
                reexec_if_code_changed=mock.Mock(),
                config_changed_since=mock.Mock(return_value=False), copy_slots_in_use=mock.Mock(return_value=(0, 0, {})),
                host_excluded=mock.Mock(return_value=False), admission_probe=mock.Mock(side_effect=answers(probes)),
                host_preflight=mock.Mock(return_value=(True, None)), capability_block=mock.Mock(return_value=None),
                measured_mini=mock.Mock(return_value=.5), ciq_pass=mock.Mock(), ciq_note=mock.Mock(), queue_note=mock.Mock(), queue_sleep=mock.Mock(),
                ciq_sleep=mock.Mock(), class_prefer=mock.Mock(return_value=["mini1"]))


CFG = {"classes": {"compute": {"prefer": ["mini1"]}}, "machines": {"mini1": {"cores": 10}},
       "local_fallback": True, "queue_poll_s": 0}
PROBE = {"tools": [], "ncpu": 10, "load": [0]}


class NoReachableHost(unittest.TestCase):
    def setUp(self):
        saved = dict(heavy._GATE_JOB)
        heavy._GATE_JOB.clear()
        heavy._GATE_JOB.update(job="job", seedable=True)
        self.addCleanup(lambda: (heavy._GATE_JOB.clear(), heavy._GATE_JOB.update(saved)))

    def pick(self, probes, queue):
        patches = placement_patches(probes)
        with mock.patch.multiple(heavy, ciq_client=queue, **patches), mock.patch.dict(os.environ, {}, clear=True):
            return heavy.pick_measured("compute", dict(CFG), None, (2, 1), [], lambda *a, **k: True, "medium", None), patches

    def test_without_queue_or_outside_runner_heavy_stops_with_a_clear_message(self):
        (host, why, cpus), patches = self.pick([None] * 10, None)
        self.assertIsNone(host)
        self.assertIn("no job host is reachable (checked: mini1) and no queue (ciq) or outside runner is there", why)
        self.assertTrue(heavy._GATE_JOB.get("no_host_fail"))
        self.assertEqual(patches["admission_probe"].call_count, heavy.NO_HOST_PASSES)
        notes = [call.args[0] for call in patches["queue_note"].call_args_list]
        self.assertIn("no job host is reachable (checked: mini1); waiting for an eligible host", notes)

    def test_with_the_queue_a_down_host_is_waited_for(self):
        (host, _, _), _ = self.pick([None, None, None, PROBE], mock.Mock(order=mock.Mock(return_value=None)))
        self.assertEqual(host, "mini1")
        self.assertNotIn("no_host_fail", heavy._GATE_JOB)

    def test_a_host_that_comes_back_within_the_passes_is_used(self):
        (host, _, _), _ = self.pick([None, PROBE], None)
        self.assertEqual(host, "mini1")

    def test_waiting_reports_the_memory_guard_that_blocks_where(self):
        reason = "memory guard: swap-outs exceed the admission limit"
        patches = placement_patches([PROBE])
        patches["mini_memory_block"].return_value = reason
        patches["ciq_sleep"].side_effect = StopIteration
        reserve = mock.Mock()
        with mock.patch.multiple(heavy, ciq_client=None, **patches), mock.patch.dict(os.environ, {}, clear=True):
            args = ("compute", dict(CFG), None, (2, 1), [])
            heavy.pick_measured(*args, None, "medium", None)
            self.assertEqual(heavy._GATE_JOB["refusals"]["mini1"], reason)
            with self.assertRaises(StopIteration):
                heavy.pick_measured(*args, reserve, "medium", None)
        reserve.assert_not_called()
        messages = [call.args[0] for call in patches["queue_note"].call_args_list]
        self.assertTrue(any("waiting" in message and reason in message for message in messages), messages)

    def test_an_installed_plug_keeps_a_job_that_may_go_outside_waiting(self):
        with mock.patch.object(heavy, "ciq_client", None), mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(heavy, "outside_names", return_value=["fake"]), mock.patch.dict(heavy._GATE_JOB, {"outside_ok": True}):
            self.assertFalse(heavy.waiting_cannot_help({}, {"mini1": None}))
            self.assertTrue(heavy.outside_possible())
        with mock.patch.object(heavy, "outside_names", return_value=["fake"]), mock.patch.dict(heavy._GATE_JOB, {"outside_ok": False}):
            self.assertFalse(heavy.outside_possible())                # heavy's own rules keep the job local
        with mock.patch.object(heavy, "outside_names", return_value=[]), mock.patch.dict(heavy._GATE_JOB, {"outside_ok": True}):
            self.assertFalse(heavy.outside_possible())                # no plug: local hosts only
        with mock.patch.object(heavy, "ciq_client", None), mock.patch.dict(os.environ, {}, clear=True):
            self.assertTrue(heavy.waiting_cannot_help({}, {"mini1": None}))
            self.assertTrue(heavy.waiting_cannot_help({}, {}))
            self.assertFalse(heavy.waiting_cannot_help({"ciq_required": True}, {}))
            self.assertFalse(heavy.waiting_cannot_help({}, {"mini1": PROBE}))


class HostsFileNamed(unittest.TestCase):
    """The no-host message names the file that lists the hosts: system.json, or a routing.json with no system.json."""
    def message(self, *files):
        with tempfile.TemporaryDirectory() as folder:
            for name in files:
                with open(os.path.join(folder, name), "w", encoding="utf-8") as stream:
                    stream.write('{"version": 1, "hosts": {"dead": {"ssh": "dead"}}}' if name == "system.json"
                                 else '{"machines": {"dead": {}}}')
            with mock.patch.object(heavy, "site_routing_path", return_value=os.path.join(folder, "routing.json")):
                return heavy.no_host_message({"dead": None}).replace(os.path.realpath(folder), folder), folder

    def test_a_system_file_fleet_is_told_to_check_its_system_file(self):
        for files in (("system.json",), ("system.json", "routing.json"), ()):
            with self.subTest(files=files):
                message, folder = self.message(*files)
                self.assertIn("checked: dead", message)
                self.assertIn("check the hosts in %s" % os.path.join(folder, "system.json"), message)
                self.assertNotIn("routing.json", message)

    def test_a_routing_file_fleet_is_told_to_check_its_routing_file(self):
        message, folder = self.message("routing.json")
        self.assertIn("check the hosts in %s" % os.path.join(folder, "routing.json"), message)


class NodeOnNoHost(unittest.TestCase):
    """Review R2 of a job pinned to Node 26.12.0, which no runner has, waited 1,904 s with "missing from
    runner cache" on every host. It now stops after one placement pass with that reason."""
    def setUp(self):
        saved = dict(heavy._GATE_JOB)
        heavy._GATE_JOB.clear()
        heavy._GATE_JOB.update(job="job", seedable=True, node_requirement="26.12.0")
        self.addCleanup(lambda: (heavy._GATE_JOB.clear(), heavy._GATE_JOB.update(saved)))

    def pick(self, probes):
        patches = placement_patches(probes)
        queue = mock.Mock(order=mock.Mock(return_value=None))
        with mock.patch.multiple(heavy, ciq_client=queue, **patches), mock.patch.dict(os.environ, {}, clear=True):
            return heavy.pick_measured("compute", dict(CFG), None, (2, 1), [], lambda *a, **k: True, "medium", None), patches

    def test_a_pin_no_host_has_stops_in_one_pass(self):
        (host, why, _), patches = self.pick([dict(PROBE, node_versions=["26.13.0", "22.23.4"])])
        self.assertIsNone(host)
        self.assertIn("Node 26.12.0 is on no eligible host (mini1)", why)
        self.assertTrue(heavy._GATE_JOB.get("no_host_fail"))
        self.assertEqual(patches["admission_probe"].call_count, 1)

    def test_a_host_with_the_pin_or_an_unknown_inventory_keeps_the_job(self):
        (host, _, _), _ = self.pick([dict(PROBE, node_versions=["26.12.0"])])
        self.assertEqual(host, "mini1")
        has = dict(PROBE, node_versions=["26.12.0"])
        for unknown in (None, PROBE, dict(PROBE, node_versions=[], disk_slow={"node": "timed out"})):
            with self.subTest(unknown=unknown):
                self.assertIsNone(heavy.node_nowhere("26.12.0", ["mini1"], {"mini1": unknown}))
        self.assertIsNone(heavy.node_nowhere("lts/jod", ["mini1"], {"mini1": dict(PROBE, node_versions=[])}))
        self.assertIsNone(heavy.node_nowhere("26.12.0", ["mini1", "mini2"],
                                             {"mini1": dict(PROBE, node_versions=["26.13.0"]), "mini2": has}))

    def pick_with_node_probe(self, verdicts, pin=None, busy=False):
        spec = heavy._GATE_JOB["node_requirement"]
        name = "node@" + spec
        heavy._GATE_JOB.update(node_pin=pin, capabilities=[name] if pin else [])
        probes = [dict(PROBE, node_versions=[spec], capabilities={name: verdict}) for verdict in verdicts]
        patches = placement_patches(probes)
        del patches["capability_block"]
        if busy:
            patches["measured_mini"].side_effect = [None, .5]
        queue = mock.Mock(order=mock.Mock(return_value=None))
        with mock.patch.multiple(heavy, ciq_client=queue, **patches), mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(heavy, "_STRICT_CAPS", {name}):
            outcome = heavy.pick_measured("compute", dict(CFG), None, (2, 1), [], lambda *a, **k: True, "medium", None)
        return outcome, patches

    def test_a_busy_host_with_a_failed_node_probe_can_still_take_a_job_without_the_need(self):
        failed = {"ok": False, "error": "exit 1", "age_s": 30}
        (host, why, _), patches = self.pick_with_node_probe([failed], busy=True)
        self.assertEqual(host, "mini1", why)
        self.assertEqual(patches["ciq_sleep"].call_count, 1)

    def test_a_stale_node_failure_waits_for_refresh(self):
        from remote.cr_remote import capability_ttl

        pin = heavy._GATE_JOB["node_requirement"]
        name = "node@" + pin
        stale = {"ok": False, "error": "exit 1", "age_s": capability_ttl(name)}
        fresh = {"ok": True, "age_s": 0}
        (host, why, _), patches = self.pick_with_node_probe([stale, fresh], pin=pin)
        self.assertEqual(host, "mini1", why)
        self.assertEqual(patches["ciq_sleep"].call_count, 1)
        self.assertTrue(any(name in call.args[0] and "probe pending" in call.args[0]
                            for call in patches["queue_note"].call_args_list))

    def test_a_fresh_node_failure_after_refresh_ends_the_wait(self):
        from remote.cr_remote import capability_ttl

        pin = heavy._GATE_JOB["node_requirement"]
        name = "node@" + pin
        old = {"ok": False, "error": "old failure", "age_s": capability_ttl(name)}
        timeout = {"ok": False, "error": "probe timed out after 120s", "age_s": 0}
        (host, why, _), patches = self.pick_with_node_probe([old, timeout], pin=pin)
        self.assertIsNone(host)
        self.assertIn("Node %s is on no eligible host" % pin, why)
        self.assertIn("%s failed on mini1: probe timed out after 120s" % name, why)
        self.assertEqual(patches["ciq_sleep"].call_count, 1)


if __name__ == "__main__":
    unittest.main()
