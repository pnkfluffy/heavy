import os as _os
_os.environ.setdefault("COMPUTE_SITE_CONFIG", _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "testdata", "site.json"))
import json
import tempfile
import unittest
from unittest import mock
import ciq_site; ciq_site.isolate_tests()    # before the import of a queue module
import ciq
import ciq_client
from ciq_site import T  # noqa: E402  (real names: the site file's names section)

class RevertPriority(unittest.TestCase):
    def setUp(self):
        self.q=ciq.Queue(log=lambda _:None)
        self.q.policy['mode']='order'
        self.now=10000.0
    def job(self,name,lane,age=0,tag=''):
        return self.q.hello({'id':name,'lane':lane,'submitted_at':self.now-age,'admission_class':tag},self.now)[0]
    def test_only_hotfix_precedes_revert_and_remaining_lanes_follow_policy(self):
        hotfix=self.job('hotfix','hotfix')
        rev=self.job('revert','revert')
        old_rev=self.job('older-client-revert','gate',tag='revert')
        self.assertEqual(old_rev.lane,'revert')
        self.assertEqual(old_rev.admission_rank,rev.admission_rank)
        work=self.job('work','work')
        gate=self.job('feature','gate')
        release=self.job('release','release')
        batch=self.job('batch','batch')
        expected=[hotfix,old_rev,rev,gate,release,batch,work]
        self.assertEqual(sorted(self.q.jobs.values(),key=self.q.order_key),expected)

    def test_revert_takes_free_capacity_after_real_gates_release_it(self):
        gate=self.job('ordinary','gate',age=5000)
        rev=self.job('revert','gate',tag='revert')
        fits={T('{mini2}'):{'fit':True,'cpu':1,'cores':10,'mem':60}}
        self.q.report(rev,fits,self.now)
        self.assertEqual(self.q.report(gate,fits,self.now)['turn'],[])
        self.assertEqual(self.q.report(rev,fits,self.now)['turn'],[T('{mini2}')])
    def test_client_carries_separate_tag_and_keeps_resources(self):
        info=ciq_client._info({'job':'revert','admission_class':'revert','peak':{'cpus':9.65},'mem_gb':4},'compute',None,False,False,self.now,(2,),{'COMPUTE_LANE':'gate'})
        self.assertEqual(info['admission_class'],'revert')
        self.assertEqual(info['cpu'],9.65)
        self.assertEqual(info['mem_gb'],4)
        self.assertEqual(info['lane'],'gate')
    def test_tag_on_work_cannot_claim_revert_priority(self):
        tagged=self.job('work','work',tag='revert')
        self.assertEqual(tagged.admission_rank,self.q.policy['lane_priority']['order'].index('work'))


class PolicyKept(unittest.TestCase):
    """a missing or broken policy.json never puts a configured queue on the defaults."""
    def setUp(self):
        box = tempfile.TemporaryDirectory()
        self.addCleanup(box.cleanup)
        self.dir = box.name
        self.paths = {"BASE": self.dir, **{key: _os.path.join(self.dir, name) for key, name in (
            ("POLICY", "policy.json"), ("LOG", "ciq.jsonl"), ("STATE", "state.json"), ("CLOSED", "closed.json"),
            ("CAPS", "capabilities.json"))}}
        patch = mock.patch.multiple(ciq, **self.paths)
        patch.start()
        self.addCleanup(patch.stop)
        self.stamp = 0

    def write(self, text):
        with open(ciq.POLICY, "w") as stream:
            stream.write(text)
        self.stamp += 1
        _os.utime(ciq.POLICY, ns=(self.stamp, self.stamp))

    def server(self):
        server = ciq.Server()
        self.addCleanup(server.log_stream.close)
        return server

    def rows(self, ev):
        with open(ciq.LOG) as stream:
            return [row for row in map(json.loads, stream) if row["ev"] == ev]

    def test_a_reload_keeps_the_policy_when_the_file_is_deleted(self):
        self.write(json.dumps({"mode": "order", "fresh_s": 30}))
        server = self.server()
        server.reload_policy()
        _os.unlink(ciq.POLICY)
        for _ in range(2):
            server.reload_policy()
            self.assertEqual((server.queue.policy["mode"], server.queue.policy["fresh_s"]), ("order", 30))
        self.assertEqual([row["kept_mode"] for row in self.rows("policy_error")], ["order"])
        self.write(json.dumps({"mode": "off"}))
        server.reload_policy()
        self.assertEqual(server.queue.policy["mode"], "off")

    def test_a_policy_applies_when_its_good_copy_cannot_be_written(self):
        self.write(json.dumps({"mode": "order"}))
        _os.mkdir(ciq.POLICY + ".good.tmp")
        server = self.server()
        self.assertEqual(server.queue.policy["mode"], "order")
        self.write(json.dumps({"mode": "off"}))
        server.reload_policy()
        self.assertEqual(server.queue.policy["mode"], "off")

    def test_a_start_with_a_broken_or_missing_file_uses_the_last_good_policy(self):
        self.write(json.dumps({"mode": "order", "fresh_s": 30}))
        self.server().reload_policy()
        for name, damage in (("broken", lambda: self.write("{not json")), ("not an object", lambda: self.write("[1]")),
                             ("deleted", lambda: _os.unlink(ciq.POLICY)),
                             ("dangling link", lambda: _os.symlink(_os.path.join(self.dir, "gone.json"), ciq.POLICY))):
            with self.subTest(name):
                damage()
                before = len(self.rows("policy_error"))
                server = self.server()
                self.assertEqual((server.queue.policy["mode"], server.queue.policy["fresh_s"]), ("order", 30))
                server.reload_policy()
                self.assertEqual((server.queue.policy["mode"], server.queue.policy["fresh_s"]), ("order", 30))
                self.assertEqual([row["kept_mode"] for row in self.rows("policy_error")[before:]], ["order"])
                self.assertEqual(server.queue.hello({"id": name}, 1.0)[1]["mode"], "order")

    def test_only_a_fresh_install_runs_on_the_defaults(self):
        server = self.server()
        server.reload_policy()
        self.assertEqual(server.queue.policy, ciq.DEFAULT_POLICY)
        self.assertEqual(self.rows("policy_error"), [])
        self.assertEqual(ciq.load_policy(ciq.POLICY), ciq.DEFAULT_POLICY)

    def test_a_broken_file_does_not_replace_the_last_good_copy(self):
        self.write(json.dumps({"mode": "order"}))
        self.server().reload_policy()
        self.write(json.dumps({"mode": "off"}))
        self.server().reload_policy()
        self.write("{")
        self.server().reload_policy()
        _os.unlink(ciq.POLICY)
        self.assertEqual(self.server().queue.policy["mode"], "off")
