from contextlib import closing
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
import shutil
import subprocess
import threading
import unittest
from unittest.mock import patch

import stats


class MachinesProtocolTest(unittest.TestCase):
    def test_serves_page_and_records_only_configured_remote_hosts(self):
        order = [('local', 'Local'), ('remote', 'Remote')]
        hosts = {key: stats.blank() for key, _ in order}
        with patch.multiple(stats, ORDER=order, hosts=hosts, LOCAL={'id': 'local'}):
            with ThreadingHTTPServer(('127.0.0.1', 0), stats.H) as server:
                thread = threading.Thread(target=server.serve_forever)
                thread.start()
                try:
                    with closing(HTTPConnection('127.0.0.1', server.server_port, timeout=2)) as client:
                        client.request('GET', '/')
                        page = client.getresponse()
                        self.assertEqual(page.status, 200)
                        body = page.read()
                        self.assertEqual(body, stats.PAGE_PATH.read_bytes())
                        head = body.split(b"</head>", 1)[0]
                        for suffix, ctype in (("png", "image/png"), ("svg", "image/svg+xml")):
                            self.assertIn(f'href="/favicon.{suffix}"'.encode(), head)
                            client.request('GET', f'/favicon.{suffix}')
                            icon = client.getresponse()
                            self.assertEqual(icon.status, 200)
                            self.assertEqual(icon.getheader('Content-Type'), ctype)
                            self.assertEqual(icon.read(), (stats.PAGE_PATH.parents[1] / f'favicon.{suffix}').read_bytes())
                        for host in ('local', 'absent', 'remote'):
                            sample = {'id': host, 'now': {'cpu': 12, 'ram_used': 5, 'ram_total': 10}}
                            client.request('POST', '/push', json.dumps(sample))
                            push = client.getresponse()
                            self.assertEqual(push.status, 204)
                            push.read()
                        client.request('GET', '/api')
                        api = client.getresponse()
                        self.assertEqual(api.status, 200)
                        local, remote = json.loads(api.read())['hosts']
                finally:
                    server.shutdown()
                    thread.join()
        self.assertEqual((local['id'], local['name'], local['online']), ('local', 'Local', False))
        self.assertEqual((remote['id'], remote['name'], remote['online']), ('remote', 'Remote', True))
        self.assertEqual(remote['hist']['ram'], [50.0])

    @unittest.skipUnless(shutil.which("node"), "needs node")
    def test_ssd_capacity_shows_real_values_and_hides_an_unknown_bar(self):
        page = stats.PAGE_PATH.read_text()
        script = page.split("<script>", 1)[1].split("</script>", 1)[0]
        js = """
const document = {addEventListener() {}, body: {classList: {toggle() {}}},
  querySelectorAll() {return []}};
const localStorage = {getItem() {}, setItem() {}};
const addEventListener = () => {};
const requestAnimationFrame = () => {};
const setInterval = () => {};
const fetch = () => new Promise(() => {});
""" + script + """
const label = {};
const bar = {firstElementChild: {style: {}}};
const results = [];
for (const sample of [
  {ssd_used: 412e9, ssd_total: 991e9},
  {ssd_used: 245e9, ssd_total: 245e9},
  {ssd_used: 0, ssd_total: 245e9},
  {ssd_used: 0, ssd_total: 0},
  {}
]) {
  showStorage(label, bar, sample);
  results.push([label.textContent, bar.hidden ? null : 100 * Number(bar.firstElementChild.style.transform.slice(7, -1))]);
}
console.log(JSON.stringify(results));
"""
        result = subprocess.run(["node", "-"], input=js, text=True, capture_output=True, timeout=10, check=True)
        self.assertEqual(json.loads(result.stdout), [
            ["412 GB used · 579 GB free of 1 TB", 100 * 412 / 991],
            ["245 GB used · 0 GB free of 245 GB", 100],
            ["0 GB used · 245 GB free of 245 GB", 0],
            ["Capacity unavailable", None],
            ["Capacity unavailable", None],
        ])

    def overflow_page(self, steps):
        page = stats.PAGE_PATH.read_text()
        self.assertIn(".overflow[hidden]{display:none}", page)
        self.assertRegex(page, r"\.ov-boxes\{[^}]*grid-template-columns:repeat\(auto-fill,minmax\(92\.5px,1fr\)\)")
        script = page.split("<script>", 1)[1].split("</script>", 1)[0]
        js = """
const node = () => {
  const n = {hidden: false, dataset: {}, textContent: "", title: "", className: "", children: [], classes: new Set(),
    style: {setProperty(k, v) {this[k] = v}},
    classList: {add: c => n.classes.add(c), toggle: (c, on) => on ? n.classes.add(c) : n.classes.delete(c)},
    append(child) {child.parent = n; n.children.push(child)},
    remove() {n.parent.children.splice(n.parent.children.indexOf(n), 1)}};
  return n;
};
const parts = {h2: node(), ".ov-state": node(), ".ov-note": node(), ".ov-boxes": node()};
const band = Object.assign(node(), {querySelector: s => parts[s]});
const timers = [];
const setTimeout = f => timers.push(f);
const document = {addEventListener() {}, body: {classList: {toggle() {}}}, querySelectorAll() {return []},
  getElementById: id => id === "overflow" ? band : null, createElement: node};
const localStorage = {getItem() {}, setItem() {}};
const addEventListener = () => {};
const requestAnimationFrame = () => {};
const setInterval = () => {};
const fetch = () => new Promise(() => {});
""" + script + """
const cards = () => parts[".ov-boxes"].children;
const all = (n, cls) => [...(n.className === cls ? [n] : []), ...n.children.flatMap(c => all(c, cls))];
const text = n => n.textContent + n.children.map(text).join("");
const card = n => {
  const [cpu, mem] = all(n, "bar").map(b => b.children[0].style), [cpuText, memText] = all(n, "bx-v").map(text);
  return {name: text(all(n, "bx-name")[0]), cpu: [cpuText, cpu.width, cpu.background],
    mem: [memText, mem.width, mem.background], state: [...n.classes].join(" "), title: n.title};
};
const look = () => ({hidden: band.hidden, state: band.dataset.state, name: parts.h2.textContent,
  pill: parts[".ov-state"].textContent, note: parts[".ov-note"].textContent, cards: cards().map(card)});
const box = (id, label, ran_s, state, live = {}) => ({id, label, ran_s, state, machine: null, cpu_pct: null, mem_pct: null,
  mem_used_gb: null, mem_limit_gb: null, cpus: null, ...live});
const row = (state, boxes, why = null, name = "Outside1") => ({name, state, jobs: boxes.length, why, boxes});
const runTimers = () => timers.splice(0).forEach(f => f());
""" + steps
        result = subprocess.run(["node", "-"], input=js, text=True, capture_output=True, timeout=10, check=True)
        return json.loads(result.stdout)

    @unittest.skipUnless(shutil.which("node"), "needs node")
    def test_overflow_band_shows_one_card_per_box_with_its_cpu_and_memory(self):
        seen = self.overflow_page("""
const seen = [];
renderOverflow(undefined); seen.push(look());
renderOverflow(row("standby", [])); seen.push(look());
renderOverflow(row("active", [
  box("a", "unit <b>&amp; 1/6", 412, "active", {machine: "box-7", cpu_pct: 78, mem_pct: 61, mem_used_gb: 4.7, mem_limit_gb: 7.75, cpus: 4}),
  box("b", "lint", 3884, "active"),
  box("c", "land gate", 6, "starting", {machine: "box-9"}),
  box("d", "missing machine", 8, "starting"),
])); seen.push(look());
const visible = cards().map(text);
renderOverflow(row("active", [
  box("m80", "at 80", 52, "active", {cpu_pct: 0, mem_pct: 80, cpus: 1}),
  box("m81", "at 81", 65, "active", {cpu_pct: 140, mem_pct: 81}),
  box("m90", "at 90", 3600, "active", {mem_used_gb: 14.4, mem_limit_gb: 16}),
  box("m91", "at 91", 59, "active", {cpu_pct: 99.6, mem_pct: 91, mem_used_gb: 7.04, mem_limit_gb: 7.75}),
  box("over", "past the limit", 60, "active", {mem_pct: 130}),
  box("large", "large memory", 90, "active", {mem_used_gb: 96.5, mem_limit_gb: 128.5, mem_pct: 75}),
  box("spike", "oversize reading", 90, "active", {cpu_pct: 100001, mem_pct: 100002}),
])); runTimers(); seen.push(look().cards);
renderOverflow(row("paused", [box("m80", "at 80", 53, "active")], "budget limit")); runTimers(); seen.push(look());
renderOverflow(row("paused", [], "budget limit")); runTimers(); seen.push(look());
renderOverflow(row("unconfigured", [], null, "Cloud overflow")); seen.push(look());
renderOverflow(null); seen.push(look().hidden);
console.log(JSON.stringify([...seen, visible]));
""")
        ram, warn, crit, cpu = "var(--ram)", "var(--warn)", "var(--crit)", "var(--ecore)"
        standby = {"hidden": False, "state": "standby", "name": "Outside1", "pill": "standby",
                   "note": "optional · 0 jobs · starts only when every local box is full", "cards": []}
        self.assertEqual(seen[0]["hidden"], True)
        self.assertEqual(seen[1], standby)
        self.assertEqual(seen[2], dict(standby, state="active", pill="active", note="2 running · 2 starting", cards=[
            {"name": "box-7", "cpu": ["78%", "78%", cpu], "mem": ["4.7/7.8G", "61%", ram],
             "state": "", "title": "unit <b>&amp; 1/6\nbox-7\nCPU 78% of 4 cores\nMemory 4.7 of 7.75 GB (61%)\n6m 52s"},
            {"name": "—", "cpu": ["—", "0%", cpu], "mem": ["—", "0%", ram], "state": "",
             "title": "lint\n1h 04m"},
            {"name": "box-9", "cpu": ["—", "0%", cpu], "mem": ["—", "0%", ram],
             "state": "starting", "title": "land gate\nbox-9\n6s"},
            {"name": "starting…", "cpu": ["—", "0%", cpu], "mem": ["—", "0%", ram],
             "state": "starting", "title": "missing machine\n8s"},
        ]))
        self.assertEqual([(c["cpu"][:2], c["mem"], c["title"].split("\n")[1:]) for c in seen[3]], [
            (["0%", "0%"], ["80%", "80%", ram], ["CPU 0% of 1 core", "Memory 80%", "52s"]),
            (["140%", "100%"], ["81%", "81%", warn], ["CPU 140%", "Memory 81%", "1m 05s"]),
            (["—", "0%"], ["14.4/16G", "90%", warn], ["Memory 14.4 of 16 GB (90%)", "1h 00m"]),
            (["100%", "99.6%"], ["7.0/7.8G", "91%", crit], ["CPU 100%", "Memory 7.04 of 7.75 GB (91%)", "59s"]),
            (["—", "0%"], ["130%", "100%", crit], ["Memory 130%", "1m 00s"]),
            (["—", "0%"], ["75%", "75%", ram], ["Memory 96.5 of 128.5 GB (75%)", "1m 30s"]),
            (["9999+%", "100%"], ["9999+%", "100%", crit], ["CPU 100001%", "Memory 100002%", "1m 30s"]),
        ])
        self.assertEqual((seen[4]["state"], seen[4]["pill"], seen[4]["note"], [c["name"] for c in seen[4]["cards"]]),
                         ("paused", "paused", "closed · budget limit · 1 running", ["—"]))
        self.assertEqual((seen[5]["note"], seen[5]["cards"]), ("closed · budget limit", []))
        self.assertEqual(seen[6], {"hidden": False, "state": "unconfigured", "name": "Cloud overflow", "pill": "not set up",
                                   "note": "optional · connect an outside runner to spill over when local boxes are full",
                                   "cards": []})
        self.assertEqual(seen[7], True)
        self.assertEqual(seen[8], ["box-7CPU78%MEM4.7/7.8G", "—CPU—MEM—", "box-9CPU—MEM—", "starting…CPU—MEM—"])

    @unittest.skipUnless(shutil.which("node"), "needs node")
    def test_overflow_cards_stay_for_a_box_that_stays_and_leave_with_a_box_that_ends(self):
        seen = self.overflow_page("""
const names = () => cards().map(n => card(n).name + (n.classes.has("leaving") ? " (leaving)" : ""));
const delays = () => cards().map(n => n.style["--i"]);
renderOverflow(row("active", [box("a", "first", 5, "starting"), box("b", "second", 9, "active", {machine: "bx_b", cpu_pct: 10})]));
const [first, second] = cards(), seen = [names(), delays()];
renderOverflow(row("active", [box("a", "first", 6, "active", {machine: "bx_a", cpu_pct: 55}),
  box("b", "second", 10, "active", {machine: "bx_b", cpu_pct: 20}),
  box("c", "third", 0, "starting", {machine: "bx_c"}), box("d", "fourth", 0, "starting", {machine: "bx_d"})]));
seen.push(names(), delays(), cards()[0] === first && cards()[1] === second, card(first), timers.length);
renderOverflow(row("active", [box("b", "second", 11, "active", {machine: "bx_b", cpu_pct: 30}),
  box("d", "fourth", 1, "starting", {machine: "bx_d"})]));
seen.push(names(), cards()[1] === second, card(second).cpu[0]);
runTimers(); seen.push(names(), cards()[0] === second);
renderOverflow(row("active", [box("b", "second", 12, "active", {machine: "bx_b"}), box("a", "first again", 0, "starting")]));
runTimers(); seen.push(names(), cards()[1] !== first);
renderOverflow(undefined); renderOverflow(row("standby", [])); seen.push(names()); runTimers(); seen.push(names());
console.log(JSON.stringify(seen));
""")
        self.assertEqual(seen, [
            ["starting…", "bx_b"], [0, 1],
            ["bx_a", "bx_b", "bx_c", "bx_d"], [0, 1, 0, 1], True,
            {"name": "bx_a", "cpu": ["55%", "55%", "var(--ecore)"], "mem": ["—", "0%", "var(--ram)"],
             "state": "", "title": "first\nbx_a\nCPU 55%\n6s"}, 0,
            ["bx_a (leaving)", "bx_b", "bx_c (leaving)", "bx_d"], True, "30%",
            ["bx_b", "bx_d"], True,
            ["bx_b", "starting…"], True,
            ["bx_b (leaving)", "starting… (leaving)"], [],
        ])
