// Screenshots of the page with headless Chromium over the DevTools protocol (Node 22, no packages).
// Run on a Mac through heavy:  heavy --lane work --os darwin -- node dashboard/factory/shoot_chromium.mjs BASE 'PLAN'
// BASE: the dashboard URL. PLAN: JSON list of {name, hash, w, h, settle (s), reduce (prefers-reduced-motion), js (run
// before the shot), full (true: the whole page height), dpr (device pixel ratio, default 1), ready (instead of settle: load the page afresh and wait for its load event, no finite animation and, when a string, that expression), shot (false: no screenshot)}. Chromium: the newest Playwright headless shell in
// ~/Library/Caches/ms-playwright (or CHROMIUM). Prints one line per image: NAME <base64 PNG>; notes go to stderr.
import { execFile, spawn } from 'node:child_process';
import http from 'node:http';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

function defaultPort() {
  const unit = fs.readFileSync(new URL('../../systemd/ci-factory-dashboard.service', import.meta.url), 'utf8');
  return unit.match(/^Environment=PORT=(\d+)$/m)[1];
}

const SITE = process.argv[2] || `http://127.0.0.1:${process.env.PORT ?? defaultPort()}`;
const PLAN = JSON.parse(process.argv[3] || '[{"name":"factory","hash":"#factory","w":1920,"h":1080,"settle":3}]');
const sleep = ms => new Promise(r => setTimeout(r, ms));

function chromium() {
  if (process.env.CHROMIUM) return process.env.CHROMIUM;
  const root = path.join(os.homedir(), 'Library/Caches/ms-playwright');
  const dirs = fs.readdirSync(root).filter(d => d.startsWith('chromium_headless_shell-')).sort((a, b) => +b.split('-')[1] - +a.split('-')[1]);
  for (const d of dirs) for (const sub of ['chrome-mac-arm64', 'chrome-mac', 'chrome-headless-shell-mac-arm64']) {
    const p = path.join(root, d, sub, sub.startsWith('chrome-headless') ? 'chrome-headless-shell' : 'headless_shell');
    if (fs.existsSync(p)) return p;
  }
  throw new Error('no Playwright headless shell under ' + root);
}

// macOS keeps the Playwright Chromium off the tailnet (local network privacy: ERR_CONNECTION_TIMED_OUT): Chromium loads
// the page through a small read-only proxy on 127.0.0.1 run by this node process.
// The fetch goes through /usr/bin/curl: on some Macs node is kept off the tailnet as well, the system curl is not.
const curl = url => new Promise((ok, no) => execFile('/usr/bin/curl', ['-s', '-i', '--max-time', '30', url],
  { encoding: 'buffer', maxBuffer: 64 << 20 }, (e, out) => e ? no(e) : ok(out)));
const proxy = http.createServer(async (req, res) => {
  try {
    let out = await curl(SITE + req.url), cut;
    while ((cut = out.indexOf('\r\n\r\n')) >= 0 && /^HTTP\/\S+ 1\d\d/.test(out.subarray(0, 20).toString())) out = out.subarray(cut + 4);
    cut = out.indexOf('\r\n\r\n');
    const head = out.subarray(0, cut).toString(), status = +(head.match(/^HTTP\/\S+ (\d+)/) || [0, 502])[1];
    const ct = (head.match(/^content-type:\s*(.+)$/im) || [0, 'application/octet-stream'])[1].trim();
    res.writeHead(status, { 'content-type': ct, 'cache-control': 'no-store' });
    res.end(out.subarray(cut + 4));
  } catch (e) { res.writeHead(502); res.end(String(e)); }
});
await new Promise(r => proxy.listen(0, '127.0.0.1', r));
const BASE = `http://127.0.0.1:${proxy.address().port}`;
console.error('proxy', BASE, '->', SITE);
const prof = fs.mkdtempSync(path.join(os.tmpdir(), 'cif-cr-'));
const bin = chromium();
console.error('chromium', bin);
// Linux: Ubuntu's AppArmor blocks Chromium's user-namespace sandbox; the page is our own local test page
const proc = spawn('nice', ['-n', '15', bin, '--headless', '--remote-debugging-port=0', `--user-data-dir=${prof}`, '--no-first-run',
  ...(process.platform === 'linux' ? ['--no-sandbox'] : []),
  '--hide-scrollbars', '--disable-features=AsyncDns', '--force-device-scale-factor=1', 'about:blank'], { stdio: ['ignore', 'ignore', 'pipe'] });
let notes = '';
const port = new Promise((ok, no) => {
  proc.stderr.on('data', d => {
    if (notes.length < 65536) notes += d;
    const m = /DevTools listening on ws:\/\/[^/\s]+:(\d+)\//.exec(notes);
    if (m) ok(m[1]);
  });
  proc.on('exit', code => no(new Error(`chromium exited (${code}): ${notes.slice(-500)}`)));
});
let ws, seq = 0;
const wait = new Map(), loaded = new Set();
const QUIET = `!document.getAnimations().some(a=>a.playState==='running'&&isFinite(a.effect?.getComputedTiming().endTime))`;
async function connect() {
  const at = await Promise.race([port, new Promise((_, no) => setTimeout(() => no(new Error('chromium did not start')), 10000).unref())]);
  for (let i = 0; i < 100; i++) {
    try {
      const l = await (await fetch(`http://127.0.0.1:${at}/json/list`)).json();
      const pg = l.find(t => t.type === 'page');
      if (pg) return pg.webSocketDebuggerUrl;
    } catch { /* not up yet */ }
    await sleep(100);
  }
  throw new Error('chromium did not start');
}
const send = (method, params = {}) => new Promise((res, rej) => {
  const id = ++seq;
  wait.set(id, { res, rej });
  ws.send(JSON.stringify({ id, method, params }));
});
try {
  ws = new WebSocket(await connect());
  await new Promise((r, j) => { ws.onopen = r; ws.onerror = j; });
  ws.onmessage = e => {
    const m = JSON.parse(e.data);
    if (m.id && wait.has(m.id)) { const w = wait.get(m.id); wait.delete(m.id); m.error ? w.rej(new Error(m.error.message)) : w.res(m.result); }
    if (m.method === 'Page.lifecycleEvent' && m.params.name === 'load') loaded.add(m.params.loaderId);
  };
  await send('Page.enable');
  await send('Page.setLifecycleEventsEnabled', { enabled: true });
  await send('Runtime.enable');
  for (const s of PLAN) {
    await send('Emulation.setDeviceMetricsOverride', { width: s.w, height: s.h, deviceScaleFactor: s.dpr || 1, mobile: s.w < 600 });
    await send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-reduced-motion', value: s.reduce ? 'reduce' : 'no-preference' }] });
    if (s.ready) await send('Page.navigate', { url: 'about:blank' });
    const nav = await send('Page.navigate', { url: BASE + '/' + (s.hash || '') });
    if (nav.errorText) console.error(s.name, 'navigate:', nav.errorText);
    if (s.ready) {
      const expression = `(${QUIET})&&!!(${s.ready === true ? 'true' : s.ready})`;
      const ready = async () => loaded.has(nav.loaderId) &&
        (await send('Runtime.evaluate', { expression, returnByValue: true })).result?.value === true;
      let ok = await ready();
      if (!ok) console.error(s.name, 'waits for the page');
      for (const end = Date.now() + 60000; !ok && Date.now() < end; ok = await ready()) await sleep(50);
      if (!ok) console.error(s.name, 'not ready after 60 s');
    } else {
      for (const end = Date.now() + 60000; Date.now() < end; await sleep(100)) {
        const state = await send('Runtime.evaluate', { expression: 'document.readyState', returnByValue: true });
        if (state.result?.value === 'complete') break;
      }
      await sleep((s.settle || 3) * 1000);
    }
    if (s.js) {
      const r = await send('Runtime.evaluate', { expression: s.js, awaitPromise: true, returnByValue: true });
      console.error(s.name, 'js ->', JSON.stringify(r.result && r.result.value));
      if (r.exceptionDetails) console.error(s.name, 'js error', r.exceptionDetails.exception?.description ?? r.exceptionDetails.text);
    }
    if (s.shot === false) continue;
    if (s.js) await sleep(1500);
    let clip;
    if (s.full) {
      const m = await send('Page.getLayoutMetrics');
      const h = Math.ceil((m.cssContentSize || m.contentSize).height);
      clip = { x: 0, y: 0, width: s.w, height: Math.min(h, 6000), scale: 1 };
    }
    const shot = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: !!s.full, ...(clip ? { clip } : {}) });
    process.stdout.write(`${s.name} ${shot.data}\n`);
    console.error('shot', s.name);
  }
} finally {
  try { ws && ws.close(); } catch { /* closed */ }
  proc.kill('SIGTERM');
  proxy.close();
  await sleep(300);
  fs.rmSync(prof, { recursive: true, force: true });
}
