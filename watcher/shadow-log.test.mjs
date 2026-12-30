import test, { after } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, readdirSync, readFileSync, symlinkSync, truncateSync, statSync, chmodSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createShadowArchive, MAX_AGE_MS, MAX_BYTES } from './shadow-log.mjs';
import { createShadowMonitor } from './shadow-watch-policy.mjs';

const DAY = 86400000, NOW = Date.parse('2026-06-15T12:00:00.000Z');
const stamp = ms => new Date(ms).toISOString().replaceAll(':', '-');
const roots = [];
const temp = () => { const dir = mkdtempSync(join(tmpdir(), 'shadow-log-')); roots.push(dir); return dir; };
after(() => { for (const dir of roots) { chmodSync(dir, 0o700); rmSync(dir, { recursive: true, force: true }); } });
const put = (dir, ms, size = 10, ext = '.json') => { const file = join(dir, `${stamp(ms)}${ext}`); writeFileSync(file, ''); truncateSync(file, size); return file; };
const value = ms => ({ at: new Date(ms).toISOString(), projects: {} });
const names = dir => readdirSync(dir).sort();

test('removes archives older than seven days and keeps newer ones, writing 0600 in a 0700 dir', async () => {
  const dir = join(temp(), 'log');
  await createShadowArchive(dir, () => NOW)(value(NOW - 1));
  put(dir, NOW - 8 * DAY); put(dir, NOW - 6 * DAY);
  await createShadowArchive(dir, () => NOW)(value(NOW));
  assert.deepEqual(names(dir), [`${stamp(NOW - 6 * DAY)}.json`, `${stamp(NOW - 1)}.json`, `${stamp(NOW)}.json`].sort());
  assert.equal(statSync(join(dir, `${stamp(NOW)}.json`)).mode & 0o777, 0o600);
  assert.equal(statSync(dir).mode & 0o777, 0o700);
});

test('drops the oldest archives once the byte budget is exceeded and keeps the newest', async () => {
  const dir = temp(), size = MAX_BYTES / 4, at = [1, 2, 3, 4].map(hours => NOW - hours * 3600000);
  at.forEach(ms => put(dir, ms, size));
  await createShadowArchive(dir, () => NOW)(value(NOW));
  assert.deepEqual(names(dir), [stamp(NOW), stamp(at[0]), stamp(at[1]), stamp(at[2])].map(s => `${s}.json`).sort());
});

test('keeps the directory inside seven days across repeated writes', async () => {
  const dir = temp();
  for (let step = 0; step < 20; step++) {
    const now = NOW + step * 12 * 3600000;
    await createShadowArchive(dir, () => now)(value(now));
    for (const name of readdirSync(dir)) assert.ok(Date.parse(name.slice(0, 11) + name.slice(11, 19).replaceAll('-', ':') + name.slice(19, 24)) >= now - MAX_AGE_MS, name);
  }
});

test('removes a stale tmp, counts a fresh one, and a failed write leaves no archive', async () => {
  const dir = temp(), stale = put(dir, NOW - 8 * DAY, 10, '.json.tmp'), fresh = put(dir, NOW - DAY, MAX_BYTES - 5, '.json.tmp');
  await createShadowArchive(dir, () => NOW)(value(NOW));
  assert.deepEqual(names(dir), [`${stamp(NOW)}.json`]);
  assert.throws(() => statSync(stale));
  assert.throws(() => statSync(fresh));
  mkdirSync(join(dir, `${stamp(NOW + 1)}.json.tmp`));
  await assert.rejects(createShadowArchive(dir, () => NOW)(value(NOW + 1)));
  assert.equal(names(dir).includes(`${stamp(NOW + 1)}.json`), false);
});

test('never touches symlinks, FIFOs, subdirectories, or a symlinked log dir', async () => {
  const dir = temp(), outside = join(temp(), 'outside.txt'), old = NOW - 9 * DAY;
  writeFileSync(outside, 'keep');
  symlinkSync(outside, join(dir, `${stamp(old)}.json`));
  execFileSync('mkfifo', [join(dir, `${stamp(old + 1)}.json`)]);
  mkdirSync(join(dir, `${stamp(old + 2)}.json`));
  await createShadowArchive(dir, () => NOW)(value(NOW));
  assert.equal(names(dir).length, 4);
  assert.equal(readFileSync(outside, 'utf8'), 'keep');
  const target = temp(); put(target, old);
  const link = join(temp(), 'link'); symlinkSync(target, link);
  await assert.rejects(createShadowArchive(link, () => NOW)(value(NOW)), /shadow_log_not_a_directory/);
  assert.deepEqual(names(target), [`${stamp(old)}.json`]);
});

test('two concurrent archives both succeed over expired files', async () => {
  const dir = temp(); put(dir, NOW - 9 * DAY); put(dir, NOW - 10 * DAY);
  await Promise.all([NOW, NOW + 1].map(ms => createShadowArchive(dir, () => NOW)(value(ms))));
  assert.deepEqual(names(dir), [`${stamp(NOW)}.json`, `${stamp(NOW + 1)}.json`]);
});

test('creates a missing dir', async () => {
  const dir = join(temp(), 'a', 'b');
  await createShadowArchive(dir, () => NOW)(value(NOW));
  assert.deepEqual(names(dir), [`${stamp(NOW)}.json`]);
});

test('an unreadable dir rejects and writes nothing', { skip: process.getuid?.() === 0 }, async () => {
  const dir = temp(); chmodSync(dir, 0o300);
  try { await assert.rejects(createShadowArchive(dir, () => NOW)(value(NOW))); }
  finally { chmodSync(dir, 0o700); }
  assert.deepEqual(names(dir), []);
});

test('leaves unrelated old files alone', async () => {
  const dir = temp(), unrelated = ['notes.txt', '2026-01-01.json', 'x.json.bak'];
  for (const name of unrelated) writeFileSync(join(dir, name), 'x');
  await createShadowArchive(dir, () => NOW)(value(NOW));
  assert.deepEqual(names(dir), [...unrelated, `${stamp(NOW)}.json`].sort());
});

test('a failed archive leaves the shadow sample and its rate-floor rollback intact', async () => {
  const target = temp(), link = join(temp(), 'link'), posts = [];
  symlinkSync(target, link);
  const monitor = createShadowMonitor({ projects: ['a', 'b'], now: () => NOW, archive: createShadowArchive(link, () => NOW),
    get: async () => ({ mode: 'shadow', latest: { snapshot: { rateRemaining: 100 } } }),
    request: async path => { posts.push(path); return { ok: true, status: 200 }; } });
  const result = await monitor();
  assert.deepEqual(result.failures, ['archive']);
  assert.equal(result.archived, false);
  assert.deepEqual(result.modes, { a: 'shadow', b: 'shadow' });
  assert.deepEqual(result.rateAlerts, ['a', 'b']);
  assert.equal(posts.length, 2);
  assert.deepEqual(names(target), []);
});
