import { test } from 'node:test';
import assert from 'node:assert/strict';
import { appendFile, mkdtemp, open, readFile, rename, rm, stat, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createJsonlTail } from './jsonl-tail.mjs';

async function ledger(t) {
  const dir = await mkdtemp(join(tmpdir(), 'jsonl-tail-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return join(dir, 'rows.jsonl');
}

function countReads(onRead) {
  return async path => {
    const file = await open(path);
    return {
      stat: () => file.stat(),
      close: () => file.close(),
      async read(buffer, offset, length, position) {
        const result = await file.read(buffer, offset, length, position);
        onRead(position, result.bytesRead);
        return result;
      },
    };
  };
}

test('cold scan matches a full read across chunks, including split UTF-8 and CRLF', async t => {
  const path = await ledger(t);
  const text = 'x'.repeat(256 * 1024 - 10) + '雪' + 'y'.repeat(300 * 1024);
  await writeFile(path, JSON.stringify({ text }) + '\r\n\n{"x":1}\n');
  const reads = [];
  const read = createJsonlTail({ open: countReads((position, length) => reads.push({ position, length })) });
  const expected = (await readFile(path, 'utf8')).split('\n').filter(Boolean).map(line => JSON.parse(line));
  assert.deepEqual(await read(path), { rows: expected, malformed: 0, invalid: 0 });
  assert.ok(reads.length > 2);
  assert.ok(reads.every(item => item.length <= 256 * 1024));
});

test('append reads only new bytes past a bounded tail check and holds back a complete JSON value until newline', async t => {
  const path = await ledger(t);
  const start = '{"x":1}\n';
  await writeFile(path, start);
  const reads = [];
  const read = createJsonlTail({ open: countReads((position, length) => reads.push({ position, length })),
    now: () => Date.now() + 10_000 });
  const original = await read(path);
  assert.deepEqual(original.rows, [{ x: 1 }]);
  reads.length = 0;
  assert.deepEqual(await read(path), original);
  assert.deepEqual(reads, []);
  const suffix = '{"x":2}';
  await appendFile(path, suffix);
  assert.deepEqual(await read(path), original);
  await appendFile(path, '\n');
  const [first, second] = await Promise.all([read(path), read(path)]);
  assert.deepEqual(first.rows, [{ x: 1 }, { x: 2 }]);
  assert.deepEqual(second, first);
  assert.deepEqual(original.rows, [{ x: 1 }]);
  assert.deepEqual(reads.filter(item => item.position >= start.length), [
    { position: start.length, length: suffix.length },
    { position: start.length, length: suffix.length + 1 },
  ]);
  assert.ok(reads.filter(item => item.position < start.length).every(item => item.length <= 4096));
});

test('rotation replaces rows even if the new file is larger, and a same-inode shrink resets again', async t => {
  const path = await ledger(t);
  await writeFile(path, '{"x":1}\n');
  const read = createJsonlTail();
  assert.deepEqual((await read(path)).rows, [{ x: 1 }]);
  await rename(path, path + '.old');
  await writeFile(path, '{"x":200}\n{"x":300}\n');
  assert.deepEqual((await read(path)).rows, [{ x: 200 }, { x: 300 }]);
  await writeFile(path, '{"x":4}\n');
  assert.deepEqual((await read(path)).rows, [{ x: 4 }]);
});

test('bad lines are committed once, skipped and counted, valid rows survive, and a reset clears the counts', async t => {
  const path = await ledger(t);
  await writeFile(path, '{"x":1}\nwrong\nnull\n{"x":2}\n{"x":');
  const read = createJsonlTail({ valid: row => row !== null, project: row => row?.x ?? null });
  assert.deepEqual(await read(path), { rows: [1, 2], malformed: 1, invalid: 1 });
  await appendFile(path, '3}\n{torn\n');
  assert.deepEqual(await read(path), { rows: [1, 2, 3], malformed: 2, invalid: 1 });
  await writeFile(path, '{"x":4}\n');
  assert.deepEqual(await read(path), { rows: [4], malformed: 0, invalid: 0 });
});

test('a failed refresh leaves the cursor unchanged for retry', async t => {
  const path = await ledger(t);
  await writeFile(path, '{"x":1}\n');
  let fail = false;
  const read = createJsonlTail({ open: countReads(() => { if (fail) throw Error('interrupted'); }) });
  await read(path);
  await appendFile(path, '{"x":2}\n');
  fail = true;
  await assert.rejects(read(path), /interrupted/);
  fail = false;
  assert.deepEqual((await read(path)).rows, [{ x: 1 }, { x: 2 }]);
});

test('an in-place rewrite on the same inode is read again from the start', async t => {
  const path = await ledger(t);
  const read = createJsonlTail();
  await writeFile(path, '{"sha":"aaa"}\n');
  assert.deepEqual((await read(path)).rows, [{ sha: 'aaa' }]);
  await writeFile(path, '{"sha":"bbb"}\n{"sha":"ccc"}\n');
  assert.deepEqual((await read(path)).rows, [{ sha: 'bbb' }, { sha: 'ccc' }]);
  await writeFile(path, '{"sha":"ddd"}\n{"sha":"eee"}\n');
  assert.deepEqual((await read(path)).rows, [{ sha: 'ddd' }, { sha: 'eee' }]);
  await writeFile(path, '12345\n');
  assert.deepEqual(await read(path), { rows: [12345], malformed: 0, invalid: 0 });
  await writeFile(path, '1234567890\n');
  assert.deepEqual(await read(path), { rows: [1234567890], malformed: 0, invalid: 0 });
});

const line = n => JSON.stringify({ x: n }) + '\n';
const fresh = path => createJsonlTail()(path);

async function editHead(path, text) {
  const file = await open(path, 'r+');
  await file.write(Buffer.from(text), 0, text.length, 0);
  await file.close();
}

for (const coarse of [false, true]) {
  test(`same-inode rewrites and in-place edits are never served from the cache${coarse ? ' under a coarse clock' : ''}`, async t => {
    const path = await ledger(t);
    const writers = [
      () => writeFile(path, line(3) + line(4) + line(5)),
      () => writeFile(path, line(6) + line(7) + line(8)),
      () => editHead(path, '{"x":9}'),
      () => appendFile(path, line(10)),
      () => writeFile(path, line(1)),
    ];
    await writeFile(path, line(0));
    const read = createJsonlTail();
    await read(path);
    for (const write of writers) {
      await write();
      if (coarse) await utimes(path, 1, 1);
      assert.deepEqual(await read(path), await fresh(path));
    }
  });
}

test('a reused inode number does not resume the old file', async t => {
  const path = await ledger(t);
  const reused = async (name, flags) => {
    const file = await open(name, flags);
    return { stat: async () => ({ ...(await file.stat()), dev: 1, ino: 42 }), read: (...a) => file.read(...a), close: () => file.close() };
  };
  const read = createJsonlTail({ open: reused });
  await writeFile(path, line(1));
  await read(path);
  await writeFile(path + '.tmp', line(2) + line(3));
  await rename(path + '.tmp', path);
  assert.deepEqual((await read(path)).rows, [{ x: 2 }, { x: 3 }]);
});

test('a call issued after an append completes sees it, even while an older refresh is pending', async t => {
  const path = await ledger(t);
  await writeFile(path, line(1));
  let release;
  const held = new Promise(resolve => { release = resolve; });
  let first = true;
  const slow = async (name, flags) => {
    const file = await open(name, flags);
    if (!first) return file;
    first = false;
    const stat = await file.stat();
    await held;
    return { stat: async () => stat, read: (...a) => file.read(...a), close: () => file.close() };
  };
  const read = createJsonlTail({ open: slow });
  const before = read(path);
  await new Promise(resolve => setTimeout(resolve, 20));
  await appendFile(path, line(2));
  const after = read(path);
  release();
  assert.deepEqual((await before).rows, [{ x: 1 }]);
  assert.deepEqual((await after).rows, [{ x: 1 }, { x: 2 }]);
});

test('an edit inside the last 4 KiB before the offset is read again after an append', async t => {
  const path = await ledger(t);
  await writeFile(path, Array.from({ length: 400 }, (_, n) => JSON.stringify({ x: n, pad: 'p'.repeat(40) }) + '\n').join(''));
  const read = createJsonlTail();
  await read(path);
  const at = (await readFile(path, 'utf8')).lastIndexOf('p', (await stat(path)).size - 1000);
  const file = await open(path, 'r+');
  await file.write(Buffer.from('q'), 0, 1, at);
  await file.close();
  await appendFile(path, line(400));
  assert.deepEqual(await read(path), await fresh(path));
});
