import { mkdir, lstat, readdir, unlink, writeFile, rename } from 'node:fs/promises';

export const MAX_AGE_MS = 7 * 86400000;
export const MAX_BYTES = 2 * 1024 ** 3;
const OWNED = /^(\d{4}-\d\d-\d\dT)(\d\d)-(\d\d)-(\d\d\.\d{3}Z)\.json(?:\.tmp)?$/;

export function expired(entries, now, incoming) {
  const old = entries.filter(entry => entry.at < now - MAX_AGE_MS);
  const rest = entries.filter(entry => entry.at >= now - MAX_AGE_MS).sort((a, b) => b.at - a.at);
  let sum = incoming;
  return [...old, ...rest.filter(entry => (sum += entry.size) > MAX_BYTES)].map(entry => entry.name);
}

const ignoreGone = error => { if (error.code !== 'ENOENT') throw error; };

async function owned(dir) {
  const entries = [];
  for (const name of await readdir(dir)) {
    const match = OWNED.exec(name);
    const at = match && Date.parse(`${match[1]}${match[2]}:${match[3]}:${match[4]}`);
    if (!Number.isFinite(at)) continue;
    try {
      const info = await lstat(`${dir}/${name}`);
      if (info.isFile()) entries.push({ name, at, size: info.size });
    } catch (error) { ignoreGone(error); }
  }
  return entries;
}

/** Writes each shadow snapshot into a private directory it prunes by age and total bytes before writing. */
export function createShadowArchive(dir, now = Date.now) {
  return async value => {
    await mkdir(dir, { recursive: true, mode: 0o700 });
    if (!(await lstat(dir)).isDirectory()) throw new Error('shadow_log_not_a_directory');
    const body = JSON.stringify(value);
    for (const name of expired(await owned(dir), now(), Buffer.byteLength(body))) await unlink(`${dir}/${name}`).catch(ignoreGone);
    const name = `${value.at.replaceAll(':', '-')}.json`;
    await writeFile(`${dir}/${name}.tmp`, body, { mode: 0o600, flag: 'wx' });
    await rename(`${dir}/${name}.tmp`, `${dir}/${name}`);
  };
}
