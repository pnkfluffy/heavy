/** @type {Map<string, Record<string, any>>} */
const cache = new Map();
/** @param {string} name */
const fileName = name => /^[a-zA-Z0-9_-]+\.json$/.test(name);

/**
 * @param {string} base
 * @param {{ readFile: (path: string, encoding: 'utf8') => Promise<string>, readdir: (path: string) => Promise<string[]>, stat: (path: string) => Promise<{ mtimeMs: number, size: number }>, now: number }} deps
 */
export async function readSchedulerAttempts(base, { readFile, readdir, stat, now }) {
  try {
    const paths = new Map();
    for (const folder of [`${base}/scheduler-workers`, `${base}/scheduler-workers/archive`]) {
      let names;
      try { names = await readdir(folder); }
      catch (error) { if (/** @type {any} */ (error).code === 'ENOENT' && folder.endsWith('/archive')) continue; throw error; }
      for (const name of names.filter(fileName)) if (!paths.has(name)) paths.set(name, `${folder}/${name}`);
    }
    const pending = [...paths.values()];
    const present = new Set(pending);
    for (const path of cache.keys()) if (path.startsWith(`${base}/scheduler-workers/`) && !present.has(path)) cache.delete(path);
    let next = 0;
    /** @type {Record<string, any>[]} */
    const records = [];
    await Promise.all(Array.from({ length: Math.min(8, pending.length) }, async () => {
      while (next < pending.length) {
        const path = pending[next++];
        let info;
        try { info = await stat(path); } catch (error) { if (/** @type {any} */ (error).code === 'ENOENT') continue; throw error; }
        if (info.mtimeMs < now - 86400000) { cache.delete(path); continue; }
        const prior = cache.get(path);
        let summary = prior?.mtime === info.mtimeMs && prior?.size === info.size ? prior.record : null;
        if (!summary) {
          let row;
          try { row = JSON.parse(await readFile(path, 'utf8')); }
          catch (error) { if (/** @type {any} */ (error).code === 'ENOENT') continue; throw error; }
          const stage = row.key?.[0] === 'bisect' || row.batch ? 'bisect' : row.item?.lane;
          summary = ['done', 'failed'].includes(row.status) && typeof stage === 'string' ? {
            id: path.split('/').at(-1), stage, at: info.mtimeMs, started: row.started * 1000,
            sha: row.item?.sha ?? row.item?.cohort_tip ?? null,
            verdict: row.status === 'failed' ? 'infra' : 'green',
            errorClass: /^([a-z][a-z0-9_]{0,63}):/i.exec(row.error ?? '')?.[1] ?? null,
          } : null;
          cache.set(path, { mtime: info.mtimeMs, size: info.size, record: summary });
        }
        if (summary) records.push(summary);
      }
    }));
    return { attempts: records, error: null };
  } catch { return { attempts: [], error: 'source unreadable' }; }
}
