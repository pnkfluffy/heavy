// Alerts through one interface, the watcher's form of router/notify.py: send(channel, text, target) -> receipt
// {delivered, adapter, channel, detail, error}. channel "event" is a logged event, "direct" a direct message to the
// configured recipient. A failure is a receipt with delivered false (error holds the cause), never a throw; a wrong channel throws.
//
// Adapters:
//   stdout   one JSON line {channel, target, text} on standard output
//   webhook  POST of the same JSON to `url` (`headers`, `timeoutMs` = 20000); delivered on HTTP 2xx
//   argv     `argv`: a command; "{channel}", "{target}" and "{text}" in each argument are replaced; delivered on exit 0
//   ctl      `ctl(op, target, text)`: a site function that throws on failure (`ops` maps the channels to its operations)
import { execFileSync } from 'node:child_process';

export const CHANNELS = ['event', 'direct'];

export function createNotifier({ adapter = 'stdout', url, headers = {}, argv, ctl, ops, timeoutMs = 20000,
  fetchImpl = globalThis.fetch, exec = execFileSync, write = line => process.stdout.write(line) } = {}) {
  const receipt = (channel, delivered, detail = '', error = null) => ({ delivered, adapter, channel, detail, error });
  async function deliver(channel, text, target) {
    const body = { channel, target, text };
    if (adapter === 'stdout') { write(`${JSON.stringify(body)}\n`); return receipt(channel, true); }
    if (adapter === 'webhook') {
      if (!/^https?:\/\//.test(url ?? '')) return receipt(channel, false, 'url must be an http(s) URL');
      const reply = await fetchImpl(url, { method: 'POST', headers: { 'content-type': 'application/json', ...headers },
        body: JSON.stringify(body), signal: AbortSignal.timeout(timeoutMs) });
      return receipt(channel, reply.status >= 200 && reply.status < 300, `HTTP ${reply.status}`);
    }
    if (adapter === 'argv') {
      if (!Array.isArray(argv) || !argv.length) return receipt(channel, false, 'argv must be a list of strings');
      const command = argv.map(part => String(part).replace(/\{(channel|target|text)\}/g, (_, key) => body[key]));
      exec(command[0], command.slice(1), { stdio: ['ignore', 'ignore', 'ignore'], timeout: timeoutMs });
      return receipt(channel, true);
    }
    if (adapter === 'ctl') { ctl(ops[channel], target, text); return receipt(channel, true); }
    return receipt(channel, false, `unknown notify adapter ${adapter}`);
  }
  return {
    async send(channel, text, target) {
      if (!CHANNELS.includes(channel)) throw new Error(`unknown notify channel ${channel}`);
      if (typeof target !== 'string' || !target.trim() || /[\r\n]/.test(target)) return receipt(channel, false, 'target must be one non-empty line');
      try { return await deliver(channel, text, target); }
      catch (error) { return receipt(channel, false, String(error?.message ?? error).slice(0, 200), error); }
    },
  };
}
