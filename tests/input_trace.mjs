/**
 * Input tracer of one Node test process, the twin of tests/input_trace.py. Run with
 * NODE_OPTIONS="--import=<root>/tests/input_trace.mjs", HEAVY_INPUT_TRACE (the trace folder) and HEAVY_INPUT_ROOT.
 * It writes the same JSON lines: files read, stat'd or imported ({"read"}, with whether the file existed and with
 * the target of a link), directory listings ({"list"}), CommonJS module searches ({"probe"}), environment names
 * ({"env"}, {"env_all"}), the children that must write their own trace ({"spawn"}) and the whole-tree fallback
 * ({"whole"}) for a shell, a program that is not a traced Node or Python process or is neither a #! script nor an
 * ELF or Mach-O file, a worker thread, a bare package import, a recursive listing or glob, a network connection
 * that is not loopback, a UDP socket, a Unix socket outside the temporary folders, a child without the tracer, or
 * an error in the tracer. A fact that cannot be written stops the process (exit 70). Module loads come from
 * tests/input_trace_hooks.mjs.
 */
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import net from 'node:net';
import dgram from 'node:dgram';
import util from 'node:util';
import workerThreads from 'node:worker_threads';
import childProcess from 'node:child_process';
import Module, { register, syncBuiltinESMExports, isBuiltin } from 'node:module';
import { randomBytes } from 'node:crypto';
import { pathToFileURL, fileURLToPath } from 'node:url';

const out = process.env.HEAVY_INPUT_TRACE;
const root = path.resolve(process.env.HEAVY_INPUT_ROOT || process.cwd());
const roots = [...new Set([root, fs.realpathSync(root)])];
const tests = path.join(root, 'tests');
const loader = fileURLToPath(import.meta.url);
const realEnv = process.env;
const original = { openSync: fs.openSync, writeSync: fs.writeSync, readSync: fs.readSync, closeSync: fs.closeSync,
  lstatSync: fs.lstatSync, realpathSync: fs.realpathSync };
const temp = [os.tmpdir(), '/tmp', '/var/folders', '/private/var/folders', '/private/tmp']
  .map((folder) => {
    try {
      return original.realpathSync(folder) + path.sep;
    } catch {
      return null;
    }
  })
  .filter(Boolean);
const PROGRAMS = ['7f454c46', 'feedface', 'feedfacf', 'cefaedfe', 'cffaedfe', 'cafebabe'];
const loopback = new net.BlockList();
loopback.addSubnet('127.0.0.0', 8, 'ipv4');
loopback.addAddress('::1', 'ipv6');
const seen = new Set();
let busy = 0;
let fd = null;
let spawned = 0;
const image = randomBytes(8).toString('hex');
const SYSTEM_PROGRAMS = ['/usr/bin/', '/bin/'];

function realPath(file) {
  try {
    return original.realpathSync.native(file);
  } catch {
    return path.resolve(file);
  }
}

function emit(fact) {
  const line = JSON.stringify(fact, Object.keys(fact).sort());
  if (seen.has(line) || fd === null) return;
  try {
    original.writeSync(fd, line + '\n');
  } catch (error) {
    process.stderr.write(`input tracer cannot record (${error.code || error.name}); stopping\n`);
    process.exit(70);
  }
  seen.add(line);
}

function absolute(value) {
  if (value === undefined || value === null || typeof value === 'number') return null;
  try {
    let text = value instanceof URL ? fileURLToPath(value) : Buffer.isBuffer(value) ? value.toString() : String(value);
    if (text.startsWith('file:')) text = fileURLToPath(text);
    return path.resolve(text);
  } catch {
    return null;
  }
}

function inside(full) {
  for (const base of roots) {
    if (full === base || full.startsWith(base + path.sep)) {
      return path.relative(base, full).split(path.sep).join('/') || '.';
    }
  }
  return null;
}

function relative(value) {
  const full = absolute(value);
  return full === null ? null : inside(full);
}

function read(value) {
  const full = absolute(value);
  if (full === null) return;
  let real = full;
  try {
    real = original.realpathSync.native(full);
  } catch {}
  const rels = [...new Set([inside(full), inside(real)])].filter((rel) => rel !== null);
  if (!rels.length) return;
  const exists = original.lstatSync(full, { throwIfNoEntry: false }) !== undefined;
  for (const rel of rels.sort()) emit({ exists, read: rel });
}

function list(value, options) {
  const rel = relative(value);
  if (rel === null) return;
  if (options && typeof options === 'object' && options.recursive) {
    emit({ whole: 'recursive directory listing of ' + rel });
  } else {
    emit({ glob: '', list: rel });
  }
}

function guarded(work) {
  if (busy) return;
  busy += 1;
  try {
    work();
  } catch (error) {
    emit({ whole: 'tracer error: ' + (error && error.name) });
  } finally {
    busy -= 1;
  }
}

const LISTS = ['readdir', 'readdirSync', 'opendir', 'opendirSync'];
const READS = ['readFile', 'readFileSync', 'exists', 'existsSync', 'stat', 'statSync', 'lstat', 'lstatSync', 'access',
  'accessSync', 'open', 'openSync', 'createReadStream', 'readlink', 'readlinkSync', 'realpath', 'realpathSync',
  'copyFile', 'copyFileSync', 'cp', 'cpSync', 'statfs', 'statfsSync', 'watch', 'watchFile', 'openAsBlob'];
const WHOLE = ['glob', 'globSync'];
const LINKS = ['link', 'linkSync'];

function wrap(target, name, note) {
  const real = target[name];
  if (typeof real !== 'function') return;
  const traced = function (...args) {
    guarded(() => note(args));
    return real.apply(this, args);
  };
  const descriptors = Object.getOwnPropertyDescriptors(real);
  delete descriptors[util.promisify.custom];
  Object.defineProperties(traced, descriptors);
  const custom = real[util.promisify.custom];
  if (typeof custom === 'function') {
    Object.defineProperty(traced, util.promisify.custom, {
      value: function (...args) {
        guarded(() => note(args));
        return custom.apply(this, args);
      },
    });
  }
  target[name] = traced;
}

function traceFs(target) {
  for (const name of LISTS) wrap(target, name, (args) => list(args[0], args[1]));
  for (const name of READS) wrap(target, name, (args) => {
    read(args[0]);
    if (name.startsWith('cp')) list(args[0], { recursive: true });
  });
  for (const name of WHOLE) wrap(target, name, () => emit({ whole: 'fs.' + name }));
  for (const name of LINKS) wrap(target, name, (args) => read(args[0]));
}

function isLoopback(host) {
  if (host === 'localhost') return true;
  const family = net.isIP(String(host));
  return family !== 0 && loopback.check(String(host), family === 6 ? 'ipv6' : 'ipv4');
}

function shebang(file) {
  let handle;
  try {
    handle = original.openSync(file, 'r');
    const head = Buffer.alloc(256);
    const size = original.readSync(handle, head, 0, 256, 0);
    if (PROGRAMS.includes(head.subarray(0, 4).toString('hex'))) return [];
    const first = head.subarray(0, size).toString().split('\n')[0];
    if (!first.startsWith('#!')) return null;
    const words = first.slice(2).trim().split(/\s+/);
    if (!words[0].startsWith('/')) return null;
    const options = words.length < 2 || words[1].startsWith('-') || words[1].includes('=');
    return path.basename(words[0]) === 'env' && !options ? words.slice(1) : words;
  } catch {
    return null;
  } finally {
    if (handle !== undefined) original.closeSync(handle);
  }
}

function which(program, env, cwd) {
  if (program.includes('/')) return path.resolve(cwd, program);
  for (const folder of (env.PATH || '').split(path.delimiter)) {
    const full = path.resolve(cwd, folder, program);
    try {
      fs.accessSync.call(fs, full, fs.constants.X_OK);
      return full;
    } catch {}
  }
  return path.resolve(cwd, program);
}

function pythonFlags(argv) {
  for (let at = 1; at < argv.length; at += 1) {
    const word = argv[at];
    if (word === '-c' || word === '-m' || !word.startsWith('-') || word === '-') break;
    if (word.startsWith('--')) {
      if (word === '--check-hash-based-pycs') at += 1;
      continue;
    }
    for (const [index, flag] of [...word.slice(1)].entries()) {
      if ('IES'.includes(flag)) return true;
      if ('WX'.includes(flag)) {
        if (index === word.length - 2) at += 1;
        break;
      }
    }
  }
  return false;
}

function pythonTraced(argv, env) {
  if (pythonFlags(argv)) return false;
  const paths = (env.PYTHONPATH || '').split(path.delimiter).filter(Boolean).map((p) => path.resolve(p));
  if (env.HEAVY_INPUT_TRACE !== out || !paths.includes(tests)) return false;
  if (!env.PYTHONNOUSERSITE && Object.entries(site).some(([name, value]) => env[name] !== value)) return false;
  return !paths.slice(0, paths.indexOf(tests)).some((folder) => {
    try {
      return fs.readdirSync.call(fs, folder).some((name) => name.startsWith('sitecustomize'));
    } catch {
      return false;
    }
  });
}

const site = Object.fromEntries(['PYTHONUSERBASE', 'HOME', 'PYTHONHOME'].map((name) => [name, realEnv[name]]));
const PRELOADS = new RegExp('^(-r|--require|--import|--loader|--experimental-loader|--env-file|--env-file-if-exists'
  + '|--experimental-config-file)(=|$)');

function nodeTraced(argv, env) {
  const options = (env.NODE_OPTIONS || '').split(/\s+/).filter(Boolean);
  const own = options.filter((word) => word === `--import=${loader}`);
  const preloads = [...options.filter((word) => word !== `--import=${loader}`), ...nodeOptions(argv)];
  return env.HEAVY_INPUT_TRACE === out && own.length > 0 && !preloads.some((word) => PRELOADS.test(word));
}

function nodeOptions(argv) {
  const words = [];
  for (const word of argv.slice(1)) {
    if (!word.startsWith('-')) break;
    words.push(word);
  }
  return words;
}

function child(file, args, options, shell) {
  const env = (options && options.env) || realEnv;
  if (shell || (options && options.shell)) {
    emit({ whole: 'shell child: ' + String(file).slice(0, 80) });
    return;
  }
  const cwd = path.resolve(String((options && options.cwd) || '.'));
  const program = which(String(file), env, cwd);
  read(program);
  let argv = [program, ...(Array.isArray(args) ? args.map(String) : [])];
  let name = path.basename(program);
  const python = (word) => word.startsWith('python') || word.startsWith('Python');
  if (program === process.execPath) name = 'node';
  const script = program === process.execPath ? [] : shebang(program);
  if (script === null) {
    emit({ whole: `untraced child: ${name} is neither a program nor a #! script with an absolute interpreter` });
    return;
  }
  let exe = program;
  if (script.length) {
    name = path.basename(script[0]);
    argv = [...script, ...argv];
    exe = which(script[0], env, cwd);
    read(exe);
    const binary = shebang(exe);
    if ((name === 'node' || python(name)) && !(binary !== null && binary.length === 0)) {
      emit({ whole: `untraced child: the interpreter ${name} of ${path.basename(program)} is not a program` });
      return;
    }
  }
  if (name === 'node') {
    if (!nodeTraced(argv, env)) {
      emit({ whole: 'Node child without the tracer: its environment drops it or code is preloaded before it' });
      return;
    }
  } else if (python(name)) {
    if (!pythonTraced(argv, env)) {
      const why = pythonFlags(argv) ? 'it runs with -I, -E or -S' : 'its environment drops the tracer';
      emit({ whole: 'Python child without the tracer: ' + why });
      return;
    }
  } else {
    emit({ whole: 'untraced child: ' + name });
    return;
  }
  spawned += 1;
  const fact = { exe: realPath(exe), image, pid: process.pid, spawn: spawned };
  if (SYSTEM_PROGRAMS.some((folder) => path.resolve(exe).startsWith(folder))) fact.system = 1;
  emit(fact);
}

function spawnArgs(args) {
  return Array.isArray(args[1]) ? [args[1], args[2]] : [[], args[1]];
}

function traceChildren() {
  for (const name of ['spawn', 'spawnSync', 'execFile', 'execFileSync']) {
    wrap(childProcess, name, (args) => child(args[0], ...spawnArgs(args), false));
  }
  for (const name of ['exec', 'execSync']) wrap(childProcess, name, (args) => child(args[0], [], args[1], true));
  wrap(childProcess, 'fork', (args) => {
    const [rest, options] = spawnArgs(args);
    read(args[0]);
    const execArgv = (options && options.execArgv) || process.execArgv;
    child(process.execPath, [...execArgv.map(String), String(args[0]), ...rest], options, false);
  });
}

function internal() {
  const stack = new Error().stack.split('\n').slice(3);
  const frame = stack.find((line) => !line.includes(loader));
  return frame !== undefined && frame.includes('node:internal/');
}

function traceEnv() {
  process.env = new Proxy(realEnv, {
    get(target, key) {
      if (typeof key === 'string') guarded(() => emit({ env: key }));
      return Reflect.get(target, key);
    },
    has(target, key) {
      if (typeof key === 'string') guarded(() => emit({ env: key }));
      return Reflect.has(target, key);
    },
    getOwnPropertyDescriptor(target, key) {
      if (typeof key === 'string') guarded(() => emit({ env: key }));
      return Reflect.getOwnPropertyDescriptor(target, key);
    },
    set(target, key, value) {
      target[key] = value;
      return true;
    },
    deleteProperty(target, key) {
      delete target[key];
      return true;
    },
    ownKeys(target) {
      guarded(() => {
        if (!internal()) emit({ env_all: 1 });
      });
      return Reflect.ownKeys(target);
    },
  });
}

function traceRequire() {
  const compile = Module.prototype._compile;
  Module.prototype._compile = function (content, filename) {
    guarded(() => read(filename));
    return compile.call(this, content, filename);
  };
  const resolveFilename = Module._resolveFilename;
  Module._resolveFilename = function (request, parent, ...rest) {
    guarded(() => {
      if (typeof request !== 'string' || isBuiltin(request)) return;
      if (!/^(\.{1,2}(\/|$)|\/)/.test(request)) {
        emit({ whole: 'bare package require: ' + request.slice(0, 80) });
        return;
      }
      const base = path.resolve(parent && parent.filename ? path.dirname(parent.filename) : process.cwd(), request);
      const folder = relative(path.dirname(base));
      if (folder !== null) emit({ name: path.basename(base), probe: folder === '.' ? '' : folder });
    });
    return resolveFilename.call(this, request, parent, ...rest);
  };
}

function traceWorkers() {
  const Real = workerThreads.Worker;
  workerThreads.Worker = class extends Real {
    constructor(...args) {
      guarded(() => emit({ whole: 'worker thread' }));
      super(...args);
    }
  };
}

function connectTarget(args) {
  const first = Array.isArray(args[0]) ? args[0][0] : args[0];
  if (first && typeof first === 'object') return first.path !== undefined ? { path: first.path } : { host: first.host };
  if (typeof first === 'string' && !/^\d+$/.test(first)) return { path: first };
  return { host: typeof args[1] === 'string' ? args[1] : undefined };
}

function traceNetwork() {
  wrap(net.Socket.prototype, 'connect', (args) => {
    const target = connectTarget(args);
    if (target.path !== undefined) {
      let real = String(target.path);
      try {
        real = original.realpathSync.native(path.dirname(real)) + path.sep + path.basename(real);
      } catch {}
      if (!temp.some((folder) => real.startsWith(folder))) {
        emit({ whole: 'Unix socket outside the temporary folders: ' + real.slice(0, 80) });
      }
    } else if (target.host !== undefined && !isLoopback(target.host)) {
      emit({ whole: 'network connection to ' + String(target.host).slice(0, 80) });
    }
  });
  wrap(dgram, 'createSocket', () => emit({ whole: 'UDP socket' }));
  for (const name of ['bind', 'send', 'connect']) {
    wrap(dgram.Socket.prototype, name, () => emit({ whole: 'UDP socket' }));
  }
}

if (out) {
  fd = original.openSync(path.join(out, `${process.pid}-${Date.now()}.node.jsonl`), 'a');
  emit({ exe: realPath(process.execPath), image, ppid: process.ppid, proc: process.pid });
  read(loader);
  read(path.join(tests, 'input_trace_hooks.mjs'));
  traceFs(fs);
  traceFs(fs.promises);
  traceChildren();
  traceWorkers();
  traceNetwork();
  syncBuiltinESMExports();
  traceRequire();
  traceEnv();
  register(pathToFileURL(path.join(tests, 'input_trace_hooks.mjs')), {
    data: { log: path.join(out, `${process.pid}-${Date.now()}.hooks.jsonl`), roots },
  });
}
