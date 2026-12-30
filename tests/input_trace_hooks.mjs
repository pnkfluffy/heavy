/**
 * Module hooks of tests/input_trace.mjs: each loaded file of the repository is a {"read"} line, and a bare package
 * import (resolved through node_modules folders that the tracer does not key) is a {"whole"} line.
 */
import fs from 'node:fs';
import path from 'node:path';
import { isBuiltin } from 'node:module';
import { fileURLToPath } from 'node:url';

let fd = null;
let roots = [];
const seen = new Set();

function emit(fact) {
  const line = JSON.stringify(fact);
  if (fd === null || seen.has(line)) return;
  seen.add(line);
  fs.writeSync(fd, line + '\n');
}

export async function initialize(data) {
  roots = data.roots;
  fd = fs.openSync(data.log, 'a');
  emit({ proc: process.pid });
}

export async function resolve(specifier, context, next) {
  const local = /^(\.{1,2}\/|\/|file:|node:|data:)/.test(specifier) || specifier === '.' || specifier === '..';
  if (!local && !isBuiltin(specifier)) emit({ whole: 'bare package import: ' + specifier.slice(0, 80) });
  if (local && !specifier.startsWith('node:') && !specifier.startsWith('data:') && context.parentURL) {
    try {
      const full = fileURLToPath(new URL(specifier, context.parentURL));
      for (const base of roots) {
        if (path.dirname(full).startsWith(base)) {
          const folder = path.relative(base, path.dirname(full)).split(path.sep).join('/');
          emit({ name: path.basename(full), probe: folder });
          break;
        }
      }
    } catch {}
  }
  return next(specifier, context);
}

export async function load(url, context, next) {
  if (url.startsWith('file:')) {
    const full = fileURLToPath(url);
    for (const base of roots) {
      if (full.startsWith(base + path.sep)) {
        emit({ read: path.relative(base, full).split(path.sep).join('/') });
        break;
      }
    }
  }
  return next(url, context);
}
