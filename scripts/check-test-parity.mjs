#!/usr/bin/env node
/**
 * Test parity checker — deliberately trivial, do not grow it.
 *
 * Convention: a test's name IS its scenario ID in test-matrix.md.
 *   TS:   it('<id>', ...)            in .test.ts files under sdk/ts/tests/e2e
 *   PY:   def test_<id>(...)         in test_*.py files under sdk/py/tests/e2e
 *   Rust: async fn <id>()            in tests/** (after #[test] / #[tokio::test])
 * Matrix sections are layers: SDK E2E rows need one TS + one Python test,
 * Rust Integration rows need one Rust test. IDs repeat across sections freely.
 * Anything a runner would execute that is not a matrix ID is an error.
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const ROW = /^- `([a-z][a-z0-9_]*)` - \S/;

function parseMatrix(file) {
  const sections = { sdk: new Map(), rust: new Map() };
  const errors = [];
  let current = null;
  fs.readFileSync(file, 'utf8').split(/\r?\n/).forEach((line, idx) => {
    if (/^##\s+SDK E2E\s*$/.test(line)) { current = 'sdk'; return; }
    if (/^##\s+Rust Integration\s*$/.test(line)) { current = 'rust'; return; }
    if (/^##\s/.test(line)) { current = null; return; }
    if (!current || !line.trimStart().startsWith('- ')) return;
    const m = line.match(ROW);
    if (!m) {
      errors.push(`${file}:${idx + 1}: malformed row: ${line.trim()}`);
      return;
    }
    const map = sections[current];
    if (map.has(m[1])) errors.push(`${file}:${idx + 1}: duplicate row \`${m[1]}\` in section`);
    else map.set(m[1], true);
  });
  return { sections, errors };
}

function walk(dir, filter, out = []) {
  if (!fs.existsSync(dir)) return out;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) walk(full, filter, out);
    else if (filter(full)) out.push(full);
  }
  return out;
}

// every scan returns [{ id, file, line }]
function scanTs() {
  const re = /^\s*(?:it|test)\s*\(\s*(['"])(.*?)\1/;
  return walk(path.join(root, 'sdk/ts/tests/e2e'), f => f.endsWith('.test.ts'))
    .flatMap(file => fs.readFileSync(file, 'utf8').split(/\r?\n/)
      .map((line, i) => ({ m: line.match(re), file, line: i + 1 }))
      .filter(x => x.m)
      .map(x => ({ id: x.m[2], file: x.file, line: x.line })));
}

function scanPy() {
  const re = /^\s*(?:async\s+)?def\s+test_([a-z0-9_]+)\s*\(/;
  return walk(path.join(root, 'sdk/py/tests/e2e'), f => /^test_.*\.py$/.test(path.basename(f)))
    .flatMap(file => fs.readFileSync(file, 'utf8').split(/\r?\n/)
      .map((line, i) => ({ m: line.match(re), file, line: i + 1 }))
      .filter(x => x.m)
      .map(x => ({ id: x.m[1], file: x.file, line: x.line })));
}

// line scan: a test attribute raises a flag, the next fn is a test.
// attribute contents are irrelevant — only the fn name matters.
function scanRust() {
  return walk(path.join(root, 'tests'), f => f.endsWith('.rs'))
    .filter(f => !f.includes('stress_tests') && !f.endsWith('codec_fixtures.rs'))
    .flatMap(file => {
      const found = [];
      let pending = false;
      fs.readFileSync(file, 'utf8').split(/\r?\n/).forEach((line, i) => {
        if (/^\s*#\[(?:tokio::)?test\b/.test(line)) { pending = true; return; }
        const m = line.match(/^\s*(?:pub(?:\(\w+\))?\s+)?(?:async\s+)?fn\s+([a-z0-9_]+)/);
        if (m && pending) { found.push({ id: m[1], file, line: i + 1 }); pending = false; }
      });
      return found;
    });
}

function diff(label, impls, required, diagnostics) {
  const seen = new Map();
  for (const impl of impls) {
    if (seen.has(impl.id)) {
      diagnostics.push(`${impl.file}:${impl.line}: duplicate ${label} implementation of \`${impl.id}\``);
    } else {
      seen.set(impl.id, impl);
      if (!required.has(impl.id)) {
        diagnostics.push(`${impl.file}:${impl.line}: ${label} test \`${impl.id}\` is not a matrix scenario`);
      }
    }
  }
  const missing = [...required.keys()].filter(id => !seen.has(id));
  missing.forEach(id => diagnostics.push(`matrix: ${label} missing implementation of \`${id}\``));
  return { total: required.size, done: required.size - missing.length, missing };
}

function checkRustModDeclarations(diagnostics) {
  const testsRoot = path.join(root, 'tests');
  for (const dir of fs.readdirSync(testsRoot, { withFileTypes: true })) {
    if (!dir.isDirectory() || dir.name === 'stress_tests' || dir.name === 'common') continue;
    const mainRs = path.join(testsRoot, dir.name, 'main.rs');
    if (!fs.existsSync(mainRs)) continue;
    const mainSrc = fs.readFileSync(mainRs, 'utf8');
    for (const f of fs.readdirSync(path.join(testsRoot, dir.name))) {
      if (!f.endsWith('.rs') || f === 'main.rs') continue;
      const mod = `mod ${f.replace(/\.rs$/, '')};`;
      if (!mainSrc.includes(mod)) {
        diagnostics.push(`${mainRs}: missing \`${mod}\` — tests in ${f} would not compile or run`);
      }
    }
  }
}

export function check() {
  const matrixPath = path.join(root, 'test-matrix.md');
  const { sections, errors } = parseMatrix(matrixPath);
  const diagnostics = [...errors];
  const report = [
    ['TYPESCRIPT', diff('TS', scanTs(), sections.sdk, diagnostics)],
    ['PYTHON', diff('Python', scanPy(), sections.sdk, diagnostics)],
    ['RUST', diff('Rust', scanRust(), sections.rust, diagnostics)],
  ];
  checkRustModDeclarations(diagnostics);
  return { ok: diagnostics.length === 0, diagnostics, report };
}

const isMain = process.argv[1] && fileURLToPath(import.meta.url) === path.resolve(process.argv[1]);
if (isMain) {
  const { ok, diagnostics, report } = check();
  if (diagnostics.length) {
    console.error('test parity check failed:\n');
    diagnostics.forEach(d => console.error(`  ✗ ${d}`));
    console.error('');
  }
  for (const [label, r] of report) {
    console.log(`${label.padEnd(11)}${r.done}/${r.total}`);
  }
  console.log(ok ? '\ntest parity check passed' : '');
  if (!ok) process.exitCode = 1;
}
