#!/usr/bin/env node
/**
 * Test parity checker: verifies that test-matrix.md, the SDK E2E suites and the
 * Rust integration suites stay in sync.
 *
 * - every active matrix row (## SDK E2E / ## Rust Integration) has exactly one
 *   implementation per required language, tagged with `// @scenario <id>` /
 *   `# @scenario <id>` directly above the test declaration
 * - every tagged implementation references an existing matrix ID in the right section
 * - no duplicate IDs, no untagged tests, no skipped/only/ignored tests
 * - Planned rows are validated for syntax/uniqueness only and never gate
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));

const ROW = /^- `([a-z][a-z0-9_]*)` - (\S.*)$/;

function parseMatrix(matrixPath) {
  const lines = fs.readFileSync(matrixPath, 'utf8').split(/\r?\n/);
  const sections = { planned: new Map(), sdk: new Map(), rust: new Map() };
  const errors = [];
  let current = null;
  lines.forEach((line, idx) => {
    const ln = idx + 1;
    if (/^##\s+Planned\s*$/.test(line)) { current = 'planned'; return; }
    if (/^##\s+SDK E2E\s*$/.test(line)) { current = 'sdk'; return; }
    if (/^##\s+Rust Integration\s*$/.test(line)) { current = 'rust'; return; }
    if (/^##\s/.test(line)) { current = null; return; }
    if (/^###\s/.test(line)) return;
    if (!line.trim()) return;
    if (line.trimStart().startsWith('- ')) {
      if (current === null) {
        errors.push(`${matrixPath}:${ln}: row outside of a known section: ${line.trim()}`);
        return;
      }
      const m = line.match(ROW);
      if (!m || line !== line.trimStart()) {
        errors.push(`${matrixPath}:${ln}: malformed row (expected \`- \`id\` - description\` at column 0): ${line.trim()}`);
        return;
      }
      const [, id, desc] = m;
      const map = sections[current];
      const other = Object.entries(sections).find(([name, sm]) => name !== current && sm.has(id));
      if (map.has(id)) {
        errors.push(`${matrixPath}:${ln}: duplicate ID \`${id}\` (first defined at line ${map.get(id).line})`);
      } else if (other) {
        errors.push(`${matrixPath}:${ln}: duplicate ID \`${id}\` across sections (first defined at line ${other[1].get(id).line})`);
      } else {
        map.set(id, { line: ln, desc });
      }
      if (current !== 'planned') {
        if (current === 'sdk' && id.startsWith('rust_')) {
          errors.push(`${matrixPath}:${ln}: rust_ ID \`${id}\` in the SDK E2E section`);
        }
        if (current === 'rust' && !id.startsWith('rust_')) {
          errors.push(`${matrixPath}:${ln}: non-rust ID \`${id}\` in the Rust Integration section`);
        }
      }
    }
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

const DECL_RE = {
  rs: /^\s*#\[(?:tokio::)?test\b/,
  ts: /^\s*(?:it|test)\s*\(/,
  py: /^\s*(?:async\s+)?def\s+test_\w+\s*\(/,
};
const TAG_COMMENT = { rs: '//', ts: '//', py: '#' };
const FN_RE = /^\s*(?:pub(?:\(\w+\))?\s+)?(?:async\s+)?fn\s+\w+/;

function isRustTest(lines, idx) {
  // attribute may span multiple lines; a test fn must follow it
  let depth = 0;
  let open = false;
  for (let i = idx; i < Math.min(idx + 12, lines.length); i++) {
    const line = lines[i];
    for (const ch of line) {
      if (ch === '[' || ch === '(') depth++;
      if (ch === ']' || ch === ')') depth--;
    }
    if (depth <= 0) { open = true; }
    if (open && depth <= 0) {
      // attribute closed on this line — remainder or following lines must hold the fn
      const rest = line.slice(line.lastIndexOf(']') + 1);
      if (FN_RE.test(rest)) return true;
      for (let j = i + 1; j < Math.min(i + 4, lines.length); j++) {
        if (!lines[j].trim()) continue;
        return FN_RE.test(lines[j]);
      }
      return false;
    }
  }
  return false;
}

function scanFile(file, lang) {
  const lines = fs.readFileSync(file, 'utf8').split(/\r?\n/);
  const prefix = TAG_COMMENT[lang];
  const strictTag = new RegExp(`^\\s*${prefix === '//' ? '\\/\\/' : '#'} @scenario ([a-z][a-z0-9_]*)\\s*$`);
  const results = { tagged: [], errors: [] };
  const declRe = DECL_RE[lang];
  const isDecl = (i) => {
    if (!declRe.test(lines[i])) return false;
    if (lang === 'rs' && !isRustTest(lines, i)) {
      results.errors.push(`${file}:${i + 1}: unsupported test declaration: attribute does not resolve to a test fn`);
      return false;
    }
    return true;
  };
  const forbiddenRe = {
    rs: /^\s*#\[ignore\b/,
    ts: /^\s*(?:it|test|describe)\.(?:skip|only|todo|each|concurrent|fails)\b/,
    py: /pytest\.mark\.(?:skip\w*|xfail)\b/,
  }[lang];

  lines.forEach((line, idx) => {
    const ln = idx + 1;
    if (forbiddenRe.test(line)) {
      results.errors.push(`${file}:${ln}: skipped/ignored/only tests are not allowed: ${line.trim()}`);
    }
    if (line.includes('@scenario')) {
      const m = line.match(strictTag);
      if (!m) {
        results.errors.push(`${file}:${ln}: malformed @scenario tag (expected \`${prefix} @scenario <id>\` on its own line): ${line.trim()}`);
        return;
      }
      if (idx + 1 >= lines.length || !isDecl(idx + 1)) {
        results.errors.push(`${file}:${ln}: detached tag \`${m[1]}\`: not directly above a test declaration`);
        return;
      }
      results.tagged.push({ id: m[1], line: ln, file });
      return;
    }
    if (isDecl(idx)) {
      const prev = idx > 0 ? lines[idx - 1] : '';
      if (!strictTag.test(prev)) {
        results.errors.push(`${file}:${ln}: untagged test: ${line.trim()}`);
      }
    }
  });
  return results;
}

export function check(rootDir) {
  const diagnostics = [];
  const matrixPath = path.join(rootDir, 'test-matrix.md');
  if (!fs.existsSync(matrixPath)) {
    return { ok: false, diagnostics: [`${matrixPath}: not found`], counts: null };
  }
  const { sections, errors } = parseMatrix(matrixPath);
  diagnostics.push(...errors);

  const impl = { sdkTs: new Map(), sdkPy: new Map(), rust: new Map() };
  const addImpl = (map, entry, langLabel) => {
    if (map.has(entry.id)) {
      const first = map.get(entry.id);
      diagnostics.push(`${entry.file}:${entry.line}: duplicate ${langLabel} implementation of \`${entry.id}\` (first at ${first.file}:${first.line})`);
    } else {
      map.set(entry.id, entry);
    }
  };

  const tsFiles = walk(path.join(rootDir, 'sdk/ts/tests/e2e'), f => f.endsWith('.test.ts'));
  const pyFiles = walk(path.join(rootDir, 'sdk/py/tests/e2e'), f => /(?:^test_.*|.*_test)\.py$/.test(path.basename(f)));
  const testsRoot = path.join(rootDir, 'tests');
  const rustFiles = walk(testsRoot, f => f.endsWith('.rs'))
    .filter(f => {
      const rel = path.relative(testsRoot, f).split(path.sep).join('/');
      return rel !== 'codec_fixtures.rs' && !rel.startsWith('stress_tests/');
    });

  for (const [files, lang, label, map] of [
    [tsFiles, 'ts', 'TS', impl.sdkTs],
    [pyFiles, 'py', 'Python', impl.sdkPy],
    [rustFiles, 'rs', 'Rust', impl.rust],
  ]) {
    for (const f of files) {
      const r = scanFile(f, lang);
      diagnostics.push(...r.errors);
      r.tagged.forEach(t => addImpl(map, t, label));
    }
  }

  // every sibling rust module with tests must be declared in its main.rs
  for (const f of rustFiles) {
    const rel = path.relative(testsRoot, f).split(path.sep).join('/');
    const parts = rel.split('/');
    if (parts.length !== 2 || parts[1] === 'main.rs' || parts[0] === 'common') continue;
    if (!/^#\[(?:tokio::)?test\b/m.test(fs.readFileSync(f, 'utf8'))) continue;
    const mainRs = path.join(testsRoot, parts[0], 'main.rs');
    const modName = parts[1].replace(/\.rs$/, '');
    if (!fs.existsSync(mainRs)) {
      diagnostics.push(`${f}: no main.rs in ${parts[0]} declaring \`mod ${modName};\``);
      continue;
    }
    const mainSrc = fs.readFileSync(mainRs, 'utf8');
    if (!new RegExp(`^\\s*mod ${modName};`, 'm').test(mainSrc)) {
      diagnostics.push(`${mainRs}: missing \`mod ${modName};\` declaration — tests in ${modName}.rs would not compile/run`);
    }
  }

  // cross-checks; Planned rows never gate
  for (const [id] of sections.sdk) {
    if (!impl.sdkTs.has(id)) diagnostics.push(`matrix: SDK E2E ID \`${id}\` has no TypeScript implementation`);
    if (!impl.sdkPy.has(id)) diagnostics.push(`matrix: SDK E2E ID \`${id}\` has no Python implementation`);
  }
  for (const [id] of sections.rust) {
    if (!impl.rust.has(id)) diagnostics.push(`matrix: Rust ID \`${id}\` has no Rust implementation`);
  }
  const checkOrphans = (map, section, label) => {
    for (const [id, entry] of map) {
      if (!section.has(id)) {
        diagnostics.push(`${entry.file}:${entry.line}: ${label} implementation tagged \`${id}\` has no matrix row in the active section${sections.planned.has(id) ? '; move it from Planned to the active section' : ''}`);
      }
    }
  };
  checkOrphans(impl.sdkTs, sections.sdk, 'TS');
  checkOrphans(impl.sdkPy, sections.sdk, 'Python');
  checkOrphans(impl.rust, sections.rust, 'Rust');
  for (const [id] of sections.rust) {
    if (impl.sdkTs.has(id) || impl.sdkPy.has(id)) {
      diagnostics.push(`matrix: Rust ID \`${id}\` is implemented by an SDK test — IDs must not be shared across sections`);
    }
  }

  const counts = {
    planned: sections.planned.size,
    sdk: sections.sdk.size,
    rust: sections.rust.size,
    tsImpls: impl.sdkTs.size,
    pyImpls: impl.sdkPy.size,
    rustImpls: impl.rust.size,
  };
  return { ok: diagnostics.length === 0, diagnostics, counts };
}

const isMain = process.argv[1] && fileURLToPath(import.meta.url) === path.resolve(process.argv[1]);
if (isMain) {
  const { ok, diagnostics, counts } = check(root);
  if (diagnostics.length) {
    console.error('test parity check failed:\n');
    diagnostics.forEach(d => console.error(`  ✗ ${d}`));
  }
  if (counts) {
    console.log(`\nscenarios: ${counts.sdk} SDK E2E, ${counts.rust} Rust, ${counts.planned} planned`);
    console.log(`implementations: ${counts.tsImpls} TS, ${counts.pyImpls} Python, ${counts.rustImpls} Rust`);
  }
  if (!ok) process.exitCode = 1;
  else console.log('\ntest parity check passed');
}
