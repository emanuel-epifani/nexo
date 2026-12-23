import { afterEach, test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { check } from './check-test-parity.mjs';

const created = [];
afterEach(() => {
  while (created.length) fs.rmSync(created.pop(), { recursive: true, force: true });
});

function fixture({ matrix, ts = {}, py = {}, rs = {} }) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'nexo-parity-'));
  created.push(dir);
  fs.writeFileSync(path.join(dir, 'test-matrix.md'), matrix);
  for (const [rel, content] of Object.entries(ts)) {
    const p = path.join(dir, 'sdk/ts/tests/e2e', rel);
    fs.mkdirSync(path.dirname(p), { recursive: true });
    fs.writeFileSync(p, content);
  }
  for (const [rel, content] of Object.entries(py)) {
    const p = path.join(dir, 'sdk/py/tests/e2e', rel);
    fs.mkdirSync(path.dirname(p), { recursive: true });
    fs.writeFileSync(p, content);
  }
  for (const [rel, content] of Object.entries(rs)) {
    const p = path.join(dir, 'tests', rel);
    fs.mkdirSync(path.dirname(p), { recursive: true });
    fs.writeFileSync(p, content);
  }
  return dir;
}

const MATRIX = `## Planned

## SDK E2E

### Store

- \`store_basic_crud\` - Reading back a written value and deleting it must leave no stale key.

## Rust Integration

### Store

- \`rust_store_basic_crud\` - Reading back a written value and deleting it must leave no stale key.
`;

const TS_OK = `// @scenario store_basic_crud
it('crud', async () => {});
`;
const PY_OK = `# @scenario store_basic_crud
async def test_crud(nexo):
    pass
`;
const RS_OK = `// @scenario rust_store_basic_crud
#[tokio::test]
async fn basic_crud() {}
`;
const RS_MAIN = `mod crud;
`;

function rsFixture(extra = {}) {
  return { 'store_tests/main.rs': RS_MAIN, 'store_tests/crud.rs': RS_OK, ...extra };
}
function fullFixture(overrides = {}) {
  return fixture({
    matrix: MATRIX,
    ts: { 'store/crud.test.ts': TS_OK },
    py: { 'store/test_crud.py': PY_OK },
    rs: rsFixture(),
    ...overrides,
  });
}

test('symmetric success: all implementations present and tagged', () => {
  const { ok, diagnostics } = check(fullFixture());
  assert.deepEqual(diagnostics, []);
  assert.equal(ok, true);
});

test('missing SDK counterpart is reported for the absent language only', () => {
  const { ok, diagnostics } = check(fullFixture({ py: {} }));
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('`store_basic_crud` has no Python implementation')));
  assert.ok(!diagnostics.some(d => d.includes('`store_basic_crud` has no TypeScript implementation')));
});

test('duplicate matrix ID is reported', () => {
  const dir = fullFixture();
  const matrix = fs.readFileSync(path.join(dir, 'test-matrix.md'), 'utf8')
    .replace('## Rust Integration', '- `store_basic_crud` - A second row with the same ID.\n\n## Rust Integration');
  fs.writeFileSync(path.join(dir, 'test-matrix.md'), matrix);
  const { ok, diagnostics } = check(dir);
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('duplicate ID `store_basic_crud`')));
});

test('duplicate implementation of the same ID is reported', () => {
  const { ok, diagnostics } = check(fullFixture({
    ts: {
      'store/crud.test.ts': TS_OK,
      'store/ttl.test.ts': `// @scenario store_basic_crud\nit('again', async () => {});\n`,
    },
  }));
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('duplicate TS implementation of `store_basic_crud`')));
});

test('orphan implementation without a matrix row is reported', () => {
  const { ok, diagnostics } = check(fullFixture({
    ts: { 'store/crud.test.ts': TS_OK + `// @scenario store_ghost\nit('ghost', async () => {});\n` },
  }));
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('`store_ghost`') && d.includes('no matrix row')));
});

test('untagged test is reported', () => {
  const { ok, diagnostics } = check(fullFixture({
    ts: { 'store/crud.test.ts': TS_OK + `it('untagged', async () => {});\n` },
  }));
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('untagged test')));
});

test('untagged rust tests in main.rs and common are reported', () => {
  const { ok, diagnostics } = check(fullFixture({
    rs: rsFixture({
      'store_tests/main.rs': RS_MAIN + `#[tokio::test]\nasync fn stray_in_main() {}\n`,
      'common/mod.rs': `#[test]\nfn stray_in_common() {}\n`,
    }),
  }));
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('main.rs') && d.includes('untagged test')));
  assert.ok(diagnostics.some(d => d.includes('common/mod.rs') && d.includes('untagged test')));
});

test('detached tag not directly above a declaration is reported', () => {
  const { ok, diagnostics } = check(fullFixture({
    ts: { 'store/crud.test.ts': `// @scenario store_basic_crud\nconst x = 1;\nit('crud', async () => {});\n` },
  }));
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('detached')));
});

test('malformed matrix row is reported', () => {
  const dir = fullFixture();
  const matrix = fs.readFileSync(path.join(dir, 'test-matrix.md'), 'utf8')
    .replace('`store_basic_crud` - ', '`store_basic_crud` ');
  fs.writeFileSync(path.join(dir, 'test-matrix.md'), matrix);
  const { ok, diagnostics } = check(dir);
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('malformed row')));
});

test('sync rust test fn with arbitrary name is accepted', () => {
  const { ok, diagnostics } = check(fullFixture({
    rs: rsFixture({
      'store_tests/crud.rs': `// @scenario rust_store_basic_crud\n#[test]\nfn whatever_name() {}\n`,
    }),
  }));
  assert.deepEqual(diagnostics, []);
  assert.equal(ok, true);
});

test('rust sibling module missing mod declaration is reported', () => {
  const { ok, diagnostics } = check(fullFixture({
    rs: { 'store_tests/main.rs': `\n`, 'store_tests/crud.rs': RS_OK },
  }));
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('missing `mod crud;`')));
});

test('multiline it( title is still a declaration', () => {
  const { ok, diagnostics } = check(fullFixture({
    ts: { 'store/crud.test.ts': `// @scenario store_basic_crud\nit(\n  'crud',\n  async () => {},\n);\n` },
  }));
  assert.deepEqual(diagnostics, []);
  assert.equal(ok, true);
});

test('Planned rows are backlog: no implementation required, but tagging one fails', () => {
  const matrix = MATRIX.replace('## Planned\n', '## Planned\n\n- `store_future_idea\` - Something not built yet.\n');
  const okCase = check(fixture({
    matrix,
    ts: { 'store/crud.test.ts': TS_OK },
    py: { 'store/test_crud.py': PY_OK },
    rs: rsFixture(),
  }));
  assert.deepEqual(okCase.diagnostics, []);
  assert.equal(okCase.ok, true);
  const badCase = check(fixture({
    matrix,
    ts: { 'store/crud.test.ts': TS_OK + `// @scenario store_future_idea\nit('future', async () => {});\n` },
    py: { 'store/test_crud.py': PY_OK },
    rs: rsFixture(),
  }));
  assert.equal(badCase.ok, false);
  assert.ok(badCase.diagnostics.some(d => d.includes('store_future_idea') && d.includes('move it from Planned to the active section')));
});

test('excluded files (stress_tests, codec_fixtures) are not scanned', () => {
  const { ok, diagnostics } = check(fullFixture({
    rs: rsFixture({
      'stress_tests/store.rs': `#[tokio::test]\nasync fn bench_untagged() {}\n`,
      'codec_fixtures.rs': `#[test]\nfn untagged_fixture() {}\n`,
    }),
  }));
  assert.deepEqual(diagnostics, []);
  assert.equal(ok, true);
});

test('skipped/only/todo/each tests are forbidden', () => {
  const { ok, diagnostics } = check(fullFixture({
    ts: { 'store/crud.test.ts': TS_OK + `it.skip('nope', async () => {});\n` },
  }));
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('skipped/ignored/only')));
});

test('python skip/xfail marks are forbidden; *_test.py files are scanned', () => {
  const { ok, diagnostics } = check(fullFixture({
    py: {
      'store/test_crud.py': PY_OK + `import pytest\n@pytest.mark.skip\ndef test_skipped():\n    pass\n`,
      'store/crud_test.py': `def test_also_scanned():\n    pass\n`,
    },
  }));
  assert.equal(ok, false);
  assert.ok(diagnostics.some(d => d.includes('skipped/ignored/only')));
  assert.ok(diagnostics.some(d => d.includes('crud_test.py') && d.includes('untagged test')));
});

test('CRLF line endings are supported', () => {
  const crlf = (s) => s.replace(/\n/g, '\r\n');
  const { ok, diagnostics } = check(fixture({
    matrix: crlf(MATRIX),
    ts: { 'store/crud.test.ts': crlf(TS_OK) },
    py: { 'store/test_crud.py': crlf(PY_OK) },
    rs: rsFixture({ 'store_tests/crud.rs': crlf(RS_OK) }),
  }));
  assert.deepEqual(diagnostics, []);
  assert.equal(ok, true);
});
