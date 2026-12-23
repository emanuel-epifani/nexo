/**
 * Codec conformance: every message type must decode the canonical wire bytes
 * from sdk/codec-fixtures.json into the expected values and re-encode to the
 * exact same bytes. Catches wire-layout drift that --check cannot see.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync } from 'fs';
import { decodeValue, encodeValue } from '../../../src/wire/wire_codec';

const fixtures = JSON.parse(
    readFileSync(new URL('../../../../codec-fixtures.json', import.meta.url), 'utf8'),
) as { name: string; type: string; json: Record<string, unknown>; wire: string }[];

/** Reduce a decoded value to the fixture JSON shape: spec field names
 * (snake_case), ints as decimal strings, bytes as hex. */
function normalize(v: unknown): unknown {
    if (v === null || v === undefined) return null;
    if (typeof v === 'bigint' || typeof v === 'number') return String(v);
    if (typeof v === 'boolean' || typeof v === 'string') return v;
    if (v instanceof Uint8Array || Buffer.isBuffer(v)) return Buffer.from(v).toString('hex');
    if (Array.isArray(v)) return v.map(normalize);
    if (typeof v === 'object') {
        return Object.fromEntries(
            Object.entries(v).map(([k, x]) => [
                k.replace(/[A-Z]/g, c => '_' + c.toLowerCase()),
                normalize(x),
            ]),
        );
    }
    return v;
}

describe('codec fixtures', () => {
    for (const f of fixtures) {
        it(f.name, () => {
            const bytes = Buffer.from(f.wire, 'hex');
            const decoded = decodeValue(f.type, bytes);
            expect(normalize(decoded)).toEqual(f.json);
            expect(encodeValue(f.type, decoded)).toEqual(bytes);
        });
    }
});
