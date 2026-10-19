/**
 * Client-side payload serialization shared across SDKs: user values travel as
 * opaque `bytes` on the wire, prefixed by a one-byte DataType tag so SDKs on
 * both ends can reconstruct numbers, strings, JSON and raw buffers.
 * This is a payload contract between SDKs, not part of the wire format.
 */

export const enum DataType {
  RAW = 0x00,
  STRING = 0x01,
  JSON = 0x02,
  INT = 0x03,
}

export function encodeData(data: unknown): Uint8Array {
  if (data instanceof Uint8Array) {
    const out = new Uint8Array(1 + data.length);
    out[0] = DataType.RAW;
    out.set(data, 1);
    return out;
  }
  if (data instanceof ArrayBuffer) {
    const view = new Uint8Array(data);
    const out = new Uint8Array(1 + view.length);
    out[0] = DataType.RAW;
    out.set(view, 1);
    return out;
  }
  if (typeof data === 'number' && Number.isSafeInteger(data)) {
    const out = new Uint8Array(9);
    out[0] = DataType.INT;
    new DataView(out.buffer).setBigInt64(1, BigInt(data));
    return out;
  }
  if (typeof data === 'string') {
    const encoded = Buffer.from(data, 'utf8');
    const out = new Uint8Array(1 + encoded.length);
    out[0] = DataType.STRING;
    out.set(encoded, 1);
    return out;
  }
  const encoded = Buffer.from(JSON.stringify(data ?? null), 'utf8');
  const out = new Uint8Array(1 + encoded.length);
  out[0] = DataType.JSON;
  out.set(encoded, 1);
  return out;
}

export function decodeData(buf: Uint8Array): any {
  if (buf.length === 0) return Buffer.alloc(0);
  const type = buf[0];
  const payload = buf.subarray(1);
  switch (type) {
    case DataType.INT:
      return Number(new DataView(payload.buffer, payload.byteOffset, payload.byteLength).getBigInt64(0));
    case DataType.JSON:
      return payload.length === 0 ? null : JSON.parse(Buffer.from(payload).toString('utf8'));
    case DataType.STRING:
      return Buffer.from(payload).toString('utf8');
    case DataType.RAW:
    default:
      return Buffer.from(payload);
  }
}
