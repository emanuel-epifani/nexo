#!/usr/bin/env node
/**
 * gen-wire — generates positional wire codecs for all languages from
 * protocol.json (the single source of truth: enums, message types, ops).
 *
 *   node scripts/gen-wire.mjs           # regenerate all outputs
 *   node scripts/gen-wire.mjs --check   # verify outputs are in sync (CI)
 *
 * Wire layout (big-endian, positional — fields in spec order):
 *   string / bytes : u32 length prefix + raw bytes (UTF-8 for str)
 *   u8/u16/u32/u64/i32/i64 : fixed width big-endian
 *   bool           : u8 (0/1)
 *   enum           : u8 discriminant
 *   T?             : u8 presence flag, then T when set
 *   T[]            : u32 count, then items
 *   message        : fields inline
 *
 * Frame meta byte: REQUEST → op id; RESPONSE → 0 ok / 1 error
 * (error body = ErrorDetail).
 *
 * NEVER edit the generated files — change protocol.json and re-run.
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const SPEC = JSON.parse(fs.readFileSync(path.join(ROOT, "protocol.json"), "utf8"));

const OUTPUTS = [
  ["src/wire/wire_codec.rs", genRust],
  ["sdk/ts/src/wire/wire_codec.ts", genTs],
  ["sdk/py/nexo/wire/wire_codec.py", genPy],
  ["sdk/codec-fixtures.json", genFixtures],
];

// ---------- spec helpers ----------------------------------------------------

const ENUMS = SPEC.enums;
const TYPES = SPEC.types;
const OPS = SPEC.ops;

const PRIMS = new Set(["string", "bytes", "bool", "u8", "u16", "u32", "u64", "i32", "i64"]);

function parseField(typeStr) {
  // "T" | "T?" | "T[]"
  if (typeStr.endsWith("[]")) return { kind: "repeated", inner: typeStr.slice(0, -2) };
  if (typeStr.endsWith("?")) return { kind: "optional", inner: typeStr.slice(0, -1) };
  return { kind: "plain", inner: typeStr };
}
const isEnum = t => t in ENUMS;
const isMsg = t => t in TYPES;
const isPrim = t => PRIMS.has(t);

const CONSTANTS = SPEC.constants ?? {};
// Fixed wire width per field type (FrameHeader fields must all be fixed-size).
const wireWidth = t => {
  if (isEnum(t)) return 1;
  const w = { u8: 1, bool: 1, u16: 2, u32: 4, i32: 4, u64: 8, i64: 8 }[t];
  if (w === undefined) throw new Error(`non-fixed field type in FrameHeader: ${t}`);
  return w;
};
const FRAME_HEADER_WIRE_SIZE = Object.values(TYPES.FrameHeader).map(wireWidth).reduce((a, b) => a + b, 0);

const snake = s => s.replace(/[A-Z]/g, c => "_" + c.toLowerCase()).replace(/^_/, "");
const camel = s => s.replace(/_([a-z])/g, (_, c) => c.toUpperCase());
const pascal = s => s.replace(/(^|_)([a-z])/g, (_, __, c) => c.toUpperCase());
const screaming = s => snake(s).toUpperCase();

// ---------- embedded wire primitives ----------------------------------------
// The Writer/Cursor runtime for each language, emitted verbatim at the top of
// that language's wire_codec file. Escaped for template literals.

const WIRE_RS = `//! Positional wire codec primitives: the single place defining the binary
//! layout of every payload field, in both directions.
//!
//! Conventions (writer and cursor MUST stay in sync):
//!   - integers: big-endian (u8 / u16 / u32 / u64 / i64)
//!   - bool: 1 byte (0 / 1)
//!   - string / bytes: u32 BE length prefix + raw bytes (UTF-8 for str)
//!   - optional T: u8 presence flag, then T when set
//!   - repeated T: u32 BE count, then items
//!   - enum: u8 discriminant
//!
//! \`PayloadWriter\` serializes, \`PayloadCursor\` parses. The generated
//! \`wire_codec\` module builds message codecs on top of these.

use bytes::{Buf, BufMut, Bytes, BytesMut};

#[derive(Debug)]
pub enum ParseError {
    Invalid(String),
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for ParseError {}

fn short(what: &str) -> ParseError {
    ParseError::Invalid(format!("Payload too short for {what}"))
}

// ==========================================
// WRITE SIDE
// ==========================================

#[derive(Default)]
pub struct PayloadWriter {
    buf: BytesMut,
}

impl PayloadWriter {
    pub fn new() -> Self {
        Self {
            buf: BytesMut::new(),
        }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(cap),
        }
    }

    pub fn put_u8(&mut self, v: u8) -> &mut Self {
        self.buf.put_u8(v);
        self
    }

    pub fn put_bool(&mut self, v: bool) -> &mut Self {
        self.buf.put_u8(v as u8);
        self
    }

    pub fn put_u32(&mut self, v: u32) -> &mut Self {
        self.buf.put_u32(v);
        self
    }

    pub fn put_u64(&mut self, v: u64) -> &mut Self {
        self.buf.put_u64(v);
        self
    }

    pub fn put_i64(&mut self, v: i64) -> &mut Self {
        self.buf.put_i64(v);
        self
    }

    /// Length-prefixed (u32 BE) byte block.
    pub fn put_bytes(&mut self, bytes: &[u8]) -> &mut Self {
        self.buf.put_u32(bytes.len() as u32);
        self.buf.put_slice(bytes);
        self
    }

    /// Length-prefixed (u32 BE) UTF-8 string.
    pub fn put_str(&mut self, s: &str) -> &mut Self {
        self.put_bytes(s.as_bytes())
    }

    pub fn into_bytes(self) -> Bytes {
        self.buf.freeze()
    }
}

// ==========================================
// READ SIDE
// ==========================================

pub struct PayloadCursor {
    data: Bytes,
}

impl PayloadCursor {
    pub fn new(data: Bytes) -> Self {
        Self { data }
    }

    pub fn has_remaining(&self, len: usize) -> bool {
        self.data.remaining() >= len
    }

    pub fn len(&self) -> usize {
        self.data.remaining()
    }

    pub fn read_u8(&mut self) -> Result<u8, ParseError> {
        if !self.has_remaining(1) {
            return Err(short("u8"));
        }
        Ok(self.data.get_u8())
    }

    pub fn read_bool(&mut self) -> Result<bool, ParseError> {
        Ok(self.read_u8()? != 0)
    }

    pub fn read_u32(&mut self) -> Result<u32, ParseError> {
        if !self.has_remaining(4) {
            return Err(short("u32"));
        }
        Ok(self.data.get_u32())
    }

    pub fn read_u64(&mut self) -> Result<u64, ParseError> {
        if !self.has_remaining(8) {
            return Err(short("u64"));
        }
        Ok(self.data.get_u64())
    }

    pub fn read_i64(&mut self) -> Result<i64, ParseError> {
        if !self.has_remaining(8) {
            return Err(short("i64"));
        }
        Ok(self.data.get_i64())
    }

    pub fn read_bytes(&mut self, len: usize) -> Result<Bytes, ParseError> {
        if !self.has_remaining(len) {
            return Err(ParseError::Invalid(format!(
                "Payload too short: expected {len} bytes"
            )));
        }
        Ok(self.data.copy_to_bytes(len))
    }

    /// Length-prefixed (u32 BE) byte block.
    pub fn read_block(&mut self) -> Result<Bytes, ParseError> {
        let len = self.read_u32()? as usize;
        self.read_bytes(len)
    }

    /// Length-prefixed (u32 BE) UTF-8 string.
    pub fn read_string(&mut self) -> Result<String, ParseError> {
        let chunk = self.read_block()?;
        let s = std::str::from_utf8(&chunk)
            .map_err(|e| ParseError::Invalid(format!("Invalid UTF-8 in string: {e}")))?;
        Ok(s.to_string())
    }

    pub fn read_remaining(&mut self) -> Bytes {
        let len = self.data.remaining();
        self.data.copy_to_bytes(len)
    }
}
`;

const WIRE_TS = `import { ProtocolError } from '../errors';

/**
 * Positional wire codec primitives — the single place defining the binary
 * layout of every payload field:
 *   string / bytes : u32 length prefix + raw bytes (UTF-8 for str)
 *   u8/u16/u32/u64/i32/i64 : fixed width big-endian
 *   bool           : u8 (0/1)
 *   enum           : u8 discriminant
 *   T?             : u8 presence flag, then T when set
 *   T[]            : u32 count, then items
 * @internal
 */
export class Cursor {
  constructor(public buf: Buffer, public offset = 0) {}

  private need(len: number): void {
    if (this.offset + len > this.buf.length) {
      throw new ProtocolError(\`Payload too short: need \${len} bytes at offset \${this.offset}\`);
    }
  }

  u8(): number { this.need(1); return this.buf.readUInt8(this.offset++); }
  u16(): number { this.need(2); const v = this.buf.readUInt16BE(this.offset); this.offset += 2; return v; }
  u32(): number { this.need(4); const v = this.buf.readUInt32BE(this.offset); this.offset += 4; return v; }
  u64(): bigint { this.need(8); const v = this.buf.readBigUInt64BE(this.offset); this.offset += 8; return v; }
  i32(): number { this.need(4); const v = this.buf.readInt32BE(this.offset); this.offset += 4; return v; }
  i64(): bigint { this.need(8); const v = this.buf.readBigInt64BE(this.offset); this.offset += 8; return v; }

  bytes(len: number): Uint8Array {
    this.need(len);
    const v = this.buf.subarray(this.offset, this.offset + len);
    this.offset += len;
    return v;
  }

  /** Length-prefixed (u32 BE) byte block. */
  block(): Uint8Array {
    return this.bytes(this.u32());
  }

  /** Length-prefixed (u32 BE) UTF-8 string. */
  str(): string {
    const len = this.u32();
    this.need(len);
    const s = this.buf.toString('utf8', this.offset, this.offset + len);
    this.offset += len;
    return s;
  }

  remaining(): Uint8Array {
    const v = this.buf.subarray(this.offset);
    this.offset = this.buf.length;
    return v;
  }
}

/**
 * Growable single-pass writer; \`finish()\` returns the assembled payload.
 * @internal
 */
export class Writer {
  private buf: Buffer;
  private offset = 0;

  constructor(initialSize = 256) {
    this.buf = Buffer.allocUnsafe(initialSize);
  }

  private ensure(extra: number): void {
    const need = this.offset + extra;
    if (need <= this.buf.length) return;
    let next = this.buf.length * 2;
    while (next < need) next *= 2;
    const grown = Buffer.allocUnsafe(next);
    this.buf.copy(grown, 0, 0, this.offset);
    this.buf = grown;
  }

  u8(v: number): this {
    this.ensure(1);
    this.buf.writeUInt8(v, this.offset);
    this.offset += 1;
    return this;
  }

  u16(v: number): this {
    this.ensure(2);
    this.buf.writeUInt16BE(v, this.offset);
    this.offset += 2;
    return this;
  }

  u32(v: number): this {
    this.ensure(4);
    this.buf.writeUInt32BE(v, this.offset);
    this.offset += 4;
    return this;
  }

  u64(v: bigint | number): this {
    this.ensure(8);
    this.buf.writeBigUInt64BE(BigInt(v), this.offset);
    this.offset += 8;
    return this;
  }

  i32(v: number): this {
    this.ensure(4);
    this.buf.writeInt32BE(v, this.offset);
    this.offset += 4;
    return this;
  }

  i64(v: bigint | number): this {
    this.ensure(8);
    this.buf.writeBigInt64BE(BigInt(v), this.offset);
    this.offset += 8;
    return this;
  }

  raw(v: Uint8Array): this {
    this.ensure(v.length);
    this.buf.set(v, this.offset);
    this.offset += v.length;
    return this;
  }

  /** Length-prefixed (u32 BE) byte block. */
  block(v: Uint8Array): this {
    return this.u32(v.length).raw(v);
  }

  /** Length-prefixed (u32 BE) UTF-8 string. */
  str(s: string): this {
    const bytes = Buffer.from(s, 'utf8');
    return this.block(bytes);
  }

  finish(): Buffer {
    return this.buf.subarray(0, this.offset);
  }
}
`;

const WIRE_PY = `class Cursor:
    __slots__ = ("buf", "offset")

    def __init__(self, buf: bytes, offset: int = 0) -> None:
        self.buf = buf
        self.offset = offset

    def _need(self, length: int) -> None:
        if self.offset + length > len(self.buf):
            raise ProtocolError(
                f"Payload too short: need {length} bytes at offset {self.offset}"
            )

    def read_u8(self) -> int:
        self._need(1)
        v = self.buf[self.offset]
        self.offset += 1
        return v

    def read_bool(self) -> bool:
        return self.read_u8() != 0

    def read_u16(self) -> int:
        self._need(2)
        v = struct.unpack_from(">H", self.buf, self.offset)[0]
        self.offset += 2
        return v

    def read_u32(self) -> int:
        self._need(4)
        v = struct.unpack_from(">I", self.buf, self.offset)[0]
        self.offset += 4
        return v

    def read_u64(self) -> int:
        self._need(8)
        v = struct.unpack_from(">Q", self.buf, self.offset)[0]
        self.offset += 8
        return v

    def read_i32(self) -> int:
        self._need(4)
        v = struct.unpack_from(">i", self.buf, self.offset)[0]
        self.offset += 4
        return v

    def read_i64(self) -> int:
        self._need(8)
        v = struct.unpack_from(">q", self.buf, self.offset)[0]
        self.offset += 8
        return v

    def read_bytes(self, length: int) -> bytes:
        self._need(length)
        v = self.buf[self.offset : self.offset + length]
        self.offset += length
        return v

    def read_block(self) -> bytes:
        """Length-prefixed (u32 BE) byte block."""
        return self.read_bytes(self.read_u32())

    def read_string(self) -> str:
        """Length-prefixed (u32 BE) UTF-8 string."""
        length = self.read_u32()
        self._need(length)
        s = self.buf[self.offset : self.offset + length].decode("utf-8")
        self.offset += length
        return s

    def read_remaining(self) -> bytes:
        v = self.buf[self.offset :]
        self.offset = len(self.buf)
        return v


class Writer:
    __slots__ = ("buf",)

    def __init__(self) -> None:
        self.buf = bytearray()

    def put_u8(self, v: int) -> "Writer":
        self.buf.append(v & 0xFF)
        return self

    def put_bool(self, v: bool) -> "Writer":
        return self.put_u8(1 if v else 0)

    def put_u16(self, v: int) -> "Writer":
        self.buf += struct.pack(">H", v)
        return self

    def put_u32(self, v: int) -> "Writer":
        self.buf += struct.pack(">I", v)
        return self

    def put_u64(self, v: int) -> "Writer":
        self.buf += struct.pack(">Q", v)
        return self

    def put_i32(self, v: int) -> "Writer":
        self.buf += struct.pack(">i", v)
        return self

    def put_i64(self, v: int) -> "Writer":
        self.buf += struct.pack(">q", v)
        return self

    def put_raw(self, v: bytes) -> "Writer":
        self.buf += v
        return self

    def put_bytes(self, v: bytes) -> "Writer":
        """Length-prefixed (u32 BE) byte block."""
        return self.put_u32(len(v)).put_raw(v)

    def put_string(self, s: str) -> "Writer":
        """Length-prefixed (u32 BE) UTF-8 string."""
        return self.put_bytes(s.encode("utf-8"))

    def finish(self) -> bytes:
        return bytes(self.buf)
`;

// ---------- Rust ------------------------------------------------------------

const RS_TYPE = {
  string: "String", bytes: "Bytes", bool: "bool",
  u8: "u8", u16: "u16", u32: "u32", u64: "u64", i32: "i32", i64: "i64",
};

function rsFieldType(typeStr) {
  const f = parseField(typeStr);
  const inner = isPrim(f.inner) ? RS_TYPE[f.inner] : f.inner;
  if (f.kind === "optional") return `Option<${inner}>`;
  if (f.kind === "repeated") return `Vec<${inner}>`;
  return inner;
}

function rsWrite(t, v, deref = false) {
  const d = deref ? "*" : "";
  if (t === "string") return `w.put_str(&${v});`;
  if (t === "bytes") return `w.put_bytes(&${v});`;
  if (t === "bool") return `w.put_bool(${d}${v});`;
  if (isPrim(t)) return `w.put_${t}(${d}${v});`;
  if (isEnum(t)) return `w.put_u8(${d}${v} as u8);`;
  return `encode_${snake(t)}(w, &${v});`;
}

function rsRead(t) {
  if (t === "string") return "c.read_string()?";
  if (t === "bytes") return "c.read_block()?";
  if (t === "bool") return "c.read_bool()?";
  if (isPrim(t)) return `c.read_${t}()?`;
  if (isEnum(t)) return `${t}::from_u8(c.read_u8()?)?`;
  return `decode_${snake(t)}(c)?`;
}

function rsCodec(name, fields) {
  const fn = snake(name);
  const enc = [`pub fn encode_${fn}(w: &mut PayloadWriter, v: &${name}) {`];
  const dec = [`pub fn decode_${fn}(c: &mut PayloadCursor) -> Result<${name}, ParseError> {`];
  if (Object.keys(fields).length === 0) {
    enc.push("    let _ = (w, v);");
    dec.push(`    let _ = c;\n    Ok(${name} {})`);
  } else {
    const init = [];
    for (const [fname, ftype] of Object.entries(fields)) {
      const f = parseField(ftype);
      const v = `v.${fname}`;
      if (f.kind === "optional") {
        enc.push(`    if let Some(x) = &${v} {\n        w.put_u8(1);\n        ${indent(rsWrite(f.inner, "x", true), 8)}\n    } else {\n        w.put_u8(0);\n    }`);
        init.push(`${fname}: if c.read_u8()? != 0 { Some(${rsRead(f.inner)}) } else { None }`);
      } else if (f.kind === "repeated") {
        enc.push(`    w.put_u32(${v}.len() as u32);\n    for x in &${v} {\n        ${indent(rsWrite(f.inner, "x", true), 8)}\n    }`);
        init.push(`${fname}: {\n            let n = c.read_u32()? as usize;\n            let mut out = Vec::with_capacity(n);\n            for _ in 0..n { out.push(${rsRead(f.inner)}); }\n            out\n        }`);
      } else {
        enc.push(`    ${rsWrite(f.inner, v)}`);
        init.push(`${fname}: ${rsRead(f.inner)}`);
      }
    }
    dec.push(`    Ok(${name} {\n        ${init.join(",\n        ")}\n    })`);
  }
  enc.push("}");
  dec.push("}");
  return [...enc, "", ...dec].join("\n");
}

function indent(s, n) {
  return s.split("\n").join("\n" + " ".repeat(n));
}

function genRust() {
  const L = [
    "// AUTO-GENERATED from protocol.json by scripts/gen-wire.mjs — DO NOT EDIT.",
    WIRE_RS,
    `pub const PROTOCOL_VERSION: u8 = ${SPEC.version};`,
    `pub const FRAME_HEADER_SIZE: usize = ${FRAME_HEADER_WIRE_SIZE};`,
    ...Object.entries(CONSTANTS).map(([k, v]) => `pub const ${k}: u8 = ${v};`),
    "",
  ];
  for (const [name, members] of Object.entries(ENUMS)) {
    L.push("#[derive(Debug, Clone, Copy, PartialEq, Eq)]");
    L.push(`pub enum ${name} {`);
    for (const [m, v] of Object.entries(members)) {
      L.push(`    ${pascal(m.toLowerCase())} = ${v},`);
    }
    L.push("}", "", `impl ${name} {`);
    L.push("    pub fn from_u8(v: u8) -> Result<Self, ParseError> {");
    L.push("        match v {");
    for (const [m, v] of Object.entries(members)) {
      L.push(`            ${v} => Ok(Self::${pascal(m.toLowerCase())}),`);
    }
    L.push(`            _ => Err(ParseError::Invalid(format!("unknown ${name} discriminant {v}"))),`);
    L.push("        }\n    }\n}", "");
  }
  for (const [name, fields] of Object.entries(TYPES)) {
    L.push("#[derive(Debug, Clone)]");
    L.push(`pub struct ${name} {`);
    for (const [fname, ftype] of Object.entries(fields)) {
      L.push(`    pub ${fname}: ${rsFieldType(ftype)},`);
    }
    L.push("}", "", rsCodec(name, fields), "");
  }
  L.push("pub enum Op {");
  for (const [op, spec] of Object.entries(OPS)) {
    L.push(`    ${pascal(op)}(${spec.req}),`);
  }
  L.push("}", "", "pub enum ResPayload {");
  for (const [op, spec] of Object.entries(OPS)) {
    L.push(`    ${pascal(op)}(${spec.res}),`);
  }
  L.push("}", "");
  L.push("pub fn decode_op(opcode: u8, payload: Bytes) -> Result<Op, ParseError> {");
  L.push("    let mut c = PayloadCursor::new(payload);");
  L.push("    match opcode {");
  for (const [op, spec] of Object.entries(OPS)) {
    L.push(`        ${spec.id} => Ok(Op::${pascal(op)}(decode_${snake(spec.req)}(&mut c)?)),`);
  }
  L.push(`        _ => Err(ParseError::Invalid(format!("unknown opcode {opcode}"))),`);
  L.push("    }\n}", "");
  L.push("/// Serializes a successful response body (empty message → empty body).");
  L.push("pub fn encode_res(p: &ResPayload) -> Bytes {");
  L.push("    let mut w = PayloadWriter::new();");
  L.push("    match p {");
  for (const [op, spec] of Object.entries(OPS)) {
    L.push(`        ResPayload::${pascal(op)}(v) => encode_${snake(spec.res)}(&mut w, v),`);
  }
  L.push("    }");
  L.push("    w.into_bytes()\n}", "");
  L.push("/// Round-trips a wire body for the codec-fixture suites.");
  L.push("#[doc(hidden)]");
  L.push("pub fn fixture_roundtrip(name: &str, data: &[u8]) -> Option<Vec<u8>> {");
  L.push("    let mut c = PayloadCursor::new(Bytes::copy_from_slice(data));");
  L.push("    let mut w = PayloadWriter::new();");
  L.push("    match name {");
  for (const name of Object.keys(TYPES))
    L.push(`        "${name}" => encode_${snake(name)}(&mut w, &decode_${snake(name)}(&mut c).ok()?),`);
  L.push("        _ => return None,");
  L.push("    }");
  L.push("    Some(w.into_bytes().to_vec())");
  L.push("}", "");
  return L.join("\n");
}

// ---------- TypeScript ------------------------------------------------------

const TS_TYPE = {
  string: "string", bytes: "Uint8Array", bool: "boolean",
  u8: "number", u16: "number", u32: "number", u64: "bigint", i32: "number", i64: "bigint",
};

function tsFieldType(typeStr) {
  const f = parseField(typeStr);
  const inner = isPrim(f.inner) ? TS_TYPE[f.inner] : f.inner;
  if (f.kind === "optional") return `${inner} | undefined`;
  if (f.kind === "repeated") return `${inner}[]`;
  return inner;
}

function tsWrite(t, v) {
  if (t === "string") return `w.str(${v});`;
  if (t === "bytes") return `w.block(${v});`;
  if (t === "bool") return `w.u8(${v} ? 1 : 0);`;
  if (isPrim(t)) return `w.${t.replace("u", "u").replace("i", "i")}(${v});`;
  if (isEnum(t)) return `w.u8(${v});`;
  return `write${t}(w, ${v});`;
}

function tsRead(t) {
  if (t === "string") return "c.str()";
  if (t === "bytes") return "c.block()";
  if (t === "bool") return "c.u8() !== 0";
  if (isPrim(t)) return `c.${t}()`;
  if (isEnum(t)) return `c.u8() as ${t}`;
  return `decode${t}(c)`;
}

function genTs() {
  const L = [
    "// AUTO-GENERATED from protocol.json by scripts/gen-wire.mjs — DO NOT EDIT.",
    WIRE_TS,
    "",
    `export const PROTOCOL_VERSION = ${SPEC.version};`,
    `export const FRAME_HEADER_SIZE = ${FRAME_HEADER_WIRE_SIZE};`,
    ...Object.entries(CONSTANTS).map(([k, v]) => `export const ${k} = ${v};`),
    "",
  ];
  for (const [name, members] of Object.entries(ENUMS)) {
    L.push(`export enum ${name} {`);
    for (const [m, v] of Object.entries(members)) L.push(`  ${m} = ${v},`);
    L.push("}", "");
  }
  for (const [name, fields] of Object.entries(TYPES)) {
    L.push(`export interface ${name} {`);
    for (const [fname, ftype] of Object.entries(fields)) {
      const f = parseField(ftype);
      const opt = f.kind === "optional" ? "?" : "";
      const base = tsFieldType(ftype).replace(" | undefined", "");
      L.push(`  ${camel(fname)}${opt}: ${base}${f.kind === "optional" ? " | undefined" : ""};`);
    }
    if (Object.keys(fields).length === 0) L.push("  // empty message");
    L.push("}", "");
    const w = [`export function write${name}(w: Writer, v: ${name}): void {`];
    const d = [`export function decode${name}(c: Cursor): ${name} {`];
    const init = [];
    for (const [fname, ftype] of Object.entries(fields)) {
      const f = parseField(ftype);
      const v = `v.${camel(fname)}`;
      if (f.kind === "optional") {
        w.push(`  if (${v} !== undefined) { w.u8(1); ${tsWrite(f.inner, v)} } else { w.u8(0); }`);
        init.push(`    ${camel(fname)}: c.u8() !== 0 ? ${tsRead(f.inner)} : undefined,`);
      } else if (f.kind === "repeated") {
        w.push(`  w.u32(${v}.length);\n  for (const x of ${v}) { ${tsWrite(f.inner, "x")} }`);
        init.push(`    ${camel(fname)}: (() => { const n = c.u32(); const out = new Array(n); for (let i = 0; i < n; i++) out[i] = ${tsRead(f.inner)}; return out; })(),`);
      } else {
        w.push(`  ${tsWrite(f.inner, v)}`);
        init.push(`    ${camel(fname)}: ${tsRead(f.inner)},`);
      }
    }
    if (Object.keys(fields).length === 0) {
      w.push("  void w; void v;");
      d.push("  void c;");
    }
    w.push("}");
    d.push(`  return {\n${init.join("\n")}\n  };\n}`);
    L.push([...w, "", ...d].join("\n"), "");
    L.push(`export function encode${name}(v: ${name}): Buffer {\n  const w = new Writer();\n  write${name}(w, v);\n  return w.finish();\n}`, "");
  }
  L.push("export const OP_IDS = {");
  for (const [op, spec] of Object.entries(OPS)) L.push(`  ${camel(op)}: ${spec.id},`);
  L.push("} as const;", "", "export type OpName = keyof typeof OP_IDS;", "");
  L.push("export const RES_DECODERS = {");
  for (const [op, spec] of Object.entries(OPS)) L.push(`  ${camel(op)}: decode${spec.res},`);
  L.push("} as const;", "");
  L.push("export const TYPE_DECODERS = {");
  for (const name of Object.keys(TYPES)) L.push(`  ${name}: decode${name},`);
  L.push("} as const;", "", "export const TYPE_WRITERS = {");
  for (const name of Object.keys(TYPES)) L.push(`  ${name}: write${name},`);
  L.push("} as const;", "");
  L.push(`export function decodeValue(name: string, data: Buffer): unknown {
  return (TYPE_DECODERS as Record<string, (c: Cursor) => unknown>)[name](new Cursor(data));
}`, "");
  L.push(`export function encodeValue(name: string, v: unknown): Buffer {
  const w = new Writer();
  (TYPE_WRITERS as Record<string, (w: Writer, x: never) => void>)[name](w, v as never);
  return w.finish();
}`, "");
  return L.join("\n");
}

// ---------- Python ----------------------------------------------------------

const PY_TYPE = {
  string: "str", bytes: "bytes", bool: "bool",
  u8: "int", u16: "int", u32: "int", u64: "int", i32: "int", i64: "int",
};

function pyFieldType(typeStr) {
  const f = parseField(typeStr);
  const inner = isPrim(f.inner) ? PY_TYPE[f.inner] : `"${f.inner}"`;
  if (f.kind === "optional") return `Optional[${inner}]`;
  if (f.kind === "repeated") return `list[${inner}]`;
  return inner;
}

function pyDefault(typeStr) {
  const f = parseField(typeStr);
  if (f.kind === "optional") return " = None";
  if (f.kind === "repeated") return " = field(default_factory=list)";
  if (isEnum(f.inner)) return ` = ${f.inner}.${Object.keys(ENUMS[f.inner])[0]}`;
  if (isMsg(f.inner)) return ` = field(default_factory=${f.inner})`;
  return { string: ' = ""', bytes: ' = b""', bool: " = False", u8: " = 0", u16: " = 0", u32: " = 0", u64: " = 0", i32: " = 0", i64: " = 0" }[f.inner];
}

function pyWrite(t, v) {
  if (t === "string") return `w.put_string(${v})`;
  if (t === "bytes") return `w.put_bytes(${v})`;
  if (t === "bool") return `w.put_bool(${v})`;
  if (isPrim(t)) return `w.put_${t}(${v})`;
  if (isEnum(t)) return `w.put_u8(int(${v}))`;
  return `encode_${snake(t)}(w, ${v})`;
}

function pyRead(t) {
  if (t === "string") return "c.read_string()";
  if (t === "bytes") return "c.read_block()";
  if (t === "bool") return "c.read_bool()";
  if (isPrim(t)) return `c.read_${t}()`;
  if (isEnum(t)) return `${t}(c.read_u8())`;
  return `decode_${snake(t)}(c)`;
}

function genPy() {
  const L = [
    '"""AUTO-GENERATED from protocol.json by scripts/gen-wire.mjs — DO NOT EDIT."""',
    "from __future__ import annotations",
    "",
    "import struct",
    "",
    "from dataclasses import dataclass, field",
    "from enum import IntEnum",
    "from typing import Any, Callable, Optional",
    "",
    "from ..errors import ProtocolError",
    "",
    WIRE_PY,
    `PROTOCOL_VERSION = ${SPEC.version}`,
    `FRAME_HEADER_SIZE = ${FRAME_HEADER_WIRE_SIZE}`,
    ...Object.entries(CONSTANTS).map(([k, v]) => `${k} = ${v}`),
    "",
  ];
  for (const [name, members] of Object.entries(ENUMS)) {
    const prefix = screaming(name);
    L.push(`class ${name}(IntEnum):`);
    for (const [m, v] of Object.entries(members)) L.push(`    ${m} = ${v}`);
    L.push("");
    for (const [m, v] of Object.entries(members)) L.push(`${prefix}_${m} = ${name}.${m}`);
    L.push("");
  }
  for (const [name, fields] of Object.entries(TYPES)) {
    L.push("@dataclass", `class ${name}:`);
    const entries = Object.entries(fields);
    if (entries.length === 0) L.push("    pass");
    for (const [fname, ftype] of entries) {
      L.push(`    ${fname}: ${pyFieldType(ftype)}${pyDefault(ftype)}`);
    }
    L.push("");
  }
  for (const [name, fields] of Object.entries(TYPES)) {
    const fn = snake(name);
    L.push(`def encode_${fn}(w: Writer, v: ${name}) -> None:`);
    const entries = Object.entries(fields);
    if (entries.length === 0) L.push("    return");
    for (const [fname, ftype] of entries) {
      const f = parseField(ftype);
      const v = `v.${fname}`;
      if (f.kind === "optional") {
        L.push(`    if ${v} is not None:`);
        L.push(`        w.put_u8(1)`);
        L.push(`        ${pyWrite(f.inner, v)}`);
        L.push(`    else:`);
        L.push(`        w.put_u8(0)`);
      } else if (f.kind === "repeated") {
        L.push(`    w.put_u32(len(${v}))`);
        L.push(`    for x in ${v}:`);
        L.push(`        ${pyWrite(f.inner, "x")}`);
      } else {
        L.push(`    ${pyWrite(f.inner, v)}`);
      }
    }
    L.push("", `def decode_${fn}(c: Cursor) -> ${name}:`);
    if (entries.length === 0) {
      L.push(`    return ${name}()`);
    } else {
      L.push(`    return ${name}(`);
      for (const [fname, ftype] of entries) {
        const f = parseField(ftype);
        if (f.kind === "optional") {
          L.push(`        ${fname}=${pyRead(f.inner)} if c.read_u8() != 0 else None,`);
        } else if (f.kind === "repeated") {
          L.push(`        ${fname}=[${pyRead(f.inner)} for _ in range(c.read_u32())],`);
        } else {
          L.push(`        ${fname}=${pyRead(f.inner)},`);
        }
      }
      L.push("    )");
    }
    L.push("");
  }
  L.push("OP_IDS = {");
  for (const [op, spec] of Object.entries(OPS)) L.push(`    "${op}": ${spec.id},`);
  L.push("}", "", "RES_DECODERS = {");
  for (const [op, spec] of Object.entries(OPS)) L.push(`    "${op}": decode_${snake(spec.res)},`);
  L.push("}", "", "TYPE_DECODERS: dict[str, Callable[[Cursor], Any]] = {");
  for (const name of Object.keys(TYPES)) L.push(`    "${name}": decode_${snake(name)},`);
  L.push("}", "", "TYPE_ENCODERS: dict[str, Callable[[Writer, Any], None]] = {");
  for (const name of Object.keys(TYPES)) L.push(`    "${name}": encode_${snake(name)},`);
  L.push("}", "");
  L.push("def decode_value(name: str, data: bytes) -> Any:");
  L.push("    return TYPE_DECODERS[name](Cursor(data))");
  L.push("");
  L.push("def encode_value(name: str, v: Any) -> bytes:");
  L.push("    w = Writer()");
  L.push("    TYPE_ENCODERS[name](w, v)");
  L.push("    return w.finish()");
  L.push("");
  return L.join("\n");
}

// ---------- fixtures --------------------------------------------------------
// Canonical encoder in spec terms: the single source of wire truth. Fixture
// JSON stores every integer as a decimal string, bytes as hex, bools/strings
// natively — test normalizers in each SDK reduce decoded values to the same
// shape before comparing.

const SAMPLE = {
  string: "héllo ✓", bytes: "00ff107f", bool: true,
  u8: "200", u16: "60000", u32: "4000000000",
  u64: "18446744073709551615", i32: "-2147483648", i64: "-9223372036854775808",
};

function sampleFor(t) {
  const f = parseField(t);
  if (f.kind === "optional") return sampleFor(f.inner);
  if (f.kind === "repeated") return [sampleFor(f.inner), sampleFor(f.inner)];
  if (isPrim(f.inner)) return SAMPLE[f.inner];
  if (isEnum(f.inner)) return String(Object.values(ENUMS[f.inner]).at(-1));
  return Object.fromEntries(Object.entries(TYPES[f.inner]).map(([n, ty]) => [n, sampleFor(ty)]));
}

function fixtureBytes(typename, value) {
  const out = [];
  const u8 = v => out.push(Number(v) & 0xff);
  const u16 = v => { const n = Number(v); out.push((n >>> 8) & 0xff, n & 0xff); };
  const u32 = v => { const b = Buffer.alloc(4); b.writeUInt32BE(Number(v)); out.push(...b); };
  const i32 = v => { const b = Buffer.alloc(4); b.writeInt32BE(Number(v)); out.push(...b); };
  const u64 = v => { const b = Buffer.alloc(8); b.writeBigUInt64BE(BigInt(v)); out.push(...b); };
  const i64 = v => { const b = Buffer.alloc(8); b.writeBigInt64BE(BigInt(v)); out.push(...b); };
  const w = (t, v) => {
    if (t === "string") { const b = Buffer.from(v, "utf8"); u32(b.length); out.push(...b); }
    else if (t === "bytes") { const b = Buffer.from(v, "hex"); u32(b.length); out.push(...b); }
    else if (t === "bool") u8(v ? 1 : 0);
    else if (t === "u8") u8(v);
    else if (t === "u16") u16(v);
    else if (t === "u32") u32(v);
    else if (t === "i32") i32(v);
    else if (t === "u64") u64(v);
    else if (t === "i64") i64(v);
    else if (isEnum(t)) u8(v);
    else msg(t, v);
  };
  const msg = (name, obj) => {
    for (const [fname, ftype] of Object.entries(TYPES[name])) {
      const f = parseField(ftype);
      const v = obj[fname];
      if (f.kind === "optional") { if (v == null) u8(0); else { u8(1); w(f.inner, v); } }
      else if (f.kind === "repeated") { u32(v.length); for (const x of v) w(f.inner, x); }
      else w(f.inner, v);
    }
  };
  msg(typename, value);
  return Buffer.from(out);
}

function genFixtures() {
  const entries = [];
  for (const name of Object.keys(TYPES)) {
    const fields = TYPES[name];
    const full = Object.fromEntries(Object.entries(fields).map(([n, ty]) => [n, sampleFor(ty)]));
    entries.push({ name, type: name, json: full, wire: fixtureBytes(name, full).toString("hex") });
    const collapsible = Object.values(fields).some(ty => ty.endsWith("?") || ty.endsWith("[]"));
    if (collapsible) {
      const sparse = Object.fromEntries(Object.entries(fields).map(([n, ty]) =>
        [n, ty.endsWith("?") ? null : ty.endsWith("[]") ? [] : sampleFor(ty)]));
      entries.push({ name: `${name} (sparse)`, type: name, json: sparse, wire: fixtureBytes(name, sparse).toString("hex") });
    }
  }
  return JSON.stringify(entries, null, 2) + "\n";
}

// ---------- main ------------------------------------------------------------

const check = process.argv.includes("--check");
let failed = false;

for (const [rel, gen] of OUTPUTS) {
  const file = path.join(ROOT, rel);
  const want = gen();
  if (check) {
    const have = fs.existsSync(file) ? fs.readFileSync(file, "utf8") : null;
    if (have !== want) {
      console.error(`STALE: ${rel}`);
      failed = true;
    }
  } else {
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(file, want);
    console.log(`wrote ${rel}`);
  }
}

if (check) {
  if (failed) {
    console.error("generated files out of sync — run: node scripts/gen-wire.mjs");
    process.exit(1);
  }
  console.log("generated files are in sync");
}
