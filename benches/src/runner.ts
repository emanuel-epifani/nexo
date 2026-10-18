import { createNexoSystem } from './systems/nexo';
import { createQueenSystem } from './systems/queen';
import { createNatsSystem } from './systems/nats';

export interface BenchSystem {
  name: string;
  setup(): Promise<void>;
  /** Append one ~60B message to a durable stream/queue, await server ack. */
  push(i: number): Promise<void>;
  teardown(): Promise<void>;
}

const WARMUP = 2_000;
const SEQ_OPS = 10_000;
const CONC_OPS = 30_000;
const WORKERS = 50;

function pct(sorted: number[], q: number): number {
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * q))];
}

async function benchSeq(sys: BenchSystem): Promise<string> {
  const lat: number[] = new Array(SEQ_OPS);
  const t0 = performance.now();
  for (let i = 0; i < SEQ_OPS; i++) {
    const s = performance.now();
    await sys.push(i);
    lat[i] = performance.now() - s;
  }
  const dt = (performance.now() - t0) / 1000;
  lat.sort((a, b) => a - b);
  return `${(SEQ_OPS / dt).toFixed(0).padStart(8)} ops/s  p50 ${pct(lat, 0.5).toFixed(2)}ms  p99 ${pct(lat, 0.99).toFixed(2)}ms`;
}

async function benchConc(sys: BenchSystem): Promise<string> {
  const per = Math.floor(CONC_OPS / WORKERS);
  const t0 = performance.now();
  await Promise.all(
    Array.from({ length: WORKERS }, async (_, w) => {
      for (let i = 0; i < per; i++) await sys.push(w * per + i);
    }),
  );
  const dt = (performance.now() - t0) / 1000;
  return `${(per * WORKERS / dt).toFixed(0).padStart(8)} ops/s  (${WORKERS} workers)`;
}

const systems: Record<string, () => BenchSystem> = {
  nexo: createNexoSystem,
  queen: createQueenSystem,
  nats: createNatsSystem,
};

for (const name of process.argv.slice(2)) {
  const sys = systems[name]?.();
  if (!sys) {
    console.error(`unknown system: ${name} (choices: ${Object.keys(systems).join(', ')})`);
    process.exit(1);
  }
  await sys.setup();
  for (let i = 0; i < WARMUP; i++) await sys.push(i);
  const seq = await benchSeq(sys);
  const conc = await benchConc(sys);
  await sys.teardown();
  console.log(`${sys.name.padEnd(14)}  seq ${seq}   conc ${conc}`);
}
