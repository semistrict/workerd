// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
//
// Density benchmark: how many Durable Objects one workerd instance holds live at once, and what
// each costs, with their databases where each storage mode keeps them (Linux only, as it reads
// /proc):
//   bare     no storage (ephemeral objects): what an object costs workerd before its storage;
//   local    workerd's default, a SQLite file each on the instance's disk;
//   cluster  one instance of a cluster on a fake S3, its files under the cluster's log;
//   cells    the same, the files SQLite cells of a cladefs daemon beside it (CLUSTER_CELLS_CLADEFSD
//            and CLUSTER_CELLS_EXTENSION, as cluster-test.mjs takes them);
//   embedded the same, the cells of a cladefs daemon workerd embeds (`daemonConfig`), open in its
//            process: no daemon of its own, the extension the cells mode's.
//
// Each mode starts afresh and grows the count of objects step by step (`--steps`): it starts the
// step's new objects (`cold`, each writing a row), writes a row to every object started so far
// (`warm`), then samples the processes (workerd, and cladefsd for cells: RSS, PSS, threads,
// descriptors, mappings) and the host's available memory, page cache included. A mode stops at
// the first step that fails a request or more, or runs past `--step-seconds`, or leaves under a
// tenth of the host's memory available. Objects stay live (density.wd-test's `preventEviction`).
//
//   bazel run //src/workerd/server/tests/cluster:density -- [--modes=bare,local,cluster,cells]
//     [--steps=1000,2000,5000,...] [--parallel=128] [--bytes=100] [--step-seconds=600]
//     [--cells-memory=4GiB] [--upload-interval=SECS] [--dir=DIR] [--out=FILE]
//
// cladefs runs it as `bazel run //tools/workerd:density`, with its daemon and extension. `--dir`
// holds the instances' disks, the default the system's temporary directory; cells refuse a tmpfs.
// Run it with descriptors raised to the hard limit (`ulimit -n`), as a server would be: it says the
// limit it ran with.

import {
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rm,
  writeFile,
} from 'node:fs/promises';
import { availableParallelism, tmpdir } from 'node:os';
import { join } from 'node:path';
import { argv, env } from 'node:process';
import assert from 'node:assert';
import { FakeS3Server } from './fake-s3.mjs';
import { CELLS, CellsHost, ClusterNode } from './cluster-harness.mjs';

assert(env.WORKERD_BINARY !== undefined, 'WORKERD_BINARY names no workerd');
assert(env.DENSITY_CONFIG !== undefined, 'DENSITY_CONFIG names no config');
assert(
  process.platform === 'linux',
  'the density benchmark reads /proc: Linux only'
);

const options = Object.fromEntries(
  argv.slice(2).map((arg) => {
    const m = /^--([a-z-]+)=(.*)$/.exec(arg);
    assert(m !== null, `not an option: ${arg}`);
    return [m[1], m[2]];
  })
);
const known = [
  'workload',
  'idle-seconds',
  'hot-objects',
  'hot-rate',
  'warm-fraction',
  'warm-period',
  'cold-period',
  'write-fraction',
  'warmup-seconds',
  'measure-seconds',
  'slo-ms',
  'max-inflight',
  'modes',
  'steps',
  'parallel',
  'bytes',
  'step-seconds',
  'cells-memory',
  'upload-interval',
  'cells-bucket',
  'dir',
  'out',
];
for (const key of Object.keys(options)) {
  assert(known.includes(key), `no option --${key}: ${known.join(', ')}`);
}
const MODES = (
  options.modes ?? (CELLS ? 'bare,local,cluster,cells' : 'bare,local,cluster')
).split(',');
const STEPS = (
  options.steps ?? '1000,2000,5000,10000,20000,50000,100000,200000,500000'
)
  .split(',')
  .map(Number);
const PARALLEL = Number(options.parallel ?? 128);
const BYTES = Number(options.bytes ?? 100);
const STEP_SECONDS = Number(options['step-seconds'] ?? 600);
const CELLS_MEMORY = options['cells-memory'] ?? '4GiB';
// The cells' bucket: `file`, a directory on the cells' disk, which syncs each object it writes
// there (the default); or `s3`, the fake S3 a cluster's own bucket is, which keeps its objects in
// memory, as cluster mode's uploads go: the modes compared on one bucket.
const CELLS_BUCKET = options['cells-bucket'] ?? 'file';
assert(
  ['file', 's3'].includes(CELLS_BUCKET),
  `no cells bucket ${CELLS_BUCKET}`
);
// How long a cell's commits wait at most for their upload: cladefs's default (1 s) unless given. A
// cell on the host's WAL is durable before it is uploaded.
const UPLOAD_INTERVAL =
  options['upload-interval'] === undefined
    ? undefined
    : Number(options['upload-interval']);
// The workload: `density`, objects kept live, step by step (the default); or `traffic`, a
// population of objects workerd evicts as it does by default (idle 10 s), served as an
// application's are: a few hot objects taking many concurrent queries (`--hot-objects`, together
// `--hot-rate` a second), a warm share of them a query every few seconds each (`--warm-fraction`,
// `--warm-period`), the rest dormant, a query every few minutes each (`--cold-period`), which
// reopens it; `--write-fraction` of the queries writes a row, the others read the newest. The
// queries arrive at those rates whatever the answers take (an open loop, at most `--max-inflight`
// in flight), so that a server falling behind shows as latency and shortfall, not as fewer
// queries. Each step's population (`--steps`) is seeded, a row each, then served for
// `--warmup-seconds`, then measured for `--measure-seconds`; a mode stops at the first whose warm
// queries' p99 passes `--slo-ms`, or that fails a query in a thousand, or serves under 95% of what
// was asked.
// Or `reopen`: each step's population of evicting objects seeded, then left idle
// (`--idle-seconds`, 90 by default: workerd evicts an object idle 10 s and drops its container 70 s
// after), so that every one is closed, then each read once, `--parallel` at once: how fast dormant
// objects open again, the path most of an application's requests take.
const WORKLOAD = options.workload ?? 'density';
assert(
  ['density', 'traffic', 'reopen'].includes(WORKLOAD),
  `no workload ${WORKLOAD}`
);
const IDLE_SECONDS = Number(options['idle-seconds'] ?? 90);
const TRAFFIC = {
  hotObjects: Number(options['hot-objects'] ?? 100),
  hotRate: Number(options['hot-rate'] ?? 300),
  warmFraction: Number(options['warm-fraction'] ?? 0.05),
  warmPeriod: Number(options['warm-period'] ?? 5),
  coldPeriod: Number(options['cold-period'] ?? 600),
  writeFraction: Number(options['write-fraction'] ?? 0.2),
  warmupSeconds: Number(options['warmup-seconds'] ?? 20),
  measureSeconds: Number(options['measure-seconds'] ?? 60),
  sloMs: Number(options['slo-ms'] ?? 200),
  maxInflight: Number(options['max-inflight'] ?? 4096),
};
assert(
  WORKLOAD === 'density' || !MODES.includes('bare'),
  'the traffic workload has no bare mode: its objects hold storage'
);
for (const mode of MODES) {
  assert(
    ['bare', 'local', 'cluster', 'cells', 'embedded'].includes(mode),
    `no mode ${mode}`
  );
  assert(
    !['cells', 'embedded'].includes(mode) || CELLS,
    'cells need CLUSTER_CELLS_CLADEFSD and CLUSTER_CELLS_EXTENSION'
  );
}
assert(
  STEPS.every((n, i) => Number.isInteger(n) && n > (STEPS[i - 1] ?? 0)),
  '--steps rise'
);

// ---------------------------------------------------------------------------
// What the host and its processes hold.

async function meminfo() {
  const text = await readFile('/proc/meminfo', 'utf8');
  const kib = (key) =>
    Number(new RegExp(`^${key}:\\s+(\\d+)`, 'm').exec(text)[1]);
  return {
    totalKiB: kib('MemTotal'),
    availableKiB: kib('MemAvailable'),
    cachedKiB: kib('Cached'),
  };
}

async function processSample(pid) {
  const status = await readFile(`/proc/${pid}/status`, 'utf8');
  const field = (key) =>
    Number(new RegExp(`^${key}:\\s+(\\d+)`, 'm').exec(status)[1]);
  const rollup = await readFile(`/proc/${pid}/smaps_rollup`, 'utf8');
  const pss = Number(/^Pss:\s+(\d+)/m.exec(rollup)[1]);
  const maps =
    (await readFile(`/proc/${pid}/maps`, 'utf8')).split('\n').length - 1;
  return {
    rssKiB: field('VmRSS'),
    pssKiB: pss,
    threads: field('Threads'),
    fds: (await readdir(`/proc/${pid}/fd`)).length,
    maps,
  };
}

async function host() {
  const limits = await readFile('/proc/self/limits', 'utf8');
  const nofile = /^Max open files\s+(\S+)\s+(\S+)/m.exec(limits);
  const { totalKiB } = await meminfo();
  return {
    cpus: availableParallelism(),
    memTotalKiB: totalKiB,
    nofile: { soft: nofile[1], hard: nofile[2] },
    kernel: (await readFile('/proc/sys/kernel/osrelease', 'utf8')).trim(),
    // A process's mappings at most: workerd's default maps a WAL index per open database.
    maxMapCount: Number(await readFile('/proc/sys/vm/max_map_count', 'utf8')),
  };
}

// ---------------------------------------------------------------------------
// Load.

function percentile(sorted, p) {
  return sorted.length === 0
    ? null
    : sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))];
}

// Sends one request to each object `from..to` of `port`, `PARALLEL` at once, with `query` added.
async function sweep(port, from, to, query = '') {
  let next = from;
  const latencies = [];
  let failures = 0;
  let firstFailure = null;
  const fail = (what) => {
    failures++;
    firstFailure ??= what;
  };
  const worker = async () => {
    while (next < to) {
      const i = next++;
      const t0 = performance.now();
      try {
        const res = await fetch(
          `http://127.0.0.1:${port}/?name=o${i}&bytes=${BYTES}${query}`
        );
        const body = await res.text();
        if (!res.ok) fail(`o${i}: ${res.status} ${body.slice(0, 300)}`);
      } catch (err) {
        fail(`o${i}: ${err.cause ?? err}`);
      }
      latencies.push(performance.now() - t0);
    }
  };
  const t0 = performance.now();
  await Promise.all(
    Array.from({ length: Math.min(PARALLEL, to - from) }, worker)
  );
  const seconds = (performance.now() - t0) / 1000;
  latencies.sort((a, b) => a - b);
  return {
    requests: to - from,
    seconds: round(seconds, 3),
    perSecond: round((to - from) / seconds, 1),
    p50Ms: round(percentile(latencies, 0.5), 2),
    p99Ms: round(percentile(latencies, 0.99), 2),
    maxMs: round(latencies.at(-1) ?? null, 2),
    failures,
    firstFailure,
  };
}

function round(x, digits) {
  return x === null ? null : Number(x.toFixed(digits));
}

// ---------------------------------------------------------------------------
// A mode's run.

// Starts the processes of `mode` in `root`: the workerd instance, and what it needs.
async function start(mode, root) {
  const localPath = join(root, 'disk');
  await mkdir(localPath);
  const node = {
    binary: env.WORKERD_BINARY,
    config: env.DENSITY_CONFIG,
    configName: ['cells', 'embedded'].includes(mode) ? 'cluster' : mode,
    localPath,
    disk: 'local',
    nodeId: 'density',
    verbose: false,
  };
  if (mode === 'bare' || mode === 'local') {
    const workerd = new ClusterNode(node);
    await workerd.start();
    return { workerd, stop: () => workerd.stop({ signal: 'SIGKILL' }) };
  }
  const s3 = new FakeS3Server({ dialect: 's3' });
  await s3.listen();
  const cells = ['cells', 'embedded'].includes(mode)
    ? await CellsHost.startCluster(root, 1, {
        memory: CELLS_MEMORY,
        embedded: mode === 'embedded',
        uploadInterval: UPLOAD_INTERVAL,
        s3Port: CELLS_BUCKET === 's3' ? s3.port : undefined,
      })
    : [];
  const workerd = new ClusterNode({
    ...node,
    s3Port: s3.port,
    env: cells[0]?.env ?? {},
  });
  await workerd.start();
  return {
    workerd,
    // A daemon of its own, to sample: an embedded one is workerd's.
    cladefsd: mode === 'cells' ? cells[0] : null,
    stop: async () => {
      await workerd.stop({ signal: 'SIGKILL' });
      for (const host of cells) await host.stop();
      s3.close();
    },
  };
}

async function sample(run) {
  return {
    workerd: await processSample(run.workerd.pid),
    ...(run.cladefsd
      ? { cladefsd: await processSample(run.cladefsd.pid) }
      : {}),
    host: await meminfo(),
  };
}

// What `at` holds more than `base`, per object of `objects`.
function perObject(at, base, objects) {
  const each = {};
  for (const proc of ['workerd', 'cladefsd']) {
    if (at[proc] === undefined) continue;
    each[proc] = Object.fromEntries(
      Object.keys(at[proc]).map((k) => [
        k,
        round((at[proc][k] - base[proc][k]) / objects, 3),
      ])
    );
  }
  each.hostKiB = round(
    (base.host.availableKiB - at.host.availableKiB) / objects,
    3
  );
  return each;
}

async function runMode(mode, dir) {
  const root = await mkdtemp(join(dir, `density-${mode}-`));
  const run = await start(mode, root);
  const steps = [];
  let stopped = null;
  try {
    // One object, so that what the runtime sets up once is in the base.
    const first = await sweep(run.workerd.httpPort, 0, 1);
    if (first.failures > 0)
      throw new Error(
        `${mode}: the first object failed: ${first.firstFailure}`
      );
    const base = await sample(run);
    let started = 1;
    for (const objects of STEPS) {
      const t0 = performance.now();
      let cold, warm, at;
      try {
        cold = await sweep(run.workerd.httpPort, started, objects);
        started = objects;
        warm = await sweep(run.workerd.httpPort, 0, objects);
        at = await sample(run);
      } catch (err) {
        // A process gone (its /proc entry with it), or its port: the mode ends here.
        stopped = `at ${objects} objects: ${err.stack ?? err}`;
        console.log(JSON.stringify({ mode, objects, cold, warm, stopped }));
        break;
      }
      const step = {
        mode,
        objects,
        cold,
        warm,
        sample: at,
        perObject: perObject(at, base, objects - 1),
        // What workerd last said, its embedded daemon's warnings among it.
        stderrTail: run.workerd.stderr.slice(-2000),
      };
      steps.push(step);
      console.log(JSON.stringify(step));
      const seconds = (performance.now() - t0) / 1000;
      if (cold.failures + warm.failures > 0) {
        stopped = `${cold.failures + warm.failures} requests failed: ${cold.firstFailure ?? warm.firstFailure}`;
      } else if (seconds > STEP_SECONDS) {
        stopped = `the step took ${round(seconds, 1)} s`;
      } else if (at.host.availableKiB < at.host.totalKiB / 10) {
        stopped = 'under a tenth of the host memory is left';
      }
      if (stopped !== null) break;
    }
    return { mode, base, steps, stopped };
  } finally {
    await run.stop();
    await rm(root, { recursive: true, force: true });
  }
}

// The table a run ends with: per mode, its largest step with no failure, and what an object
// cost there.
function table(results) {
  const rows = [
    [
      'mode',
      'objects',
      'cold/s',
      'warm/s',
      'warm p99 ms',
      'KiB/object (host)',
      'workerd fds/obj',
      'workerd thr/obj',
      'cladefsd fds/obj',
      'stopped',
    ],
  ];
  for (const { mode, steps, stopped } of results) {
    const good = steps
      .filter((s) => s.cold.failures + s.warm.failures === 0)
      .at(-1);
    if (good === undefined) {
      rows.push([mode, '0', '', '', '', '', '', '', '', stopped ?? '']);
      continue;
    }
    rows.push([
      mode,
      String(good.objects),
      String(good.cold.perSecond),
      String(good.warm.perSecond),
      String(good.warm.p99Ms),
      String(good.perObject.hostKiB),
      String(good.perObject.workerd.fds),
      String(good.perObject.workerd.threads),
      good.perObject.cladefsd ? String(good.perObject.cladefsd.fds) : '',
      stopped ?? 'reached the last step',
    ]);
  }
  const widths = rows[0].map((_, c) =>
    Math.max(...rows.map((r) => r[c].length))
  );
  return rows
    .map((r) => r.map((cell, c) => cell.padEnd(widths[c])).join('  '))
    .join('\n');
}

// ---------------------------------------------------------------------------
// The traffic workload (`--workload=traffic`, see its options).

// Latency summary of `latencies` (ms, unsorted).
function latencySummary(latencies) {
  latencies.sort((a, b) => a - b);
  return {
    p50Ms: round(percentile(latencies, 0.5), 2),
    p99Ms: round(percentile(latencies, 0.99), 2),
    p999Ms: round(percentile(latencies, 0.999), 2),
    maxMs: round(latencies.at(-1) ?? null, 2),
  };
}

// Serves `population` objects (`o0`..) of `port` for `seconds`: the tiers' queries at their rates,
// an open loop. What each tier was asked and answered, measured once `measureFrom` seconds have
// passed; and the process samples `sampleAt` takes meanwhile.
async function serveTraffic(port, population, seconds, measureFrom, sampleAt) {
  const t = TRAFFIC;
  const hot = Math.min(t.hotObjects, population);
  const warm = Math.min(
    Math.round(population * t.warmFraction),
    population - hot
  );
  const cold = population - hot - warm;
  const tiers = [
    { name: 'hot', from: 0, count: hot, rate: hot > 0 ? t.hotRate : 0 },
    { name: 'warm', from: hot, count: warm, rate: warm / t.warmPeriod },
    { name: 'cold', from: hot + warm, count: cold, rate: cold / t.coldPeriod },
  ].map((tier) => ({
    ...tier,
    due: 0,
    asked: 0,
    answered: 0,
    failures: 0,
    firstFailure: null,
    dropped: 0,
    latencies: [],
  }));
  let inflight = 0;
  const pending = new Set();
  const started = performance.now();
  const measuring = () => (performance.now() - started) / 1000 >= measureFrom;
  const ask = (tier) => {
    const measured = measuring();
    if (measured) tier.asked++;
    if (inflight >= t.maxInflight) {
      if (measured) tier.dropped++;
      return;
    }
    const i = tier.from + Math.floor(Math.random() * tier.count);
    const op = Math.random() < t.writeFraction ? 'write' : 'read';
    const url = `http://127.0.0.1:${port}/?name=o${i}&evict=1&op=${op}&bytes=${BYTES}`;
    const t0 = performance.now();
    inflight++;
    const done = (async () => {
      let failure = null;
      try {
        const res = await fetch(url);
        const body = await res.text();
        if (!res.ok) failure = `o${i}: ${res.status} ${body.slice(0, 300)}`;
      } catch (err) {
        failure = `o${i}: ${err.cause ?? err}`;
      }
      inflight--;
      if (!measured) return;
      if (failure === null) {
        tier.answered++;
        tier.latencies.push(performance.now() - t0);
      } else {
        tier.failures++;
        tier.firstFailure ??= failure;
      }
    })();
    pending.add(done);
    done.finally(() => pending.delete(done));
  };
  let samples = [];
  let last = performance.now();
  let nextSample = measureFrom;
  while ((performance.now() - started) / 1000 < seconds) {
    await new Promise((resolve) => setTimeout(resolve, 5));
    const now = performance.now();
    const dt = (now - last) / 1000;
    last = now;
    for (const tier of tiers) {
      if (tier.count === 0) continue;
      tier.due += tier.rate * dt;
      while (tier.due >= 1) {
        tier.due -= 1;
        ask(tier);
      }
    }
    const elapsed = (now - started) / 1000;
    if (elapsed >= nextSample) {
      nextSample += 10;
      samples.push(await sampleAt());
    }
  }
  await Promise.allSettled([...pending]);
  const measured = seconds - measureFrom;
  return {
    tiers: Object.fromEntries(
      tiers.map((tier) => [
        tier.name,
        {
          objects: tier.count,
          askedPerSecond: round(tier.asked / measured, 1),
          answeredPerSecond: round(tier.answered / measured, 1),
          failures: tier.failures,
          firstFailure: tier.firstFailure,
          dropped: tier.dropped,
          ...latencySummary(tier.latencies),
        },
      ])
    ),
    samples,
  };
}

async function runTraffic(mode, dir) {
  const root = await mkdtemp(join(dir, `traffic-${mode}-`));
  const run = await start(mode, root);
  const steps = [];
  let stopped = null;
  try {
    const first = await sweep(run.workerd.httpPort, 0, 1, '&evict=1');
    if (first.failures > 0)
      throw new Error(
        `${mode}: the first object failed: ${first.firstFailure}`
      );
    const base = await sample(run);
    let seeded = 1;
    for (const population of STEPS) {
      let seed, served;
      try {
        // Each new object made, a row written: its database exists, as an application's do.
        seed = await sweep(
          run.workerd.httpPort,
          seeded,
          population,
          '&evict=1'
        );
        seeded = population;
        served = await serveTraffic(
          run.workerd.httpPort,
          population,
          TRAFFIC.warmupSeconds + TRAFFIC.measureSeconds,
          TRAFFIC.warmupSeconds,
          () => sample(run)
        );
      } catch (err) {
        stopped = `at ${population} objects: ${err.stack ?? err}`;
        console.log(
          JSON.stringify({ workload: 'traffic', mode, population, stopped })
        );
        break;
      }
      // The last sample, steady: what the population costs held as the workload holds it.
      const at = served.samples.at(-1) ?? (await sample(run));
      const step = {
        workload: 'traffic',
        mode,
        population,
        seed,
        tiers: served.tiers,
        sample: at,
        perObject: perObject(at, base, population - 1),
        stderrTail: run.workerd.stderr.slice(-2000),
      };
      steps.push(step);
      console.log(JSON.stringify(step));
      const all = Object.values(served.tiers);
      const asked = all.reduce((sum, tier) => sum + tier.askedPerSecond, 0);
      const answered = all.reduce(
        (sum, tier) => sum + tier.answeredPerSecond,
        0
      );
      const failures = all.reduce((sum, tier) => sum + tier.failures, 0);
      const measuredQueries = answered * TRAFFIC.measureSeconds + failures;
      if (served.tiers.warm.p99Ms > TRAFFIC.sloMs) {
        stopped = `warm p99 ${served.tiers.warm.p99Ms} ms past ${TRAFFIC.sloMs} ms`;
      } else if (failures > measuredQueries / 1000) {
        stopped = `${failures} queries failed: ${all.find((tier) => tier.firstFailure)?.firstFailure}`;
      } else if (answered < asked * 0.95) {
        stopped = `served ${round(answered, 1)} of ${round(asked, 1)} queries a second`;
      }
      step.passed = stopped === null;
      if (stopped !== null) break;
    }
    return { mode, base, steps, stopped };
  } finally {
    await run.stop();
    await rm(root, { recursive: true, force: true });
  }
}

// The reopen workload (`--workload=reopen`): per step, its population seeded, left idle until
// every object is closed, then each reopened by a read.
async function runReopen(mode, dir) {
  const root = await mkdtemp(join(dir, `reopen-${mode}-`));
  const run = await start(mode, root);
  const steps = [];
  let stopped = null;
  try {
    const base = await sample(run);
    let seeded = 0;
    for (const population of STEPS) {
      let seed, reopen, idle, after;
      try {
        seed = await sweep(
          run.workerd.httpPort,
          seeded,
          population,
          '&evict=1'
        );
        seeded = population;
        await new Promise((resolve) =>
          setTimeout(resolve, IDLE_SECONDS * 1000)
        );
        idle = await sample(run);
        reopen = await sweep(
          run.workerd.httpPort,
          0,
          population,
          '&evict=1&op=read'
        );
        after = await sample(run);
      } catch (err) {
        stopped = `at ${population} objects: ${err.stack ?? err}`;
        console.log(
          JSON.stringify({ workload: 'reopen', mode, population, stopped })
        );
        break;
      }
      const step = {
        workload: 'reopen',
        mode,
        population,
        seed,
        reopen,
        // What the population costs closed, and open again.
        idle,
        idlePerObject: perObject(idle, base, population),
        sample: after,
        perObject: perObject(after, base, population),
        stderrTail: run.workerd.stderr.slice(-2000),
      };
      steps.push(step);
      console.log(JSON.stringify(step));
      if (seed.failures + reopen.failures > 0) {
        stopped = `${seed.failures + reopen.failures} requests failed: ${seed.firstFailure ?? reopen.firstFailure}`;
        break;
      }
    }
    return { mode, base, steps, stopped };
  } finally {
    await run.stop();
    await rm(root, { recursive: true, force: true });
  }
}

function reopenTable(results) {
  const rows = [
    [
      'mode',
      'population',
      'reopen/s',
      'p50 ms',
      'p99 ms',
      'KiB/obj idle',
      'KiB/obj open',
      'stopped',
    ],
  ];
  for (const { mode, steps, stopped } of results) {
    for (const step of steps) {
      rows.push([
        mode,
        String(step.population),
        String(step.reopen.perSecond),
        String(step.reopen.p50Ms),
        String(step.reopen.p99Ms),
        String(step.idlePerObject.hostKiB),
        String(step.perObject.hostKiB),
        step === steps.at(-1) ? (stopped ?? 'reached the last step') : '',
      ]);
    }
  }
  const widths = rows[0].map((_, c) =>
    Math.max(...rows.map((r) => String(r[c]).length))
  );
  return rows
    .map((r) => r.map((cell, c) => String(cell).padEnd(widths[c])).join('  '))
    .join('\n');
}

// The traffic workload's table: per mode, its largest population within the SLO, how its tiers
// were served there, and what an object cost.
function trafficTable(results) {
  const rows = [
    [
      'mode',
      'population',
      'q/s',
      'hot p99',
      'warm p99',
      'cold p99',
      'KiB/obj (host)',
      'workerd fds',
      'stopped',
    ],
  ];
  for (const { mode, steps, stopped } of results) {
    const good = steps.filter((step) => step.passed).at(-1) ?? null;
    if (good === null) {
      rows.push([mode, '0', '', '', '', '', '', '', stopped ?? '']);
      continue;
    }
    const q = Object.values(good.tiers).reduce(
      (sum, tier) => sum + tier.answeredPerSecond,
      0
    );
    rows.push([
      mode,
      String(good.population),
      String(round(q, 1)),
      String(good.tiers.hot.p99Ms),
      String(good.tiers.warm.p99Ms),
      String(good.tiers.cold.p99Ms),
      String(good.perObject.hostKiB),
      String(good.sample.workerd.fds),
      stopped ?? 'reached the last step',
    ]);
  }
  const widths = rows[0].map((_, c) =>
    Math.max(...rows.map((r) => String(r[c]).length))
  );
  return rows
    .map((r) => r.map((cell, c) => String(cell).padEnd(widths[c])).join('  '))
    .join('\n');
}

const dir = options.dir ?? tmpdir();
const report = {
  host: await host(),
  options: {
    MODES,
    STEPS,
    PARALLEL,
    BYTES,
    STEP_SECONDS,
    CELLS_MEMORY,
    UPLOAD_INTERVAL,
    CELLS_BUCKET,
    WORKLOAD,
    ...(WORKLOAD === 'traffic' ? { TRAFFIC } : {}),
    ...(WORKLOAD === 'reopen' ? { IDLE_SECONDS } : {}),
  },
  results: [],
};
console.log(JSON.stringify({ host: report.host }));
for (const mode of MODES) {
  // A mode that fails to start says so, and the others still run.
  try {
    const runs = { density: runMode, traffic: runTraffic, reopen: runReopen }[
      WORKLOAD
    ];
    report.results.push(await runs(mode, dir));
  } catch (err) {
    console.log(JSON.stringify({ mode, failed: String(err.stack ?? err) }));
    report.results.push({ mode, steps: [], stopped: `failed: ${err}` });
  }
}
if (options.out !== undefined)
  await writeFile(options.out, JSON.stringify(report, null, 2));
console.log(
  `\n${{ density: table, traffic: trafficTable, reopen: reopenTable }[WORKLOAD](report.results)}`
);
