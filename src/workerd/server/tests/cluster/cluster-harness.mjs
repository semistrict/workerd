// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
//
// The processes the cluster tests (cluster-test.mjs) and the density benchmark (density.mjs) start:
// a workerd instance (`ClusterNode`), and with cells a cladefs daemon beside it (`CellsHost`).

import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { connect, createServer } from 'node:net';
import { join } from 'node:path';
import { env } from 'node:process';
import assert from 'node:assert';
import { setTimeout as sleep } from 'node:timers/promises';

// Where a Durable Object's records are in the bucket: a hash of its
// namespace's uniqueKey, then its ID.
export function objectPrefix(id, uniqueKey = 'counter-test-namespace') {
  const hash = createHash('sha256');
  for (const part of ['workerd cluster namespace v1', '', uniqueKey]) {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(Buffer.byteLength(part)));
    hash.update(length).update(part);
  }
  return `do/${hash.digest().subarray(0, 16).toString('base64url')}/${id}`;
}

// The fd a node announces its ports on (`--control-fd`).
const CONTROL_FD = 3;
// How long a node may take to listen once its process is spawned.
const START_TIMEOUT_MS = 30_000;

// WORKERD_MULTITHREADED=1 (or `--multithreaded`) runs every cluster node with
// `workerd serve --multithreaded`.
const MULTITHREADED =
  env.WORKERD_MULTITHREADED === '1' || process.argv.includes('--multithreaded');
const MULTITHREADED_ARGS = MULTITHREADED ? ['--multithreaded'] : [];

// A minimal harness specialized for the cluster test. Unlike server-harness.mjs
// it:
//   - allows overriding bindings via process environment (NODE_ID),
//   - points each instance at the fake S3 and at a disk of its own,
//   - supports SIGKILL in addition to SIGTERM for the takeover test.
export class ClusterNode {
  #binary;
  #config;
  #localPath;
  #s3Port;
  #nodeId;
  #child = null;
  #httpPort = null;
  #clusterPort = null;
  #closed = null;
  #stdoutBuffer = '';
  #stderrBuffer = '';
  #stderrWaiters = new Set();
  #extraArgs;
  #disk;
  #configName;
  #env;
  #compiled;
  #verbose;

  // `localPath` is the directory of the config's disk service `disk`, or with
  // a `disk` of null its `--data-dir`, as for a wrangler config. `env`
  // adds to the process's environment, or with `undefined` removes from it. A
  // `configName` of null names no constant, as for a wrangler config. A node not `verbose` logs
  // only warnings and errors, and its output is kept but not mirrored, as a benchmark's.
  constructor({
    binary,
    config,
    configName,
    localPath,
    disk = 'local',
    s3Port,
    nodeId,
    extraArgs = [],
    env = {},
    compiled = false,
    verbose = true,
  }) {
    this.#verbose = verbose;
    this.#extraArgs = extraArgs;
    this.#env = env;
    this.#compiled = compiled;
    this.#disk = disk;
    this.#configName = configName;
    this.#binary = binary;
    this.#config = config;
    this.#localPath = localPath;
    this.#s3Port = s3Port;
    this.#nodeId = nodeId;
  }

  get localPath() {
    return this.#localPath;
  }

  get nodeId() {
    return this.#nodeId;
  }

  get httpPort() {
    assert(this.#httpPort !== null, 'node not started');
    return this.#httpPort;
  }

  // The port the node's cluster peer port is bound to.
  get clusterPort() {
    assert(this.#clusterPort !== null, 'node has no cluster port');
    return this.#clusterPort;
  }

  // Returns the contents of the node's stdout observed so far: its log under
  // structured logging.
  get stdout() {
    return this.#stdoutBuffer;
  }

  // Returns the contents of the node's stderr observed so far.
  get stderr() {
    return this.#stderrBuffer;
  }

  // What of `output` a node keeps: all of a verbose one's, which a test reads; the last MiB of a
  // quiet one's, which a benchmark runs for hours, its end said if it exits.
  #kept(output) {
    const most = 1 << 20;
    return this.#verbose || output.length <= 2 * most
      ? output
      : output.slice(-most);
  }

  // The node's process ID.
  get pid() {
    assert(this.#child !== null, 'node not started');
    return this.#child.pid;
  }

  // Resolves once the node's stderr satisfies `match` (a RegExp or predicate),
  // checked as it arrives.
  waitForStderr(match, ms, description = String(match)) {
    const test =
      typeof match === 'function' ? match : (stderr) => match.test(stderr);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#stderrWaiters.delete(check);
        reject(new Error(`${this.#nodeId}: no ${description} within ${ms} ms`));
      }, ms).unref();
      const check = () => {
        if (!test(this.#stderrBuffer)) return;
        clearTimeout(timer);
        this.#stderrWaiters.delete(check);
        resolve();
      };
      this.#stderrWaiters.add(check);
      check();
    });
  }

  async start() {
    assert.strictEqual(this.#child, null);

    // A binary from `workerd compile` takes no command and no config.
    const config = [
      'serve',
      this.#config,
      ...(this.#configName == null ? [] : [this.#configName]),
    ];
    const args = [
      ...(this.#compiled ? [] : config),
      '--experimental',
      ...(this.#verbose ? ['--verbose'] : []),
      `--control-fd=${CONTROL_FD}`,
      `--socket-addr=http=127.0.0.1:0`,
    ];
    if (this.#localPath !== undefined) {
      args.push(
        this.#disk === null
          ? `--data-dir=${this.#localPath}`
          : `--directory-path=${this.#disk}=${this.#localPath}`
      );
    }
    args.push(...MULTITHREADED_ARGS, ...this.#extraArgs);

    const child = spawn(this.#binary, args, {
      stdio: ['ignore', 'pipe', 'pipe', 'pipe'],
      env: {
        ...env,
        // Drop the runtime on exit, joining its threads, which TSan reports
        // as leaked otherwise.
        KJ_CLEAN_SHUTDOWN: '1',
        NODE_ID: this.#nodeId,
        AWS_ENDPOINT_URL: `http://127.0.0.1:${this.#s3Port}`,
        ...this.#env,
      },
    });
    this.#child = child;

    child.stdout.on('data', (data) => {
      const chunk = data.toString('utf8');
      this.#stdoutBuffer = this.#kept(this.#stdoutBuffer + chunk);
      if (this.#verbose) process.stdout.write(`[${this.#nodeId}] ${chunk}`);
    });

    child.stderr.on('data', (data) => {
      const chunk = data.toString('utf8');
      this.#stderrBuffer = this.#kept(this.#stderrBuffer + chunk);
      for (const check of this.#stderrWaiters) check();
      // Mirror to our own stderr so test output remains useful.
      if (this.#verbose) process.stderr.write(`[${this.#nodeId}] ${chunk}`);
    });

    // Watch the control fd for the assigned ports. The cluster port's event,
    // if any, comes before the sockets'.
    const portPromise = new Promise((resolve, reject) => {
      let buffer = '';
      const onData = (data) => {
        buffer += data.toString('utf8');
        let nl;
        while ((nl = buffer.indexOf('\n')) !== -1) {
          const line = buffer.slice(0, nl).trim();
          buffer = buffer.slice(nl + 1);
          if (!line) continue;
          try {
            const parsed = JSON.parse(line);
            if (parsed.event === 'listen-cluster') {
              this.#clusterPort = parsed.port;
            }
            if (parsed.event === 'listen' && parsed.socket === 'http') {
              child.stdio[CONTROL_FD].off('data', onData);
              resolve(parsed.port);
              return;
            }
          } catch (err) {
            reject(
              new Error(
                `Failed to parse control message from node ${this.#nodeId}: ${line}`
              )
            );
            return;
          }
        }
      };
      child.stdio[CONTROL_FD].on('data', onData);
      child.once('error', reject);
      child.once('exit', (code, signal) => {
        if (this.#httpPort === null) {
          reject(
            new Error(
              `Node ${this.#nodeId} exited before listening (code=${code}, signal=${signal})`
            )
          );
        }
      });
    });

    this.#closed = new Promise((resolve) => {
      child.once('exit', (code, signal) => resolve({ code, signal }));
      child.once('error', () => resolve({ code: null, signal: null }));
    });
    // Said, so that a node that died is told from one that refused.
    // A quiet node says the end of its stderr then, which it mirrored none of.
    child.once('exit', (code, signal) => {
      const tail = this.#verbose ? '' : this.#stderrBuffer.slice(-8192);
      process.stderr.write(
        `[${this.#nodeId}] exited: code=${code} signal=${signal}\n${tail}`
      );
    });

    try {
      await new Promise((resolve, reject) => {
        child.once('spawn', resolve).once('error', reject);
      });
    } catch (err) {
      if (this.#child === child) this.#child = null;
      throw err;
    }

    let timer;
    const late = new Promise((_, reject) => {
      timer = setTimeout(() => {
        child.kill('SIGKILL');
        reject(
          new Error(
            `Node ${this.#nodeId} did not listen within ${START_TIMEOUT_MS} ms`
          )
        );
      }, START_TIMEOUT_MS);
    });
    try {
      this.#httpPort = await Promise.race([portPromise, late]);
    } finally {
      clearTimeout(timer);
    }
  }

  // How the node's process ends by itself, within `timeoutMs`. A node still
  // running then is killed, and this fails.
  async exited({ timeoutMs }) {
    let timer;
    const late = new Promise((resolve) => {
      timer = setTimeout(resolve, timeoutMs, null);
    });
    const result = await Promise.race([this.#closed, late]);
    clearTimeout(timer);
    if (result === null) {
      await this.stop({ signal: 'SIGKILL', timeoutMs: 2000 });
      assert.fail(`Node ${this.#nodeId} did not exit in ${timeoutMs} ms`);
    }
    this.#child = null;
    this.#httpPort = null;
    this.#clusterPort = null;
    return result;
  }

  // Sends the node `signal` without waiting for it to exit.
  signal(signal) {
    assert(this.#child !== null, 'node not started');
    this.#child.kill(signal);
  }

  async stop({ signal = 'SIGTERM', timeoutMs = 10_000 } = {}) {
    const child = this.#child;
    if (child === null) return null;
    try {
      child.kill(signal);
    } catch (_) {
      // process may already be gone.
    }

    const killTimer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch (_) {
        // process may already be gone.
      }
    }, timeoutMs);

    try {
      return await this.#closed;
    } finally {
      clearTimeout(killTimer);
      if (this.#child === child) {
        this.#child = null;
        this.#httpPort = null;
        this.#clusterPort = null;
      }
    }
  }
}

// Cells (`ClusterConfig.cells`): CLUSTER_CELLS_CLADEFSD and CLUSTER_CELLS_EXTENSION, the paths of a
// cladefs daemon and of its build's SQLite extension (cladefs's `bazel run //tools/workerd:test`),
// put a node's objects' databases in SQLite cells of a `CellsHost` beside it.
// The bucket KMS's master key, every host's alike: tenants' keys in the bucket, wrapped by it.
const MASTER_KEY = '5a'.repeat(32);

export const CELLS =
  env.CLUSTER_CELLS_CLADEFSD !== undefined &&
  env.CLUSTER_CELLS_EXTENSION !== undefined;

export class CellsHost {
  #child = null;
  #exited = null;
  #dir;
  #embedded;

  #s3Port;

  constructor(dir, embedded, s3Port) {
    this.#dir = dir;
    this.#embedded = embedded;
    this.#s3Port = s3Port;
  }

  // What the daemon reaches the fake S3 with, if its bucket is one: object_store's variables.
  get #bucketEnv() {
    return this.#s3Port === undefined
      ? {}
      : {
          AWS_ENDPOINT_URL: `http://127.0.0.1:${this.#s3Port}`,
          AWS_ALLOW_HTTP: 'true',
          AWS_REGION: 'us-east-1',
          AWS_ACCESS_KEY_ID: 'wdtest',
          AWS_SECRET_ACCESS_KEY: 'wdtest-secret',
        };
  }

  get vmSocket() {
    return join(this.#dir, 'vm.sock');
  }

  get controlSocket() {
    return join(this.#dir, 'control.sock');
  }

  // The environment a node beside this host joins its cells with: the host's daemon's sockets,
  // or for an embedded host the configuration of the daemon the node embeds, with the master key
  // its KMS wraps tenants' keys with.
  get env() {
    const daemon = this.#embedded
      ? {
          WORKERD_CLUSTER_CELLS_DAEMON_CONFIG: this.config,
          CLADEFS_MASTER_KEY: MASTER_KEY,
          ...this.#bucketEnv,
          // The daemon's warnings and errors alone, as a separate cladefsd's go to the test's
          // output: its info, a line a cell's opening, would swamp the node's.
          CLADEFS_LOG_LEVEL: env.CLADEFS_LOG_LEVEL ?? 'warn',
        }
      : { WORKERD_CLUSTER_CELLS_VM_SOCKET: this.vmSocket };
    return {
      WORKERD_CLUSTER_CELLS_EXTENSION: env.CLUSTER_CELLS_EXTENSION,
      WORKERD_CLUSTER_CELLS_CONTROL_SOCKET: this.controlSocket,
      ...daemon,
    };
  }

  // Its daemon's configuration.
  get config() {
    return join(this.#dir, 'cladefs.toml');
  }

  // Reserves `count` distinct loopback TCP ports for cladefsd peer listeners.
  static async #reservePorts(count) {
    const servers = [];
    try {
      for (let i = 0; i < count; i++) {
        const server = createServer();
        await new Promise((resolve, reject) => {
          server.once('error', reject);
          server.listen(0, '127.0.0.1', resolve);
        });
        servers.push(server);
      }
      return servers.map((s) => s.address().port);
    } finally {
      await Promise.all(
        servers.map((s) => new Promise((resolve) => s.close(resolve)))
      );
    }
  }

  // Starts `count` cladefs hosts for a cluster plus one standalone backup peer, all peered on
  // loopback for cladefs's distributed Peer WAL (`[peers].address`, `insecure_disable_mtls`).
  // Returns `[host0, ..., host_{count-1}, backup]`; callers stop every returned host on teardown.
  static async startCluster(
    root,
    count,
    { memory = '256MiB', embedded = false, uploadInterval, s3Port } = {}
  ) {
    const total = count + 1;
    const ports = await CellsHost.#reservePorts(total);
    const addresses = ports.map((port) => `127.0.0.1:${port}`);
    const bucketUrl =
      s3Port === undefined
        ? `file://${join(root, 'cells-bucket')}/`
        : 's3://wdtest/cells0/';
    const hosts = [];
    try {
      // Start the standalone backup peer first so Peer WAL has a live target even before
      // embedded node daemons boot (and after any node stops or is killed).
      const backup = await CellsHost.start(root, count, {
        memory: '128MiB',
        embedded: false,
        uploadInterval,
        s3Port,
        bucketUrl,
        peerAddress: addresses[count],
        peers: addresses.slice(0, count),
      });
      hosts.push(backup);
      const nodeHosts = [];
      for (let i = 0; i < count; i++) {
        const host = await CellsHost.start(root, i, {
          memory,
          embedded,
          uploadInterval,
          s3Port,
          bucketUrl,
          peerAddress: addresses[i],
          peers: addresses.filter((_, j) => j !== i),
        });
        nodeHosts.push(host);
        hosts.push(host);
      }
      return [...nodeHosts, backup];
    } catch (err) {
      for (const host of hosts) await host.stop().catch(() => {});
      throw err;
    }
  }

  // Starts host `i` of the cluster in `root`, once its control socket answers, its memory budget
  // `memory` bytes (a size cladefs's config takes, as "256MiB"), its cells' commits uploaded at
  // most `uploadInterval` seconds after they are made, if given (else cladefs's default). An
  // `embedded` host starts no daemon: the node beside it embeds one, booted from its configuration
  // (`daemonConfig`).
  static async start(
    root,
    i,
    {
      memory = '256MiB',
      embedded = false,
      uploadInterval,
      s3Port,
      bucketUrl,
      peerAddress,
      peers = [],
    } = {}
  ) {
    // A socket's path is short (SUN_LEN): a directory of the system's own. The disk and WAL are
    // in `root`, the caller's, as the system's may be a tmpfs, which cladefs refuses (it reads and
    // writes its files bypassing the page cache).
    const dir = await mkdtemp(join(tmpdir(), `cells${i}-`));
    const host = new CellsHost(dir, embedded, s3Port);
    const data = join(root, `cells${i}`);
    // cladefs stores cells and process-scoped Peer WAL scratch on the managed disk.
    await mkdir(join(data, 'disk0'), { recursive: true });
    await mkdir(join(root, 'cells-bucket'), { recursive: true });
    const config = host.config;
    const url =
      bucketUrl ??
      (s3Port === undefined
        ? `file://${join(root, 'cells-bucket')}/`
        : `s3://wdtest/cells${i}/`);
    await writeFile(
      config,
      [
        '[daemon]',
        // An embedded daemon serves no VM process: its cells open in the node's process.
        ...(embedded ? [] : [`vm_socket = "${host.vmSocket}"`]),
        `control_socket = "${host.controlSocket}"`,
        'token = 1',
        '[bucket]',
        // The fake S3 at `s3Port`, if given (the cluster's own bucket server, which keeps its
        // objects in memory), else a directory, which syncs each object it writes on the disk
        // the cells are on.
        `url = "${url}"`,
        ...(uploadInterval === undefined
          ? []
          : [`upload_interval_secs = ${uploadInterval}`]),
        // A fixed memory budget, as a test host's: the governor, which sizes one, needs the
        // host's cgroup v2 and capabilities a test's sandbox has none of.
        '[memory]',
        `bytes = "${memory}"`,
        ...(peerAddress === undefined
          ? []
          : [
              '[peers]',
              `address = "${peerAddress}"`,
              `peers = [${peers.map((p) => JSON.stringify(p)).join(', ')}]`,
              'insecure_disable_mtls = true',
            ]),
        '[[disks]]',
        'id = "disk0"',
        `path = "${join(data, 'disk0')}"`,
        '',
      ].join('\n')
    );
    if (embedded) return host;
    const child = spawn(env.CLUSTER_CELLS_CLADEFSD, ['--config', config], {
      stdio: ['ignore', 'inherit', 'inherit'],
      env: { ...env, CLADEFS_MASTER_KEY: MASTER_KEY, ...host.#bucketEnv },
    });
    host.#child = child;
    host.#exited = new Promise((resolve) => child.once('exit', resolve));
    const deadline = Date.now() + 30_000;
    for (;;) {
      if (child.exitCode !== null) {
        throw new Error(`cladefsd of host ${i} exited (${child.exitCode})`);
      }
      const answered = await new Promise((resolve) => {
        const socket = connect(host.controlSocket);
        socket.once('connect', () => (socket.destroy(), resolve(true)));
        socket.once('error', () => resolve(false));
      });
      if (answered) return host;
      if (Date.now() > deadline) {
        child.kill('SIGKILL');
        throw new Error(`cladefsd of host ${i} did not listen within 30 s`);
      }
      await sleep(50);
    }
  }

  // The daemon's process ID.
  get pid() {
    assert(this.#child !== null, 'host not started');
    return this.#child.pid;
  }

  async stop() {
    if (this.#child !== null) {
      this.#child.kill('SIGKILL');
      await this.#exited;
      this.#child = null;
    }
    await rm(this.#dir, { recursive: true, force: true });
  }
}
