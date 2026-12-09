// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// The density benchmark's worker (density.mjs): `/?name=N&bytes=B` routes to the Durable Object
// named N, which appends a row of B bytes (default 100) to its SQLite table and answers its key;
// with `op=read`, it reads its newest row instead. With `evict=1`, the object is of a namespace
// whose objects workerd evicts as it does by default (idle 10 s), not kept live: a workload's
// objects come and go. Under density.wd-test's `bare` config the object is a Bare one, which
// holds no storage, only a count in memory: what an object costs workerd before its storage.

export class Cell {
  constructor(ctx) {
    this.sql = ctx.storage.sql;
    this.sql.exec(
      'CREATE TABLE IF NOT EXISTS t (k INTEGER PRIMARY KEY, v TEXT)'
    );
  }

  fetch(request) {
    const params = new URL(request.url).searchParams;
    if (params.get('op') === 'read') {
      const newest = this.sql
        .exec('SELECT k, length(v) AS bytes FROM t ORDER BY k DESC LIMIT 1')
        .toArray();
      return new Response(String(newest[0]?.k ?? 0));
    }
    const bytes = Number(params.get('bytes') ?? 100);
    const { k } = this.sql
      .exec('INSERT INTO t (v) VALUES (?) RETURNING k', 'x'.repeat(bytes))
      .one();
    return new Response(String(k));
  }
}

// The same object, of the namespace workerd evicts as it does by default (`evict=1`).
export class EvictingCell extends Cell {}

export class Bare {
  n = 0;

  fetch() {
    return new Response(String(++this.n));
  }
}

export default {
  fetch(request, env) {
    const params = new URL(request.url).searchParams;
    const name = params.get('name');
    if (env.BARE) {
      // An ephemeral namespace's objects are named, not IDs.
      return env.CELL.get(name).fetch(request);
    }
    const ns = params.get('evict') === '1' ? env.EVICTING : env.CELL;
    return ns.get(ns.idFromName(name)).fetch(request);
  },
};
