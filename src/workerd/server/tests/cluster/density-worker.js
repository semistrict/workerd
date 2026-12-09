// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// The density benchmark's worker (density.mjs): `/?name=N&bytes=B` routes to the Durable Object
// named N, which appends a row of B bytes (default 100) to its SQLite table and answers how many
// rows it holds. Under density.wd-test's `bare` config the object is a Bare one, which holds no
// storage, only a count in memory: what an object costs workerd before its storage.

export class Cell {
  constructor(ctx) {
    this.sql = ctx.storage.sql;
    this.sql.exec(
      'CREATE TABLE IF NOT EXISTS t (k INTEGER PRIMARY KEY, v TEXT)'
    );
  }

  fetch(request) {
    const bytes = Number(new URL(request.url).searchParams.get('bytes') ?? 100);
    this.sql.exec('INSERT INTO t (v) VALUES (?)', 'x'.repeat(bytes));
    const { n } = this.sql.exec('SELECT count(*) AS n FROM t').one();
    return new Response(String(n));
  }
}

export class Bare {
  n = 0;

  fetch() {
    return new Response(String(++this.n));
  }
}

export default {
  fetch(request, env) {
    const name = new URL(request.url).searchParams.get('name');
    // An ephemeral namespace's objects are named, not IDs.
    const stub = env.BARE
      ? env.CELL.get(name)
      : env.CELL.get(env.CELL.idFromName(name));
    return stub.fetch(request);
  },
};
