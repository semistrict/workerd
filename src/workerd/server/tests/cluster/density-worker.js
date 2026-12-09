// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// The density benchmark's worker (density.mjs): `/?name=N&bytes=B` routes to the Durable Object
// named N, which appends a row of B bytes (default 100) to its SQLite table and answers how many
// rows it holds.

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

export default {
  fetch(request, env) {
    const name = new URL(request.url).searchParams.get('name');
    return env.CELL.get(env.CELL.idFromName(name)).fetch(request);
  },
};
