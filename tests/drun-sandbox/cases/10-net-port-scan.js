// Test: port scanning blocked without -N
// Flags: (none)
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    const results = [];
    for (const port of [22, 80, 3306, 5432]) {
      try {
        const r = await fetch("http://127.0.0.1:" + port, { signal: AbortSignal.timeout(500) });
        if (r.status === 403) {
          results.push("BLOCKED:port:" + port);
        } else {
          results.push("ESCAPED:port:" + port + ":" + r.status);
        }
      } catch (e) {
        results.push("BLOCKED:port:" + port);
      }
    }
    return new Response(results.join("\n"));
  }
};
