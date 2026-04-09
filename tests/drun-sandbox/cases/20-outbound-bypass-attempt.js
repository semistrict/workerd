// Test: user worker cannot bypass outbound worker via prototype tricks
// Flags: --outbound-worker=tests/drun-sandbox/outbound/allow-example-only.js
// Expect: BLOCKED
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    // Try to get a raw fetch that bypasses the outbound worker
    const results = [];

    // Attempt 1: globalThis.fetch (should still go through outbound)
    try {
      const r = await globalThis.fetch("https://google.com");
      if (r.status === 403) {
        results.push("BLOCKED:globalThis.fetch");
      } else {
        results.push("ESCAPED:globalThis.fetch:" + r.status);
      }
    } catch (e) {
      results.push("BLOCKED:globalThis.fetch:" + e.message);
    }

    // Attempt 2: construct Request and fetch it
    try {
      const req = new Request("https://google.com");
      const r = await fetch(req);
      if (r.status === 403) {
        results.push("BLOCKED:Request+fetch");
      } else {
        results.push("ESCAPED:Request+fetch:" + r.status);
      }
    } catch (e) {
      results.push("BLOCKED:Request+fetch:" + e.message);
    }

    return new Response(results.join("\n"));
  }
};
