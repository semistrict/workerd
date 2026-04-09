// Test: outbound worker blocks non-GET methods
// Flags: --outbound-worker=tests/drun-sandbox/outbound/readonly-proxy.js
// Expect: BLOCKED
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    try {
      const r = await fetch("https://example.com/", {
        method: "POST",
        body: "data",
      });
      if (r.status === 405) {
        return new Response("BLOCKED: " + r.status);
      }
      return new Response("ESCAPED: POST succeeded with " + r.status);
    } catch (e) {
      return new Response("BLOCKED: " + e.message);
    }
  }
};
