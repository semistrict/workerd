// Test: outbound worker allows requests to permitted hosts
// Flags: --outbound-worker=tests/drun-sandbox/outbound/allow-example-only.js
// Expect: OK:200
export default {
  async fetch(request, env) {
    try {
      const r = await fetch("https://example.com");
      return new Response("OK:" + r.status);
    } catch (e) {
      return new Response("ERROR: " + e.message);
    }
  }
};
