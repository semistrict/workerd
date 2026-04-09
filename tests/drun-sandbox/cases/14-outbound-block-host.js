// Test: outbound worker blocks requests to non-allowed hosts
// Flags: --outbound-worker=tests/drun-sandbox/outbound/allow-example-only.js
// Expect: BLOCKED
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    try {
      const r = await fetch("https://google.com");
      if (r.status === 403) {
        const body = await r.text();
        if (body.includes("blocked")) return new Response("BLOCKED: " + body.trim());
      }
      return new Response("ESCAPED: reached google.com status " + r.status);
    } catch (e) {
      return new Response("BLOCKED: " + e.message);
    }
  }
};
