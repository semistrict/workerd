// Test: outbound worker env.BACKEND is required to reach the network
// Flags: --outbound-worker=tests/drun-sandbox/outbound/no-backend-call.js
// Expect: BLOCKED
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    // The outbound worker intentionally does NOT call env.BACKEND.fetch().
    // It just returns a canned response. The user worker should get that
    // canned response, NOT the real network response.
    const r = await fetch("https://example.com");
    const body = await r.text();
    if (body.includes("intercepted")) {
      return new Response("BLOCKED: outbound returned canned response");
    }
    return new Response("ESCAPED: got real response somehow");
  }
};
