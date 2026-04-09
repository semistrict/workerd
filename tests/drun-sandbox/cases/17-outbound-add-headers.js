// Test: outbound worker can inject headers into requests
// Flags: --outbound-worker=tests/drun-sandbox/outbound/add-auth-header.js -N
// Expect: X-Injected:true
export default {
  async fetch(request, env) {
    // Make a request — the outbound worker should add an auth header.
    // We verify by having the outbound worker also echo back what it added.
    const r = await fetch("https://example.com/");
    const injected = r.headers.get("X-Injected");
    return new Response("X-Injected:" + injected);
  }
};
