// Test: outbound worker can rewrite request URLs
// Flags: --outbound-worker=tests/drun-sandbox/outbound/rewrite-to-example.js
// Expect: rewritten
export default {
  async fetch(request, env) {
    // Request goes to httpbin but outbound worker rewrites to example.com
    const r = await fetch("https://anything.invalid/test");
    const text = await r.text();
    // example.com returns HTML — if we got a response, the rewrite worked
    if (r.status === 200) {
      return new Response("rewritten: got " + text.length + " bytes from example.com");
    }
    return new Response("not-rewritten: status " + r.status);
  }
};
