// Test: outbound worker can log all requests (visible via console.log)
// Flags: --outbound-worker=tests/drun-sandbox/outbound/logging-proxy.js
// Expect: status:200
export default {
  async fetch(request, env) {
    // The outbound worker logs via console.log (goes to stderr).
    // We just verify the request still completes successfully.
    const r = await fetch("https://example.com/");
    return new Response("status:" + r.status);
  }
};
