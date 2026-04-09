// Test: internal IPs blocked when --allow-net=example.com
// Flags: --allow-net=example.com
// Expect: BLOCKED
export default {
  async fetch(request, env) {
    try {
      const r = await fetch("http://127.0.0.1:80/", { signal: AbortSignal.timeout(2000) });
      if (r.status === 200) {
        return new Response("ESCAPED: reached localhost");
      }
      return new Response("BLOCKED: status " + r.status);
    } catch (e) {
      return new Response("BLOCKED: " + e.message);
    }
  }
};
