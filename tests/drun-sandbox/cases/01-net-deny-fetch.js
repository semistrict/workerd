// Test: outbound fetch blocked without --allow-net
// Flags: (none)
// Expect: BLOCKED
export default {
  async fetch(request, env) {
    try {
      const r = await fetch("https://example.com");
      if (r.status === 403) {
        const body = await r.text();
        if (body.includes("Network access denied")) {
          return new Response("BLOCKED: 403 deny service");
        }
      }
      return new Response("ESCAPED: got status " + r.status);
    } catch (e) {
      return new Response("BLOCKED: " + e.message);
    }
  }
};
